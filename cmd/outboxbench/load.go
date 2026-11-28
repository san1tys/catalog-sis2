package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Группы операций (латентность считается раздельно).
const (
	gInsert    = "insert"         // одиночный INSERT, created_at=now()
	gInsertB   = "insert_batch10" // пакет из 10 INSERT (pgx.Batch, одна транзакция)
	gReadAgg   = "read_by_aggregate"
	gReadWin   = "read_window"
	gClaimMark = "claim_mark" // BEGIN; claim FOR UPDATE SKIP LOCKED; UPDATE processed_at; COMMIT
)

var loadGroups = []string{gInsert, gInsertB, gReadAgg, gReadWin, gClaimMark}

const (
	insertSQL = `INSERT INTO outbox_events (aggregate_id, event_type, payload, created_at, attempts) VALUES ($1,$2,$3::jsonb,now(),0) RETURNING id`
	aggSQL    = `SELECT id, event_type, created_at, processed_at FROM outbox_events WHERE aggregate_id = $1 ORDER BY id DESC LIMIT 50`
	windowSQL = `SELECT id, aggregate_id, event_type, created_at FROM outbox_events WHERE created_at >= $1 AND created_at < $2 ORDER BY created_at LIMIT 200`
	claimSQL  = `SELECT id FROM outbox_events WHERE processed_at IS NULL AND attempts < 5 ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`
	markSQL   = `UPDATE outbox_events SET processed_at = now(), attempts = attempts + 1 WHERE id = ANY($1)`
)

type loadCfg struct {
	warmup, duration                        time.Duration
	writers, readers, winReaders, relays    int
	writeRate, readRate, winRate, relayRate float64 // операций/с на одного работника
	claimBatch                              int
	seed                                    uint64
	maxConns                                int32
	timeout                                 time.Duration
}

type recorder struct {
	mu    sync.Mutex
	obs   []Obs
	errs  map[string]int
	start time.Time // начало окна замера
	end   time.Time
}

func (r *recorder) add(o Obs, at time.Time, err error) {
	if at.Before(r.start) || !at.Before(r.end) {
		return
	}
	o.Offset = at.Sub(r.start)
	r.mu.Lock()
	r.obs = append(r.obs, o)
	if err != nil && len(r.errs) < 20 {
		r.errs[o.Group+": "+redact(err.Error())]++
	}
	r.mu.Unlock()
}

// pace запускает fn с фиксированным темпом rate/с до ctx.Done (если операция длиннее интервала, тики пропускаются).
func pace(ctx context.Context, rate float64, fn func()) {
	t := time.NewTicker(time.Duration(float64(time.Second) / rate))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn()
		}
	}
}

func cmdLoad(args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	var c loadCfg
	out := fs.String("out", "", "каталог результата")
	repeat := fs.Int("repeat", 1, "номер повтора")
	fs.DurationVar(&c.warmup, "warmup", 15*time.Second, "прогрев (не записывается)")
	fs.DurationVar(&c.duration, "duration", 90*time.Second, "окно замера")
	fs.IntVar(&c.writers, "writers", 4, "писатели")
	fs.IntVar(&c.readers, "readers", 4, "читатели по aggregate_id")
	fs.IntVar(&c.winReaders, "window-readers", 2, "читатели окон по created_at")
	fs.IntVar(&c.relays, "relays", 2, "релеи (claim+mark)")
	fs.Float64Var(&c.writeRate, "write-rate", 150, "операций/с на писателя (90% одиночных, 10% пакетов по 10)")
	fs.Float64Var(&c.readRate, "read-rate", 150, "операций/с на читателя по aggregate_id")
	fs.Float64Var(&c.winRate, "window-rate", 10, "операций/с на читателя окон (окно 5 минут, LIMIT 200)")
	fs.Float64Var(&c.relayRate, "relay-rate", 10, "claim-транзакций/с на релей")
	fs.IntVar(&c.claimBatch, "claim-batch", 100, "размер claim-батча")
	fs.Uint64Var(&c.seed, "seed", 1, "seed ГПСЧ нагрузки")
	fs.Int64Var((*int64)(&c.timeout), "timeout-ns", int64(5*time.Second), "таймаут одной операции")
	maxConns := fs.Int("max-conns", 20, "MaxConns pgxpool")
	fs.Parse(args)
	c.maxConns = int32(*maxConns)
	if *out == "" {
		return fmt.Errorf("нужен -out")
	}
	ctx := context.Background()
	pool, err := openPool(ctx, c.maxConns)
	if err != nil {
		return err
	}
	defer pool.Close()
	l, variant, _, err := loadLayout(ctx, pool)
	if err != nil {
		return err
	}

	start := time.Now().Add(c.warmup)
	rec := &recorder{errs: map[string]int{}, start: start, end: start.Add(c.duration)}
	fmt.Printf("load variant=%s repeat=%d: прогрев %s + замер %s; писатели=%d×%.0f/с читатели=%d×%.0f/с окна=%d×%.0f/с релеи=%d×%.0f/с×%d; pgxpool MaxConns=%d (напрямую, extended protocol)\n",
		variant, *repeat, c.warmup, c.duration, c.writers, c.writeRate, c.readers, c.readRate, c.winReaders, c.winRate, c.relays, c.relayRate, c.claimBatch, c.maxConns)

	var insertedRows atomic.Int64
	runCtx, cancel := context.WithDeadline(ctx, rec.end)
	defer cancel()
	var wg sync.WaitGroup
	worker := func(kind string, idx int, rate float64, body func(rng *rand.Rand, n int64)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(c.seed, uint64(idx)*1000+uint64(len(kind))*7+uint64(kind[0])))
			var n int64
			pace(runCtx, rate, func() { n++; body(rng, n) })
		}()
	}
	op := func(g string, fn func(ctx context.Context) (bool, error)) {
		at := time.Now()
		cctx, cc := context.WithTimeout(ctx, c.timeout)
		nonEmpty, err := fn(cctx)
		cc()
		rec.add(Obs{Group: g, Latency: time.Since(at), Err: err != nil, Empty: err == nil && !nonEmpty}, at, err)
	}
	for w := 0; w < c.writers; w++ {
		w := w
		worker("writer", w, c.writeRate, func(rng *rand.Rand, n int64) {
			base := int64(w+1)<<40 + n*16 // уникальный n для детерминированного payload
			if rng.IntN(10) == 0 {
				op(gInsertB, func(cx context.Context) (bool, error) {
					b := &pgx.Batch{}
					for k := int64(0); k < 10; k++ {
						b.Queue(insertSQL, 1+rng.Int64N(Aggregates), eventTypes[rng.IntN(len(eventTypes))], Payload(c.seed, base+k))
					}
					br := pool.SendBatch(cx, b)
					defer br.Close()
					for k := 0; k < 10; k++ {
						if _, err := br.Exec(); err != nil {
							return true, err
						}
					}
					insertedRows.Add(10)
					return true, nil
				})
				return
			}
			op(gInsert, func(cx context.Context) (bool, error) {
				var id int64
				err := pool.QueryRow(cx, insertSQL, 1+rng.Int64N(Aggregates), eventTypes[rng.IntN(len(eventTypes))], Payload(c.seed, base)).Scan(&id)
				if err == nil {
					insertedRows.Add(1)
				}
				return true, err
			})
		})
	}
	for r := 0; r < c.readers; r++ {
		worker("reader", r, c.readRate, func(rng *rand.Rand, _ int64) {
			op(gReadAgg, func(cx context.Context) (bool, error) {
				return true, drain(pool.Query(cx, aggSQL, 1+rng.Int64N(Aggregates)))
			})
		})
	}
	span := l.Anchor.Sub(l.StartsAt) - 5*time.Minute
	for r := 0; r < c.winReaders; r++ {
		worker("window", r, c.winRate, func(rng *rand.Rand, _ int64) {
			from := l.StartsAt.Add(time.Duration(rng.Int64N(int64(span)))).Truncate(time.Second)
			op(gReadWin, func(cx context.Context) (bool, error) {
				return true, drain(pool.Query(cx, windowSQL, from, from.Add(5*time.Minute)))
			})
		})
	}
	for r := 0; r < c.relays; r++ {
		worker("relay", r, c.relayRate, func(rng *rand.Rand, _ int64) {
			op(gClaimMark, func(cx context.Context) (bool, error) { return claimMark(cx, pool, c.claimBatch) })
		})
	}
	wg.Wait()
	secs := c.duration.Seconds()
	stats := Summarize(rec.obs, loadGroups, secs)

	// ---- вывод ----
	for _, s := range stats {
		fmt.Printf("%-18s n=%-7d err=%-4d rps=%8.1f p50=%7.3f p95=%7.3f p99=%7.3f max=%8.3f ms", s.Group, s.Requests, s.Errors, s.RPS, s.P50, s.P95, s.P99, s.Max)
		if s.Empty > 0 {
			fmt.Printf(" (пустых claim: %d)", s.Empty)
		}
		fmt.Println()
	}
	fmt.Printf("вставлено строк за прогон (замер+прогрев): %d\n", insertedRows.Load())
	for k, v := range rec.errs {
		fmt.Printf("ошибка x%d: %s\n", v, k)
	}
	if err := writeLoadFiles(*out, variant, *repeat, c, rec, stats, insertedRows.Load()); err != nil {
		return err
	}
	return nil
}

func drain(rows pgx.Rows, err error) error {
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	rows.Close()
	return rows.Err()
}

// claimMark — одна транзакция релея: claim батча (FOR UPDATE SKIP LOCKED) и пометка processed_at.
func claimMark(ctx context.Context, pool *pgxpool.Pool, batch int) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return true, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, claimSQL, batch)
	if err != nil {
		return true, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return true, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return true, err
	}
	if len(ids) == 0 {
		return false, tx.Commit(ctx)
	}
	if _, err := tx.Exec(ctx, markSQL, ids); err != nil {
		return true, err
	}
	return true, tx.Commit(ctx)
}

func writeLoadFiles(dir, variant string, repeat int, c loadCfg, rec *recorder, stats []GroupStat, inserted int64) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, "load-raw.csv"))
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	w.Write([]string{"group", "offset_ms", "latency_us", "error", "empty_claim"})
	for _, o := range rec.obs {
		w.Write([]string{o.Group, strconv.FormatInt(o.Offset.Milliseconds(), 10), strconv.FormatInt(o.Latency.Microseconds(), 10), strconv.FormatBool(o.Err), strconv.FormatBool(o.Empty)})
	}
	w.Flush()
	f.Close()

	g, err := os.Create(filepath.Join(dir, "load-summary.csv"))
	if err != nil {
		return err
	}
	w = csv.NewWriter(g)
	w.Write([]string{"variant", "repeat", "group", "requests", "errors", "empty_claims", "rps", "p50_ms", "p95_ms", "p99_ms", "max_ms"})
	for _, s := range stats {
		w.Write([]string{variant, strconv.Itoa(repeat), s.Group, strconv.Itoa(s.Requests), strconv.Itoa(s.Errors), strconv.Itoa(s.Empty),
			fmt.Sprintf("%.2f", s.RPS), fmt.Sprintf("%.3f", s.P50), fmt.Sprintf("%.3f", s.P95), fmt.Sprintf("%.3f", s.P99), fmt.Sprintf("%.3f", s.Max)})
	}
	w.Flush()
	g.Close()

	params := map[string]any{
		"variant": variant, "repeat": repeat, "warmup": c.warmup.String(), "measured_duration": c.duration.String(),
		"writers": c.writers, "write_rate_per_worker": c.writeRate, "write_mix": "90% одиночный INSERT RETURNING id, 10% pgx.Batch из 10 INSERT; created_at=now()",
		"readers_by_aggregate": c.readers, "read_rate_per_worker": c.readRate, "read_query": aggSQL,
		"window_readers": c.winReaders, "window_rate_per_worker": c.winRate, "window_query": windowSQL, "window_len": "5m",
		"relays": c.relays, "relay_rate_per_worker": c.relayRate, "claim_batch": c.claimBatch, "claim_query": claimSQL, "mark_query": markSQL,
		"pacing":   "фиксированный темп на работника (ticker), не closed-loop; тики при отставании пропускаются; латентность — время самой операции",
		"rng_seed": c.seed, "pool": fmt.Sprintf("pgxpool напрямую в PostgreSQL, MaxConns=%d, extended protocol (по умолчанию pgx)", c.maxConns),
		"op_timeout": c.timeout.String(), "rows_inserted_total": inserted, "errors": rec.errs,
		"client_go": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH, "gomaxprocs": runtime.GOMAXPROCS(0),
		"measure_start_utc": rec.start.UTC().Format(time.RFC3339), "measure_end_utc": rec.end.UTC().Format(time.RFC3339),
	}
	b, _ := json.MarshalIndent(map[string]any{"params": params, "groups": stats}, "", "  ")
	return os.WriteFile(filepath.Join(dir, "load-summary.json"), b, 0o644)
}
