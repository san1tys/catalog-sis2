package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/redis/go-redis/v9"
)

// cmdRace — проверка на нескольких pod API: параллельные GET (по каждому pod напрямую) и последовательные PATCH
// одних и тех же товаров; инвалидацию делает только consumer событий (у API должна быть выключена инвалидация
// в запросе записи, CATALOG_CACHE_WRITE_INVALIDATE=false). Для каждой новой версии V фиксируется момент, когда
// ключ Redis впервые содержит версию >= V (tombstone или карточку) — «инвалидация обработана». Нарушения:
//
//	stale_read_after_invalidation — GET, начатый ПОСЛЕ этого момента, вернул версию < V;
//	stale_in_cache               — в ключе Redis после этого момента карточка версии < V (аудитор опрашивает
//	                               ключи каждые -audit-every);
//	final_mismatch               — после остановки записи pod или Redis отдают не последнюю версию.
func cmdRace(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("race", flag.ExitOnError)
	targets := fs.String("targets", "", "адреса pod API host:port через запятую (GET идут на каждый напрямую)")
	idsFlag := fs.String("ids", "", "id-кандидаты через запятую или диапазон FROM-TO (скрытые пропускаются)")
	count := fs.Int("count", 8, "сколько активных товаров взять из кандидатов")
	redisAddr := fs.String("redis-addr", envOr("CATALOG_REDIS_ADDR", "redis:6379"), "Redis кэша (только чтение ключей)")
	readers := fs.Int("readers", 8, "читателей на каждый pod")
	rounds := fs.Int("rounds", 20, "обновлений на товар")
	pause := fs.Duration("pause", 30*time.Millisecond, "пауза между обновлениями товара после инвалидации")
	invTimeout := fs.Duration("inval-timeout", 60*time.Second, "сколько ждать инвалидации одной версии")
	auditEvery := fs.Duration("audit-every", 2*time.Millisecond, "период опроса ключей Redis аудитором")
	settle := fs.Duration("settle", 3*time.Second, "чтение после последнего обновления до финальной проверки")
	out := fs.String("out", "", "каталог результатов")
	_ = fs.Parse(args)
	tg := strings.Split(*targets, ",")
	var cands []int64
	if from, to, ok := strings.Cut(*idsFlag, "-"); ok {
		a, _ := strconv.ParseInt(from, 10, 64)
		z, _ := strconv.ParseInt(to, 10, 64)
		for id := a; id > 0 && id <= z; id++ {
			cands = append(cands, id)
		}
	} else {
		for _, s := range strings.Split(*idsFlag, ",") {
			if id, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil && id > 0 {
				cands = append(cands, id)
			}
		}
	}
	if *targets == "" || len(cands) == 0 || *out == "" || *count < 1 {
		return errors.New("нужны -targets, -ids, -count >= 1 и -out")
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	hc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *readers + 4, DisableCompression: true}, Timeout: 5 * time.Second}
	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, Password: os.Getenv("CATALOG_REDIS_PASSWORD"), Protocol: 2, DisableIdentity: true})
	defer rdb.Close()

	// Активные товары из кандидатов: публичный GET 200 (скрытые дают 404).
	var ids, cur []int64
	for _, id := range cands {
		if len(ids) == *count {
			break
		}
		st, ver, _, err := httpGet(ctx, hc, "http://"+tg[0]+"/v1/products/"+strconv.FormatInt(id, 10))
		if err != nil {
			return fmt.Errorf("товар %d: GET: %w", id, err)
		}
		if st == 200 {
			ids, cur = append(ids, id), append(cur, ver)
		}
	}
	if len(ids) < *count {
		return fmt.Errorf("активных товаров среди кандидатов %d, нужно %d", len(ids), *count)
	}
	n := len(ids)
	committed := make([]atomic.Int64, n) // последняя закоммиченная версия (по ответу PATCH)
	confirmed := make([]atomic.Int64, n) // последняя версия, инвалидация которой видна в Redis
	for i := range ids {
		committed[i].Store(cur[i])
		confirmed[i].Store(cur[i])
	}

	type violation struct {
		Kind, Target, XCache string
		ID, Got, Want        int64
		AtMs                 float64
	}
	var vmu sync.Mutex
	var viol []violation
	var nViolRead, nViolCache atomic.Int64
	addViol := func(v violation) {
		vmu.Lock()
		if len(viol) < 200 {
			viol = append(viol, v)
		}
		vmu.Unlock()
	}
	start := time.Now()
	ms := func() float64 { return float64(time.Since(start).Microseconds()) / 1000 }

	// Аудитор ключей Redis.
	auditCtx, stopAudit := context.WithCancel(ctx)
	var audits atomic.Int64
	var wgAudit sync.WaitGroup
	wgAudit.Add(1)
	go func() {
		defer wgAudit.Done()
		keys := make([]string, n)
		for i, id := range ids {
			keys[i] = cache.Key(id)
		}
		t := time.NewTicker(*auditEvery)
		defer t.Stop()
		for auditCtx.Err() == nil {
			var conf []int64
			for i := range ids {
				conf = append(conf, confirmed[i].Load()) // снимок ДО чтения ключей
			}
			vals, err := rdb.MGet(auditCtx, keys...).Result()
			if err == nil {
				audits.Add(1)
				for i, v := range vals {
					s, ok := v.(string)
					if !ok {
						continue
					}
					kind, ver, _, ok := cache.ParseValue([]byte(s))
					if ok && kind == cache.KindCard && ver < conf[i] {
						nViolCache.Add(1)
						addViol(violation{Kind: "stale_in_cache", ID: ids[i], Got: ver, Want: conf[i], AtMs: ms()})
					}
				}
			}
			select {
			case <-auditCtx.Done():
			case <-t.C:
			}
		}
	}()

	// Читатели: по -readers на каждый pod.
	type tally struct{ reads, errs, hit, miss, bypass, staleWindow int64 }
	tallies := make([][]tally, len(tg))
	readCtx, stopRead := context.WithCancel(ctx)
	var wgRead sync.WaitGroup
	for ti, t := range tg {
		tallies[ti] = make([]tally, *readers)
		for r := 0; r < *readers; r++ {
			wgRead.Add(1)
			go func(ti, r int, t string) {
				defer wgRead.Done()
				rng := rand.New(rand.NewSource(int64(ti*1000 + r)))
				tl := &tallies[ti][r]
				for readCtx.Err() == nil {
					i := rng.Intn(n)
					conf := confirmed[i].Load() // инвалидация conf уже видна в Redis до начала запроса
					comm := committed[i].Load()
					st, ver, xc, err := httpGet(readCtx, hc, "http://"+t+"/v1/products/"+strconv.FormatInt(ids[i], 10))
					if readCtx.Err() != nil {
						return
					}
					tl.reads++
					if err != nil || st != 200 {
						tl.errs++
						continue
					}
					switch xc {
					case "hit":
						tl.hit++
					case "miss":
						tl.miss++
					default:
						tl.bypass++
					}
					if ver < conf {
						nViolRead.Add(1)
						addViol(violation{Kind: "stale_read_after_invalidation", Target: t, XCache: xc, ID: ids[i], Got: ver, Want: conf, AtMs: ms()})
					} else if ver < comm {
						tl.staleWindow++ // версия устарела, но инвалидация ещё не обработана — ожидаемое окно
					}
				}
			}(ti, r, t)
		}
	}

	// Писатели: по одному на товар, PATCH поочерёдно через разные pod.
	type upd struct {
		ID, Version              int64
		Target                   string
		CommitMs, InvalMs, Delay float64
	}
	var umu sync.Mutex
	var upds []upd
	var wgW sync.WaitGroup
	var werr atomic.Value
	for i, id := range ids {
		wgW.Add(1)
		go func(i int, id int64) {
			defer wgW.Done()
			v := cur[i]
			for r := 0; r < *rounds && ctx.Err() == nil; r++ {
				t := tg[(r+i)%len(tg)]
				body := fmt.Sprintf(`{"price_minor":%d}`, 100000+rand.Intn(900000))
				nv, err := httpPatch(ctx, hc, "http://"+t+"/v1/admin/products/"+strconv.FormatInt(id, 10), v, body)
				if err != nil {
					werr.Store(fmt.Errorf("PATCH %d v%d: %w", id, v, err))
					return
				}
				tc := time.Now()
				committed[i].Store(nv)
				// Ждём, пока ключ покажет версию >= nv (tombstone от consumer или уже новая карточка).
				deadline := tc.Add(*invTimeout)
				for {
					s, err := rdb.Get(ctx, cache.Key(id)).Result()
					if err == nil {
						if _, ver, _, ok := cache.ParseValue([]byte(s)); ok && ver >= nv {
							break
						}
					}
					if time.Now().After(deadline) {
						werr.Store(fmt.Errorf("товар %d: инвалидация версии %d не видна за %s", id, nv, *invTimeout))
						return
					}
					time.Sleep(time.Millisecond)
				}
				ti := time.Now()
				confirmed[i].Store(nv)
				umu.Lock()
				upds = append(upds, upd{ID: id, Version: nv, Target: t, CommitMs: float64(tc.Sub(start).Microseconds()) / 1000,
					InvalMs: float64(ti.Sub(start).Microseconds()) / 1000, Delay: float64(ti.Sub(tc).Microseconds()) / 1000})
				umu.Unlock()
				v = nv
				time.Sleep(*pause)
			}
		}(i, id)
	}
	wgW.Wait()
	time.Sleep(*settle)
	stopRead()
	wgRead.Wait()
	stopAudit()
	wgAudit.Wait()
	if e, ok := werr.Load().(error); ok && e != nil {
		return e
	}

	// Финальная проверка: каждый pod и Redis отдают последнюю версию.
	var finals []map[string]any
	mismatch := 0
	for i, id := range ids {
		want := committed[i].Load()
		for _, t := range tg {
			for k := 0; k < 5; k++ {
				st, ver, xc, err := httpGet(ctx, hc, "http://"+t+"/v1/products/"+strconv.FormatInt(id, 10))
				ok := err == nil && st == 200 && ver == want
				if !ok {
					mismatch++
				}
				if k == 0 || !ok {
					finals = append(finals, map[string]any{"id": id, "target": t, "status": st, "version": ver, "want": want, "x_cache": xc, "ok": ok})
				}
			}
		}
		s, _ := rdb.Get(ctx, cache.Key(id)).Result()
		kind, ver, _, ok := cache.ParseValue([]byte(s))
		good := ok && ver == want
		if !good {
			mismatch++
		}
		finals = append(finals, map[string]any{"id": id, "redis_kind": string(rune(kind)), "redis_version": ver, "want": want, "ok": good})
	}

	// Итоги.
	sort.Slice(upds, func(a, b int) bool { return upds[a].CommitMs < upds[b].CommitMs })
	var delays []float64
	for _, u := range upds {
		delays = append(delays, u.Delay)
	}
	sort.Float64s(delays)
	q := func(p float64) float64 {
		if len(delays) == 0 {
			return 0
		}
		k := int(p*float64(len(delays))+0.999999) - 1
		return delays[max(k, 0)]
	}
	per := map[string]map[string]int64{}
	var total tally
	for ti, t := range tg {
		var s tally
		for _, x := range tallies[ti] {
			s.reads += x.reads
			s.errs += x.errs
			s.hit += x.hit
			s.miss += x.miss
			s.bypass += x.bypass
			s.staleWindow += x.staleWindow
		}
		per[t] = map[string]int64{"reads": s.reads, "errors": s.errs, "hit": s.hit, "miss": s.miss, "bypass": s.bypass, "stale_before_invalidation": s.staleWindow}
		total.reads += s.reads
		total.errs += s.errs
		total.staleWindow += s.staleWindow
	}
	summary := map[string]any{
		"targets": tg, "ids": ids, "readers_per_target": *readers, "rounds_per_id": *rounds, "updates": len(upds),
		"duration_s": time.Since(start).Seconds(), "reads_total": total.reads, "read_errors": total.errs, "per_target": per,
		"redis_audits": audits.Load(), "audit_every": auditEvery.String(),
		"violations":                      map[string]int64{"stale_read_after_invalidation": nViolRead.Load(), "stale_in_cache": nViolCache.Load(), "final_mismatch": int64(mismatch)},
		"stale_before_invalidation_total": total.staleWindow,
		"invalidation_delay_ms":           map[string]float64{"p50": q(.5), "p95": q(.95), "p99": q(.99), "max": q(1)},
		"final":                           finals,
	}
	pass := nViolRead.Load() == 0 && nViolCache.Load() == 0 && mismatch == 0 && total.errs == 0
	summary["result"] = map[bool]string{true: "PASS", false: "FAIL"}[pass]
	b, _ := json.MarshalIndent(summary, "", "  ")
	if err := os.WriteFile(filepath.Join(*out, "summary.json"), append(b, '\n'), 0o644); err != nil {
		return err
	}
	if err := writeRows(filepath.Join(*out, "updates.csv"), []string{"id", "version", "patch_target", "commit_ms", "invalidated_ms", "delay_ms"}, len(upds), func(k int) []string {
		u := upds[k]
		return []string{fmt.Sprint(u.ID), fmt.Sprint(u.Version), u.Target, fmt.Sprintf("%.3f", u.CommitMs), fmt.Sprintf("%.3f", u.InvalMs), fmt.Sprintf("%.3f", u.Delay)}
	}); err != nil {
		return err
	}
	if err := writeRows(filepath.Join(*out, "violations.csv"), []string{"kind", "id", "got_version", "want_at_least", "target", "x_cache", "at_ms"}, len(viol), func(k int) []string {
		v := viol[k]
		return []string{v.Kind, fmt.Sprint(v.ID), fmt.Sprint(v.Got), fmt.Sprint(v.Want), v.Target, v.XCache, fmt.Sprintf("%.3f", v.AtMs)}
	}); err != nil {
		return err
	}
	fmt.Printf("race: %d обновлений × %d товаров, %d GET (ошибок %d) через %d pod; задержка инвалидации p50=%.1f p95=%.1f max=%.1f мс\n",
		len(upds), n, total.reads, total.errs, len(tg), q(.5), q(.95), q(1))
	fmt.Printf("race: устаревших ответов ДО обработки инвалидации (ожидаемое окно): %d; нарушений: после инвалидации %d, в кэше %d, финал %d → %s\n",
		total.staleWindow, nViolRead.Load(), nViolCache.Load(), mismatch, summary["result"])
	if !pass {
		return errors.New("race: обнаружены нарушения")
	}
	return nil
}

func writeRows(path string, header []string, n int, row func(int) []string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write(header)
	for k := 0; k < n; k++ {
		_ = w.Write(row(k))
	}
	w.Flush()
	return w.Error()
}

func etagVersion(h http.Header) int64 {
	v, _ := strconv.ParseInt(strings.Trim(h.Get("ETag"), `"`), 10, 64)
	return v
}

func httpGet(ctx context.Context, hc *http.Client, url string) (int, int64, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, 0, "", err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, 0, "", err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode, etagVersion(resp.Header), resp.Header.Get("X-Cache"), nil
}

func httpPatch(ctx context.Context, hc *http.Client, url string, ifMatch int64, body string) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, url, strings.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", fmt.Sprintf(`"%d"`, ifMatch))
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return 0, fmt.Errorf("HTTP %d: %.200s", resp.StatusCode, b)
	}
	return etagVersion(resp.Header), nil
}
