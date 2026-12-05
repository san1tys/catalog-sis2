package events

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Publisher публикует батч сообщений. nil-ошибка — все сообщения подтверждены брокером (acks=all);
// при ошибке часть могла дойти (повторная публикация даст дубликаты — потребитель к ним готов).
type Publisher interface {
	Publish(ctx context.Context, msgs []Message) error
}

// RelayOptions — настройки публикации outbox.
type RelayOptions struct {
	Batch          int           // строк за одну транзакцию claim → publish → mark (по умолчанию 200)
	Poll           time.Duration // пауза, если очередь пуста (по умолчанию 100ms)
	PublishTimeout time.Duration // потолок публикации батча (по умолчанию 5s); транзакция с блокировками строк живёт не дольше
	BackoffMin     time.Duration // первая пауза после ошибки (по умолчанию 200ms), далее ×2 с джиттером
	BackoffMax     time.Duration // потолок паузы (по умолчанию 5s)
	Retention      time.Duration // удалять опубликованные строки старше (0 — не удалять)
	CleanupEvery   time.Duration // период очистки (по умолчанию 1m)
	CleanupBatch   int           // строк за один DELETE (по умолчанию 5000)
	Logger         *log.Logger
}

func (o *RelayOptions) defaults() {
	if o.Batch <= 0 {
		o.Batch = 200
	}
	if o.Poll <= 0 {
		o.Poll = 100 * time.Millisecond
	}
	if o.PublishTimeout <= 0 {
		o.PublishTimeout = 5 * time.Second
	}
	if o.BackoffMin <= 0 {
		o.BackoffMin = 200 * time.Millisecond
	}
	if o.BackoffMax < o.BackoffMin {
		o.BackoffMax = 5 * time.Second
	}
	if o.CleanupEvery <= 0 {
		o.CleanupEvery = time.Minute
	}
	if o.CleanupBatch <= 0 {
		o.CleanupBatch = 5000
	}
	if o.Logger == nil {
		o.Logger = log.New(io.Discard, "", 0)
	}
}

// Relay переносит события из product_outbox в Kafka (at-least-once).
type Relay struct {
	pool *pgxpool.Pool
	pub  Publisher
	opt  RelayOptions

	published, batches, publishErrs, dbErrs, cleaned atomic.Int64
	lastDelayMs, maxDelayMs                          atomic.Int64
	mu                                               sync.Mutex
	lastErr                                          string
}

// NewRelay создаёт relay. pool — PostgreSQL каталога (search_path с таблицей product_outbox).
func NewRelay(pool *pgxpool.Pool, pub Publisher, opt RelayOptions) *Relay {
	opt.defaults()
	return &Relay{pool: pool, pub: pub, opt: opt}
}

const (
	claimSQL = `SELECT id, product_id, version, event_type, payload, created_at FROM product_outbox
WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`
	markSQL     = `UPDATE product_outbox SET published_at = now(), attempts = attempts + 1, last_error = NULL WHERE id = ANY($1)`
	markFailSQL = `UPDATE product_outbox SET attempts = attempts + 1, last_error = left($2, 500) WHERE id = ANY($1) AND published_at IS NULL`
	cleanupSQL  = `DELETE FROM product_outbox WHERE id IN (SELECT id FROM product_outbox
WHERE published_at IS NOT NULL AND published_at < now() - $1::interval ORDER BY published_at LIMIT $2)`
)

// ErrPublish оборачивает ошибку публикации (Kafka), чтобы отличать её от ошибок PostgreSQL.
type ErrPublish struct{ Err error }

func (e *ErrPublish) Error() string { return "publish: " + e.Err.Error() }
func (e *ErrPublish) Unwrap() error { return e.Err }

// Once — одна транзакция: claim до Batch неопубликованных строк (FOR UPDATE SKIP LOCKED — несколько relay не
// мешают друг другу), публикация, пометка published_at, COMMIT. Ошибка публикации — ROLLBACK (строки остаются
// в очереди) и отметка attempts/last_error. Возвращает число опубликованных строк.
func (r *Relay) Once(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	rows, err := tx.Query(ctx, claimSQL, r.opt.Batch)
	if err != nil {
		return 0, err
	}
	var msgs []Message
	var ids []int64
	for rows.Next() {
		var m Message
		var payload []byte
		if err := rows.Scan(&m.EventID, &m.ProductID, &m.Version, &m.Type, &payload, &m.OccurredAt); err != nil {
			rows.Close()
			return 0, err
		}
		m.Data = json.RawMessage(payload)
		m.OccurredAt = m.OccurredAt.UTC()
		msgs = append(msgs, m)
		ids = append(ids, m.EventID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(msgs) == 0 {
		return 0, tx.Commit(ctx)
	}
	pctx, cancel := context.WithTimeout(ctx, r.opt.PublishTimeout)
	perr := r.pub.Publish(pctx, msgs)
	cancel()
	if perr != nil {
		_ = tx.Rollback(context.Background())
		// Отдельной короткой транзакцией: сколько раз строку пытались опубликовать и почему не вышло.
		mctx, mcancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		_, _ = r.pool.Exec(mctx, markFailSQL, ids, perr.Error())
		mcancel()
		return 0, &ErrPublish{perr}
	}
	if _, err := tx.Exec(ctx, markSQL, ids); err != nil {
		return 0, err // строки останутся в очереди и будут опубликованы повторно (дубликаты допустимы)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	d := time.Since(msgs[len(msgs)-1].OccurredAt).Milliseconds()
	r.lastDelayMs.Store(d)
	for {
		m := r.maxDelayMs.Load()
		if d <= m || r.maxDelayMs.CompareAndSwap(m, d) {
			break
		}
	}
	r.published.Add(int64(len(msgs)))
	r.batches.Add(1)
	return len(msgs), nil
}

// Cleanup удаляет опубликованные строки старше Retention (пачками). Неопубликованные не трогает никогда.
func (r *Relay) Cleanup(ctx context.Context) (int64, error) {
	if r.opt.Retention <= 0 {
		return 0, nil
	}
	var total int64
	for {
		tag, err := r.pool.Exec(ctx, cleanupSQL, r.opt.Retention.String(), r.opt.CleanupBatch)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < int64(r.opt.CleanupBatch) {
			r.cleaned.Add(total)
			return total, nil
		}
	}
}

// Run публикует, пока ctx не отменён. Ошибки не завершают цикл: пауза растёт экспоненциально до BackoffMax.
func (r *Relay) Run(ctx context.Context) error {
	backoff := r.opt.BackoffMin
	failing := false
	nextCleanup := time.Now().Add(r.opt.CleanupEvery)
	for ctx.Err() == nil {
		n, err := r.Once(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			var pe *ErrPublish
			if errors.As(err, &pe) {
				r.publishErrs.Add(1)
			} else {
				r.dbErrs.Add(1)
			}
			r.setErr(err)
			if !failing {
				r.opt.Logger.Printf("relay: ошибка (%v) — события остаются в outbox, повтор с паузой до %s", err, r.opt.BackoffMax)
				failing = true
			}
			sleep(ctx, jitter(backoff))
			backoff = min(backoff*2, r.opt.BackoffMax)
			continue
		}
		if failing {
			r.opt.Logger.Printf("relay: публикация восстановлена")
			failing = false
		}
		backoff = r.opt.BackoffMin
		if time.Now().After(nextCleanup) {
			if c, err := r.Cleanup(ctx); err != nil {
				r.opt.Logger.Printf("relay: очистка outbox: %v", err)
			} else if c > 0 {
				r.opt.Logger.Printf("relay: очистка outbox: удалено %d опубликованных строк старше %s", c, r.opt.Retention)
			}
			nextCleanup = time.Now().Add(r.opt.CleanupEvery)
		}
		if n < r.opt.Batch {
			sleep(ctx, r.opt.Poll) // полный батч — очередь не пуста, следующий сразу
		}
	}
	return ctx.Err()
}

func (r *Relay) setErr(err error) {
	r.mu.Lock()
	r.lastErr = err.Error()
	r.mu.Unlock()
}

// RelayStats — счётчики relay с момента старта.
type RelayStats struct {
	Published     int64  `json:"published"`
	Batches       int64  `json:"batches"`
	PublishErrors int64  `json:"publish_errors"` // неудачные публикации батча (Kafka)
	DBErrors      int64  `json:"db_errors"`      // ошибки PostgreSQL
	Cleaned       int64  `json:"cleaned"`
	LastDelayMs   int64  `json:"last_delay_ms"` // created_at → публикация, последнее событие последнего батча
	MaxDelayMs    int64  `json:"max_delay_ms"`
	LastError     string `json:"last_error,omitempty"`
}

func (r *Relay) Stats() RelayStats {
	r.mu.Lock()
	le := r.lastErr
	r.mu.Unlock()
	return RelayStats{Published: r.published.Load(), Batches: r.batches.Load(), PublishErrors: r.publishErrs.Load(),
		DBErrors: r.dbErrs.Load(), Cleaned: r.cleaned.Load(), LastDelayMs: r.lastDelayMs.Load(), MaxDelayMs: r.maxDelayMs.Load(), LastError: le}
}

// Pending — число неопубликованных строк и возраст самой старой (для логов и проверок).
func Pending(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (n int64, oldest time.Duration, err error) {
	var secs float64
	err = q.QueryRow(ctx, `SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) FROM product_outbox WHERE published_at IS NULL`).Scan(&n, &secs)
	return n, time.Duration(secs * float64(time.Second)), err
}

func jitter(d time.Duration) time.Duration {
	return d/2 + time.Duration(rand.Int63n(int64(d)/2+1))
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
