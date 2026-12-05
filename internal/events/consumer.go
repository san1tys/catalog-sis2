package events

import (
	"context"
	"io"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Invalidator — инвалидация карточки версией (реализует *cache.Cache). Должна быть идемпотентной и монотонной
// по версии: повтор и более старая версия ничего не меняют.
type Invalidator interface {
	Invalidate(ctx context.Context, id, ver int64) error
}

// Handler обрабатывает батч событий: по каждому товару — одна инвалидация максимальной версией из батча.
// product.created не инвалидирует: до создания id давал только 404, а 404 не кэшируется (карточки нет).
type Handler struct {
	inv Invalidator

	events, applied, created, collapsed, errs atomic.Int64
	lastDelayMs, maxDelayMs                   atomic.Int64
}

func NewHandler(inv Invalidator) *Handler { return &Handler{inv: inv} }

// Plan сводит батч к списку (товар, версия) для инвалидации: максимум версии по товару, без product.created
// (если в батче для товара только created). Порядок — по id товара (детерминированно).
func Plan(msgs []Message) (todo [][2]int64, created, collapsed int) {
	maxVer := map[int64]int64{}
	for _, m := range msgs {
		if m.Type == TypeCreated {
			created++
			continue
		}
		if v, ok := maxVer[m.ProductID]; ok {
			collapsed++
			if m.Version <= v {
				continue
			}
		}
		maxVer[m.ProductID] = m.Version
	}
	for id, v := range maxVer {
		todo = append(todo, [2]int64{id, v})
	}
	sort.Slice(todo, func(i, j int) bool { return todo[i][0] < todo[j][0] })
	return todo, created, collapsed
}

// Handle применяет батч. Ошибка — батч нужно повторить целиком (уже применённые инвалидации при повторе
// ничего не меняют). Счётчики событий увеличиваются только при успехе.
func (h *Handler) Handle(ctx context.Context, msgs []Message) error {
	todo, created, collapsed := Plan(msgs)
	for _, t := range todo {
		if err := h.inv.Invalidate(ctx, t[0], t[1]); err != nil {
			h.errs.Add(1)
			return err
		}
	}
	h.events.Add(int64(len(msgs)))
	h.applied.Add(int64(len(todo)))
	h.created.Add(int64(created))
	h.collapsed.Add(int64(collapsed))
	if len(msgs) > 0 {
		var oldest time.Time
		for _, m := range msgs {
			if oldest.IsZero() || m.OccurredAt.Before(oldest) {
				oldest = m.OccurredAt
			}
		}
		d := time.Since(oldest).Milliseconds()
		h.lastDelayMs.Store(d)
		for {
			m := h.maxDelayMs.Load()
			if d <= m || h.maxDelayMs.CompareAndSwap(m, d) {
				break
			}
		}
	}
	return nil
}

// HandlerStats — счётчики обработчика.
type HandlerStats struct {
	Events        int64 `json:"events"`          // обработанных событий (включая дубликаты и created)
	Invalidations int64 `json:"invalidations"`   // вызовов инвалидации (товар × батч)
	Created       int64 `json:"created_skipped"` // product.created без инвалидации
	Collapsed     int64 `json:"collapsed"`       // событий, свёрнутых в одну инвалидацию с другими того же товара
	Errors        int64 `json:"errors"`          // неудачные попытки батча (Redis), батч повторяется
	LastDelayMs   int64 `json:"last_delay_ms"`   // occurred_at самого старого события батча → обработка
	MaxDelayMs    int64 `json:"max_delay_ms"`
}

func (h *Handler) Stats() HandlerStats {
	return HandlerStats{Events: h.events.Load(), Invalidations: h.applied.Load(), Created: h.created.Load(),
		Collapsed: h.collapsed.Load(), Errors: h.errs.Load(), LastDelayMs: h.lastDelayMs.Load(), MaxDelayMs: h.maxDelayMs.Load()}
}

// Source — источник записей для Consumer (Kafka в бою, срез в тестах).
type Source interface {
	// Poll возвращает следующую порцию записей (значения сообщений). Пустая порция без ошибки — ничего нового.
	Poll(ctx context.Context) ([]Record, error)
	// Commit фиксирует обработку записей (offset после последней записи каждой партиции).
	Commit(ctx context.Context, recs []Record) error
	// Done вызывается после обработки порции (разрешает ребалансировку).
	Done()
}

// Record — запись источника.
type Record struct {
	Value     []byte
	Partition int32
	Offset    int64
	Raw       any // исходная запись (для Commit)
}

// ConsumerOptions — настройки цикла потребителя.
type ConsumerOptions struct {
	BackoffMin, BackoffMax time.Duration // пауза между повторами батча при ошибке инвалидации (200ms … 5s)
	Logger                 *log.Logger
}

// Consumer — цикл: Poll → разбор → Handle (повтор до успеха) → Commit → Done. Offset коммитится только после
// успешной обработки всех записей порции: при падении между обработкой и коммитом записи придут снова (at-least-once),
// повторная инвалидация безопасна.
type Consumer struct {
	src Source
	h   *Handler
	opt ConsumerOptions

	polls, records, malformed, commits, commitErrs, pollErrs atomic.Int64
	mu                                                       sync.Mutex
	lastErr                                                  string
}

func NewConsumer(src Source, h *Handler, opt ConsumerOptions) *Consumer {
	if opt.BackoffMin <= 0 {
		opt.BackoffMin = 200 * time.Millisecond
	}
	if opt.BackoffMax < opt.BackoffMin {
		opt.BackoffMax = 5 * time.Second
	}
	if opt.Logger == nil {
		opt.Logger = log.New(io.Discard, "", 0)
	}
	return &Consumer{src: src, h: h, opt: opt}
}

// Step — одна порция. Возвращает число записей и ошибку Poll/Commit (ошибки инвалидации повторяются внутри
// до успеха или отмены ctx; при отмене offset не коммитится).
func (c *Consumer) Step(ctx context.Context) (int, error) {
	recs, err := c.src.Poll(ctx)
	defer c.src.Done()
	if err != nil {
		c.pollErrs.Add(1)
		c.setErr(err)
		return 0, err
	}
	if len(recs) == 0 {
		return 0, nil
	}
	c.polls.Add(1)
	msgs := make([]Message, 0, len(recs))
	for _, r := range recs {
		m, err := Decode(r.Value)
		if err != nil {
			// Неразборчивое сообщение повтор не исправит: учитываем и пропускаем (DLQ на стенде нет).
			if c.malformed.Add(1) <= 5 {
				c.opt.Logger.Printf("consumer: пропуск записи p%d@%d: %v", r.Partition, r.Offset, err)
			}
			continue
		}
		msgs = append(msgs, m)
	}
	backoff := c.opt.BackoffMin
	failing := false
	for {
		err := c.h.Handle(ctx, msgs)
		if err == nil {
			break
		}
		c.setErr(err)
		if !failing {
			c.opt.Logger.Printf("consumer: инвалидация не удалась (%v) — offset не коммитится, повтор до успеха", err)
			failing = true
		}
		sleep(ctx, jitter(backoff))
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		backoff = min(backoff*2, c.opt.BackoffMax)
	}
	if failing {
		c.opt.Logger.Printf("consumer: инвалидация восстановлена")
	}
	c.records.Add(int64(len(recs)))
	if err := c.src.Commit(ctx, recs); err != nil {
		c.commitErrs.Add(1)
		c.setErr(err)
		c.opt.Logger.Printf("consumer: commit offset: %v (записи будут доставлены повторно — это безопасно)", err)
		return len(recs), err
	}
	c.commits.Add(1)
	return len(recs), nil
}

// Run обрабатывает порции до отмены ctx. Ошибки Poll (Kafka недоступна) — пауза с ростом до BackoffMax.
func (c *Consumer) Run(ctx context.Context) error {
	backoff := c.opt.BackoffMin
	failing := false
	for ctx.Err() == nil {
		_, err := c.Step(ctx)
		if err != nil && ctx.Err() == nil {
			if !failing {
				c.opt.Logger.Printf("consumer: %v — повтор с паузой до %s", err, c.opt.BackoffMax)
				failing = true
			}
			sleep(ctx, jitter(backoff))
			backoff = min(backoff*2, c.opt.BackoffMax)
			continue
		}
		if failing && err == nil {
			c.opt.Logger.Printf("consumer: чтение восстановлено")
			failing = false
		}
		backoff = c.opt.BackoffMin
	}
	return ctx.Err()
}

func (c *Consumer) setErr(err error) {
	c.mu.Lock()
	c.lastErr = err.Error()
	c.mu.Unlock()
}

// ConsumerStats — счётчики цикла и обработчика.
type ConsumerStats struct {
	Polls        int64        `json:"polls"`
	Records      int64        `json:"records"`
	Malformed    int64        `json:"malformed"`
	Commits      int64        `json:"commits"`
	CommitErrors int64        `json:"commit_errors"`
	PollErrors   int64        `json:"poll_errors"`
	Handler      HandlerStats `json:"handler"`
	LastError    string       `json:"last_error,omitempty"`
}

func (c *Consumer) Stats() ConsumerStats {
	c.mu.Lock()
	le := c.lastErr
	c.mu.Unlock()
	return ConsumerStats{Polls: c.polls.Load(), Records: c.records.Load(), Malformed: c.malformed.Load(), Commits: c.commits.Load(),
		CommitErrors: c.commitErrs.Load(), PollErrors: c.pollErrs.Load(), Handler: c.h.Stats(), LastError: le}
}
