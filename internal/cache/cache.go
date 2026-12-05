// Package cache — опциональный cache-aside для публичных карточек товара (GetProduct).
//
// Семантика:
//   - чтение: GET catalog:v1:product:{id} → hit: карточка из Redis; miss: PostgreSQL → если товар найден
//     (активен) — SET с TTL. NotFound (нет товара или скрыт) и ошибки PostgreSQL не кэшируются;
//   - запись: после УСПЕШНЫХ UpdateProduct/HideProduct — DEL ключа. Неуспешные (конфликт версии, not found,
//     ошибка) кэш не трогают. CreateProduct инвалидации не требует: новый id раньше мог дать только 404,
//     а 404 не кэшируется, значит ключа нового товара в Redis быть не может;
//   - админское чтение в кэш не ходит (решает сервис: он просто не вызывает Cache);
//   - каждая операция с Redis ограничена коротким таймаутом; при ошибке/таймауте запрос обслуживается из
//     PostgreSQL, а кэш на окно Bypass (по умолчанию 1 с) не используется для чтений, чтобы недоступный
//     Redis не добавлял таймаут к каждому запросу. По истечении окна ровно один запрос пробует Redis
//     (probe): успех закрывает окно, ошибка продлевает его;
//   - DEL выполняется и во время bypass-окна (записей мало, а пропуск DEL после кратковременного сбоя
//     оставил бы устаревшую карточку до TTL). Ошибка DEL не делает запись неуспешной: она считается
//     в invalidation_errors, устаревание в этом случае ограничено TTL.
//
// Гонка «чтение miss → запись + DEL → SET старого значения»: читатель прочитал из PostgreSQL версию N,
// писатель закоммитил N+1 и удалил ключ, затем читатель записал в Redis версию N — она живёт до TTL.
// Внутри одного процесса окно сужено счётчиками инвалидаций (generation): читатель запоминает счётчик
// полосы id до чтения из PostgreSQL и не делает SET, если к моменту SET счётчик изменился (писатель
// увеличивает его до DEL). Остаётся узкое окно между проверкой счётчика и самим SET, а также гонка между
// разными pod (счётчик локален процессу) — в обоих случаях устаревание ограничено TTL.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/adilbek/catalog-sis2/internal/domain"
)

// KeyPrefix — префикс ключей с версией схемы значения: при изменении формата карточки
// достаточно поднять версию, старые ключи истекут по TTL.
const KeyPrefix = "catalog:v1:product:"

// Key возвращает ключ Redis публичной карточки.
func Key(id int64) string { return KeyPrefix + strconv.FormatInt(id, 10) }

// Значения по умолчанию.
const (
	DefaultTTL     = 60 * time.Second
	DefaultTimeout = 50 * time.Millisecond
	DefaultBypass  = time.Second
)

// ErrNil — ключа нет (miss). Backend возвращает её из Get.
var ErrNil = errors.New("cache: key not found")

// Backend — минимальный набор операций хранилища кэша. Реализация обязана сама соблюдать
// дедлайн контекста и не повторять операцию при ошибке.
type Backend interface {
	Get(ctx context.Context, key string) ([]byte, error) // ErrNil, если ключа нет
	Set(ctx context.Context, key string, val []byte, ttl time.Duration) error
	Del(ctx context.Context, key string) error
	Close() error
}

// Options — настройки кэша.
type Options struct {
	TTL     time.Duration // время жизни карточки в Redis
	Timeout time.Duration // потолок одной операции с Redis
	Bypass  time.Duration // окно без чтений из Redis после ошибки
	Logger  *log.Logger   // nil — стандартный log; для тишины — log.New(io.Discard, "", 0)
}

func (o *Options) defaults() {
	if o.TTL <= 0 {
		o.TTL = DefaultTTL
	}
	if o.Timeout <= 0 {
		o.Timeout = DefaultTimeout
	}
	if o.Bypass < 0 {
		o.Bypass = 0
	}
	if o.Logger == nil {
		o.Logger = log.Default()
	}
}

// genStripes — число полос счётчиков инвалидаций (id % genStripes). Совпадение полосы у разных id
// лишь иногда отменяет SET (лишний miss позже), на корректность не влияет.
const genStripes = 4096

// Cache — cache-aside поверх Backend. nil *Cache не используется: сервис проверяет nil сам.
type Cache struct {
	b    Backend
	opt  Options
	gens [genStripes]atomic.Uint64
	// bypassUntil — UnixNano конца bypass-окна; 0 — Redis считается доступным.
	bypassUntil atomic.Int64

	hits, misses, bypass, errs, decodeErrs  atomic.Uint64
	sets, setErrs, setSkipped               atomic.Uint64
	invalidations, invalErrs, bypassEntered atomic.Uint64
}

// New создаёт кэш над backend.
func New(b Backend, opt Options) *Cache {
	opt.defaults()
	return &Cache{b: b, opt: opt}
}

// Options возвращает действующие настройки.
func (c *Cache) Options() Options { return c.opt }

// Close закрывает backend.
func (c *Cache) Close() error { return c.b.Close() }

// Ticket — состояние, запомненное при miss, для решения о SET после чтения из PostgreSQL.
type Ticket struct {
	gen   uint64
	valid bool
}

// allow решает, ходить ли в Redis на чтение. probe=true — окно истекло и этот запрос проверяет Redis.
func (c *Cache) allow() (ok, probe bool) {
	u := c.bypassUntil.Load()
	if u == 0 {
		return true, false
	}
	now := time.Now().UnixNano()
	if now < u {
		return false, false
	}
	// Окно истекло: пропускаем ровно один запрос, остальным — новое окно, пока он не вернётся.
	if c.bypassUntil.CompareAndSwap(u, now+int64(c.opt.Bypass)) {
		return true, true
	}
	return false, false
}

// fail учитывает ошибку Redis. Ошибки из-за отмены/дедлайна самого запроса (клиент ушёл, бюджет
// запроса исчерпан раньше таймаута Redis) не считаются сбоем Redis и bypass не включают.
func (c *Cache) fail(parent context.Context, op string, err error) {
	if requestEnded(parent) {
		return
	}
	c.errs.Add(1)
	if c.opt.Bypass <= 0 {
		return
	}
	prev := c.bypassUntil.Swap(time.Now().Add(c.opt.Bypass).UnixNano())
	if prev == 0 {
		c.bypassEntered.Add(1)
		c.opt.Logger.Printf("cache: Redis %s: %v — bypass на %s (чтения из PostgreSQL)", op, err, c.opt.Bypass)
	}
}

// requestEnded: запрос отменён или его дедлайн истёк. Сетевой deadline сокета, выставленный go-redis
// по дедлайну контекста, может сработать чуть раньше таймера самого контекста, поэтому дедлайн
// проверяется и напрямую.
func requestEnded(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	dl, ok := ctx.Deadline()
	return ok && time.Until(dl) <= time.Millisecond
}

func (c *Cache) recovered(probe bool) {
	if probe && c.bypassUntil.Swap(0) != 0 {
		c.opt.Logger.Printf("cache: Redis снова доступен — bypass снят")
	}
}

func (c *Cache) gen(id int64) *atomic.Uint64 { return &c.gens[uint64(id)%genStripes] }

// Lookup читает карточку из Redis. SourceHit — p готова к отдаче; SourceMiss — нужно читать PostgreSQL
// и затем вызвать Fill с Ticket; SourceBypass — читать PostgreSQL, Fill не нужен.
func (c *Cache) Lookup(ctx context.Context, id int64) (*domain.Product, Source, Ticket) {
	ok, probe := c.allow()
	if !ok {
		c.bypass.Add(1)
		return nil, SourceBypass, Ticket{}
	}
	t := Ticket{gen: c.gen(id).Load(), valid: true}
	octx, cancel := context.WithTimeout(ctx, c.opt.Timeout)
	b, err := c.b.Get(octx, Key(id))
	cancel()
	switch {
	case errors.Is(err, ErrNil):
		c.recovered(probe)
		c.misses.Add(1)
		return nil, SourceMiss, t
	case err != nil:
		c.fail(ctx, "GET", err)
		c.bypass.Add(1)
		return nil, SourceBypass, Ticket{}
	}
	c.recovered(probe)
	var p domain.Product
	if err := json.Unmarshal(b, &p); err != nil || p.ID != id || p.Status != domain.StatusActive {
		// Повреждённое или чужое значение: читаем PostgreSQL и перезаписываем ключ.
		c.decodeErrs.Add(1)
		c.misses.Add(1)
		return nil, SourceMiss, t
	}
	c.hits.Add(1)
	return &p, SourceHit, Ticket{}
}

// Fill записывает в Redis карточку, прочитанную из PostgreSQL после miss. Кэшируются только активные
// товары. SET пропускается, если после Lookup в этом процессе была инвалидация полосы id.
func (c *Cache) Fill(ctx context.Context, id int64, p *domain.Product, t Ticket) {
	if !t.valid || p == nil || p.ID != id || p.Status != domain.StatusActive {
		return
	}
	if ok, _ := c.allow(); !ok {
		return
	}
	b, err := json.Marshal(p)
	if err != nil {
		c.setErrs.Add(1)
		return
	}
	if c.gen(id).Load() != t.gen {
		c.setSkipped.Add(1)
		return
	}
	octx, cancel := context.WithTimeout(ctx, c.opt.Timeout)
	err = c.b.Set(octx, Key(id), b, c.opt.TTL)
	cancel()
	if err != nil {
		c.setErrs.Add(1)
		c.fail(ctx, "SET", err)
		return
	}
	c.sets.Add(1)
}

// Invalidate удаляет карточку после успешной записи. Вызывается и во время bypass-окна. Отмена
// контекста запроса на DEL не влияет (запись уже закоммичена), таймаут — свой.
func (c *Cache) Invalidate(ctx context.Context, id int64) {
	c.gen(id).Add(1) // до DEL: параллельный читатель с более ранним Ticket не запишет старое значение
	octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opt.Timeout)
	err := c.b.Del(octx, Key(id))
	cancel()
	if err != nil {
		c.invalErrs.Add(1)
		c.errs.Add(1)
		c.opt.Logger.Printf("cache: DEL %s: %v — карточка может устареть до TTL %s", Key(id), err, c.opt.TTL)
		return
	}
	c.invalidations.Add(1)
}

// Stats — счётчики с момента старта процесса.
type Stats struct {
	Hits               uint64  `json:"hits"`
	Misses             uint64  `json:"misses"`
	Bypass             uint64  `json:"bypass"`         // чтения мимо кэша из-за ошибки Redis или bypass-окна
	Errors             uint64  `json:"errors"`         // ошибки/таймауты операций Redis (GET/SET/DEL)
	DecodeErrors       uint64  `json:"decode_errors"`  // значение в Redis не разобралось (учтено и как miss)
	BypassEntered      uint64  `json:"bypass_entered"` // сколько раз включалось bypass-окно
	Sets               uint64  `json:"sets"`
	SetErrors          uint64  `json:"set_errors"`
	SetSkipped         uint64  `json:"set_skipped_invalidated"` // SET отменён: была инвалидация после чтения
	Invalidations      uint64  `json:"invalidations"`
	InvalidationErrors uint64  `json:"invalidation_errors"`
	HitRate            float64 `json:"hit_rate"` // hits / (hits + misses + bypass)
	PGReads            uint64  `json:"pg_reads"` // misses + bypass: публичные чтения, ушедшие в PostgreSQL
}

// Stats возвращает снимок счётчиков.
func (c *Cache) Stats() Stats {
	s := Stats{Hits: c.hits.Load(), Misses: c.misses.Load(), Bypass: c.bypass.Load(), Errors: c.errs.Load(),
		DecodeErrors: c.decodeErrs.Load(), BypassEntered: c.bypassEntered.Load(), Sets: c.sets.Load(),
		SetErrors: c.setErrs.Load(), SetSkipped: c.setSkipped.Load(), Invalidations: c.invalidations.Load(),
		InvalidationErrors: c.invalErrs.Load()}
	s.PGReads = s.Misses + s.Bypass
	if n := s.Hits + s.PGReads; n > 0 {
		s.HitRate = float64(s.Hits) / float64(n)
	}
	return s
}

// WriteStats печатает счётчики одной строкой JSON: "cache-stats: {...}".
func (c *Cache) WriteStats(w io.Writer) {
	if b, err := json.Marshal(c.Stats()); err == nil {
		fmt.Fprintf(w, "cache-stats: %s\n", b)
	}
}
