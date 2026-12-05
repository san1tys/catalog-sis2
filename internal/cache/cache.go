// Package cache — опциональный cache-aside для публичных карточек товара (GetProduct).
//
// Семантика:
//   - чтение: GET catalog:v2:product:{id} → карточка: hit; ключа нет или в нём tombstone: miss → PostgreSQL →
//     если товар найден (активен) — условный SET (см. ниже) с TTL. NotFound (нет товара или скрыт) и ошибки
//     PostgreSQL не кэшируются;
//   - значение ключа версионировано: карточка "c<version>:<json>" или tombstone "t<version>" (инвалидация
//     версией version: все карточки с меньшей версией устарели);
//   - заполнение (Fill) — атомарный условный SET в Redis (Lua): карточка версии N записывается, только если в
//     ключе нет карточки или tombstone версии > N;
//   - инвалидация (Invalidate, версия V из события или из ответа записи) — атомарно (Lua): если в ключе нет
//     карточки или tombstone версии >= V, ключ заменяется на tombstone V с TTL кэша. Повтор и переупорядочивание
//     инвалидаций безопасны: состояние ключа монотонно по версии;
//   - админское чтение в кэш не ходит (решает сервис: он просто не вызывает Cache);
//   - каждая операция с Redis ограничена коротким таймаутом; при ошибке/таймауте запрос обслуживается из
//     PostgreSQL, а кэш на окно Bypass (по умолчанию 1 с) не используется для чтений, чтобы недоступный
//     Redis не добавлял таймаут к каждому запросу. По истечении окна ровно один запрос пробует Redis
//     (probe): успех закрывает окно, ошибка продлевает его;
//   - инвалидация выполняется и во время bypass-окна. Ошибка не делает запись неуспешной: она считается
//     в invalidation_errors; надёжную инвалидацию делает consumer событий outbox → Kafka (повторяет до успеха).
//
// Гонка «чтение miss → запись + инвалидация → SET старого значения» (в том числе между разными pod): читатель
// прочитал из PostgreSQL версию N, писатель закоммитил N+1, инвалидация записала tombstone N+1, затем читатель
// пытается записать N. Условный SET видит tombstone N+1 > N и не пишет. Если SET старой версии успел раньше
// инвалидации, инвалидация N+1 заменит его tombstone. После обработки инвалидации версии V карточка версии < V
// в ключ попасть не может, пока жив tombstone (TTL кэша ≫ таймаута запроса, за который читатель делает SET).
package cache

import (
	"bytes"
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
// достаточно поднять версию, старые ключи истекут по TTL. v2 — версионированные значения и tombstone.
const KeyPrefix = "catalog:v2:product:"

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
// дедлайн контекста, не повторять операцию при ошибке и выполнять SetIfNewer и Invalidate атомарно
// по правилам FillAllowed и InvalidateNeeded.
type Backend interface {
	Get(ctx context.Context, key string) ([]byte, error) // ErrNil, если ключа нет
	// SetIfNewer записывает val (уже закодированную карточку версии ver), если FillAllowed(текущее, ver).
	SetIfNewer(ctx context.Context, key string, ver int64, val []byte, ttl time.Duration) (bool, error)
	// Invalidate записывает tombstone версии ver, если InvalidateNeeded(текущее, ver).
	Invalidate(ctx context.Context, key string, ver int64, ttl time.Duration) (bool, error)
	Close() error
}

// Вид значения ключа.
const (
	KindCard      = 'c' // "c<version>:<json карточки>"
	KindTombstone = 't' // "t<version>"
)

// EncodeCard кодирует карточку: "c<version>:" + JSON.
func EncodeCard(p *domain.Product) ([]byte, error) {
	j, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	b := make([]byte, 0, len(j)+24)
	b = append(b, KindCard)
	b = strconv.AppendInt(b, p.Version, 10)
	b = append(b, ':')
	return append(b, j...), nil
}

// EncodeTombstone кодирует tombstone версии ver: "t<version>".
func EncodeTombstone(ver int64) []byte { return strconv.AppendInt([]byte{KindTombstone}, ver, 10) }

// ParseValue разбирает значение ключа. ok=false — формат не распознан (старый формат или мусор).
// Для карточки payload — JSON после двоеточия; для tombstone payload пуст.
func ParseValue(b []byte) (kind byte, ver int64, payload []byte, ok bool) {
	if len(b) < 2 || (b[0] != KindCard && b[0] != KindTombstone) {
		return 0, 0, nil, false
	}
	end := len(b)
	if b[0] == KindCard {
		i := bytes.IndexByte(b, ':')
		if i < 0 {
			return 0, 0, nil, false
		}
		end, payload = i, b[i+1:]
	}
	v, err := strconv.ParseInt(string(b[1:end]), 10, 64)
	if err != nil || v < 1 {
		return 0, 0, nil, false
	}
	return b[0], v, payload, true
}

// FillAllowed — можно ли записать карточку версии ver поверх текущего значения cur (nil — ключа нет).
// Нельзя, если в ключе карточка или tombstone более новой версии. Карточка той же версии перезаписывается
// (содержимое версии неизменно, а повреждённое значение так чинится); нераспознанное значение — тоже.
// Lua-скрипт RedisBackend повторяет это правило.
func FillAllowed(cur []byte, ver int64) bool {
	if cur == nil {
		return true
	}
	_, cv, _, ok := ParseValue(cur)
	return !ok || cv <= ver
}

// InvalidateNeeded — нужно ли заменить текущее значение cur на tombstone версии ver: да, если ключа нет
// или в нём значение более старой версии (или нераспознанное). Карточка или tombstone версии >= ver
// остаются: повторная и запоздавшая инвалидация ничего не меняет.
func InvalidateNeeded(cur []byte, ver int64) bool {
	if cur == nil {
		return true
	}
	_, cv, _, ok := ParseValue(cur)
	return !ok || cv < ver
}

// Options — настройки кэша.
type Options struct {
	TTL     time.Duration // время жизни карточки и tombstone в Redis
	Timeout time.Duration // потолок одной операции с Redis
	Bypass  time.Duration // окно без чтений из Redis после ошибки
	Logger  *log.Logger   // nil — стандартный log; для тишины — log.New(io.Discard, "", 0)
	// FillDelay — искусственная пауза между чтением PostgreSQL и SET (только для проверки гонки на стенде:
	// расширяет окно «прочитал старое → инвалидация → SET»). 0 — без паузы.
	FillDelay time.Duration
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
	if o.FillDelay < 0 {
		o.FillDelay = 0
	}
	if o.Logger == nil {
		o.Logger = log.Default()
	}
}

// Cache — cache-aside поверх Backend. nil *Cache не используется: сервис проверяет nil сам.
type Cache struct {
	b   Backend
	opt Options
	// bypassUntil — UnixNano конца bypass-окна; 0 — Redis считается доступным.
	bypassUntil atomic.Int64

	hits, misses, tombMisses, bypass, errs, decodeErrs atomic.Uint64
	sets, setErrs, setSkipped                          atomic.Uint64
	invalidations, invalNoop, invalErrs, bypassEntered atomic.Uint64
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

// Lookup читает карточку из Redis. SourceHit — p готова к отдаче; SourceMiss — нужно читать PostgreSQL
// и затем вызвать Fill; SourceBypass — читать PostgreSQL, Fill не нужен.
func (c *Cache) Lookup(ctx context.Context, id int64) (*domain.Product, Source) {
	ok, probe := c.allow()
	if !ok {
		c.bypass.Add(1)
		return nil, SourceBypass
	}
	octx, cancel := context.WithTimeout(ctx, c.opt.Timeout)
	b, err := c.b.Get(octx, Key(id))
	cancel()
	switch {
	case errors.Is(err, ErrNil):
		c.recovered(probe)
		c.misses.Add(1)
		return nil, SourceMiss
	case err != nil:
		c.fail(ctx, "GET", err)
		c.bypass.Add(1)
		return nil, SourceBypass
	}
	c.recovered(probe)
	kind, ver, payload, ok := ParseValue(b)
	if ok && kind == KindTombstone {
		c.misses.Add(1)
		c.tombMisses.Add(1)
		return nil, SourceMiss
	}
	var p domain.Product
	if !ok || json.Unmarshal(payload, &p) != nil || p.ID != id || p.Version != ver || p.Status != domain.StatusActive {
		// Повреждённое или чужое значение: читаем PostgreSQL и перезаписываем ключ.
		c.decodeErrs.Add(1)
		c.misses.Add(1)
		return nil, SourceMiss
	}
	c.hits.Add(1)
	return &p, SourceHit
}

// Fill записывает в Redis карточку, прочитанную из PostgreSQL после miss. Кэшируются только активные
// товары. Запись условная (SetIfNewer): более старая версия не перезаписывает новую и tombstone.
func (c *Cache) Fill(ctx context.Context, id int64, p *domain.Product) {
	if p == nil || p.ID != id || p.Status != domain.StatusActive || p.Version < 1 {
		return
	}
	if c.opt.FillDelay > 0 {
		t := time.NewTimer(c.opt.FillDelay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return
		}
	}
	if ok, _ := c.allow(); !ok {
		return
	}
	b, err := EncodeCard(p)
	if err != nil {
		c.setErrs.Add(1)
		return
	}
	octx, cancel := context.WithTimeout(ctx, c.opt.Timeout)
	written, err := c.b.SetIfNewer(octx, Key(id), p.Version, b, c.opt.TTL)
	cancel()
	if err != nil {
		c.setErrs.Add(1)
		c.fail(ctx, "SET", err)
		return
	}
	if !written {
		c.setSkipped.Add(1)
		return
	}
	c.sets.Add(1)
}

// Invalidate помечает устаревшими карточки версии < ver (tombstone ver). Вызывается после успешной записи
// (ver — новая версия) и consumer событий. Выполняется и во время bypass-окна. Отмена контекста запроса
// на операцию не влияет (запись уже закоммичена), таймаут — свой. Возвращает ошибку Redis (для consumer:
// он повторяет инвалидацию до успеха); сервис ошибку только считает.
func (c *Cache) Invalidate(ctx context.Context, id, ver int64) error {
	if ver < 1 {
		return fmt.Errorf("cache: invalidate %d: версия должна быть >= 1", id)
	}
	octx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opt.Timeout)
	changed, err := c.b.Invalidate(octx, Key(id), ver, c.opt.TTL)
	cancel()
	if err != nil {
		c.invalErrs.Add(1)
		c.errs.Add(1)
		return err
	}
	if changed {
		c.invalidations.Add(1)
	} else {
		c.invalNoop.Add(1)
	}
	return nil
}

// Stats — счётчики с момента старта процесса.
type Stats struct {
	Hits               uint64  `json:"hits"`
	Misses             uint64  `json:"misses"`
	TombstoneMisses    uint64  `json:"tombstone_misses"` // miss из-за tombstone (учтены и в misses)
	Bypass             uint64  `json:"bypass"`           // чтения мимо кэша из-за ошибки Redis или bypass-окна
	Errors             uint64  `json:"errors"`           // ошибки/таймауты операций Redis (GET/SET/инвалидация)
	DecodeErrors       uint64  `json:"decode_errors"`    // значение в Redis не разобралось (учтено и как miss)
	BypassEntered      uint64  `json:"bypass_entered"`   // сколько раз включалось bypass-окно
	Sets               uint64  `json:"sets"`
	SetErrors          uint64  `json:"set_errors"`
	SetSkipped         uint64  `json:"set_skipped_stale"`  // условный SET не записал: в ключе новее версия или tombstone
	Invalidations      uint64  `json:"invalidations"`      // tombstone записан
	InvalidationNoop   uint64  `json:"invalidations_noop"` // в ключе уже версия >= инвалидируемой (повтор/опоздание)
	InvalidationErrors uint64  `json:"invalidation_errors"`
	HitRate            float64 `json:"hit_rate"` // hits / (hits + misses + bypass)
	PGReads            uint64  `json:"pg_reads"` // misses + bypass: публичные чтения, ушедшие в PostgreSQL
}

// Stats возвращает снимок счётчиков.
func (c *Cache) Stats() Stats {
	s := Stats{Hits: c.hits.Load(), Misses: c.misses.Load(), TombstoneMisses: c.tombMisses.Load(), Bypass: c.bypass.Load(),
		Errors: c.errs.Load(), DecodeErrors: c.decodeErrs.Load(), BypassEntered: c.bypassEntered.Load(), Sets: c.sets.Load(),
		SetErrors: c.setErrs.Load(), SetSkipped: c.setSkipped.Load(), Invalidations: c.invalidations.Load(),
		InvalidationNoop: c.invalNoop.Load(), InvalidationErrors: c.invalErrs.Load()}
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
