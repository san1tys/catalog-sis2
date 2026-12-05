package service_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/adilbek/catalog-sis2/internal/cache/cachetest"
	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/seedgen"
	"github.com/adilbek/catalog-sis2/internal/service"
	"github.com/redis/go-redis/v9"
)

// countingStore считает публичные и админские чтения карточки.
type countingStore struct {
	service.Store
	public, admin atomic.Int64
	failGet       atomic.Bool
}

func (s *countingStore) GetProduct(ctx context.Context, id int64, hidden bool) (*domain.Product, error) {
	if hidden {
		s.admin.Add(1)
	} else {
		s.public.Add(1)
	}
	if s.failGet.Load() {
		return nil, domain.ErrUnavailable
	}
	return s.Store.GetProduct(ctx, id, hidden)
}

var quiet = log.New(io.Discard, "", 0)

func newCached(t *testing.T, b cache.Backend, opt cache.Options) (*service.Service, *countingStore, *cache.Cache) {
	t.Helper()
	st := &countingStore{Store: seedgen.NewStore(50)}
	svc := service.New(st)
	if opt.Logger == nil {
		opt.Logger = quiet
	}
	c := cache.New(b, opt)
	svc.SetCache(c)
	return svc, st, c
}

// get выполняет публичное чтение и возвращает источник из cache.Trace.
func get(t *testing.T, svc *service.Service, id int64) (*domain.Product, cache.Source, error) {
	t.Helper()
	ctx, tr := cache.WithTrace(context.Background())
	p, err := svc.GetProduct(ctx, id)
	return p, tr.Source(), err
}

func mustGet(t *testing.T, svc *service.Service, id int64, want cache.Source) *domain.Product {
	t.Helper()
	p, src, err := get(t, svc, id)
	if err != nil {
		t.Fatalf("GetProduct(%d): %v", id, err)
	}
	if src != want {
		t.Fatalf("GetProduct(%d): источник %q, ожидался %q", id, src, want)
	}
	return p
}

func price(v int64) domain.ProductPatch { return domain.ProductPatch{PriceMinor: &v} }

func TestCacheMissThenHit(t *testing.T) {
	b := cachetest.NewBackend()
	svc, st, c := newCached(t, b, cache.Options{TTL: 45 * time.Second})
	p1 := mustGet(t, svc, 7, cache.SourceMiss)
	if st.public.Load() != 1 {
		t.Fatalf("miss должен читать хранилище один раз, чтений %d", st.public.Load())
	}
	if ok, ttl := b.Has(cache.Key(7)); !ok || ttl != 45*time.Second {
		t.Fatalf("после miss ключ %s: есть=%v TTL=%s", cache.Key(7), ok, ttl)
	}
	p2 := mustGet(t, svc, 7, cache.SourceHit)
	if st.public.Load() != 1 {
		t.Fatalf("hit не должен обращаться к хранилищу, чтений %d", st.public.Load())
	}
	if p1.ID != p2.ID || p1.Version != p2.Version || p1.Title != p2.Title || p1.PriceMinor != p2.PriceMinor || !p1.UpdatedAt.Equal(p2.UpdatedAt) || p2.Attributes["color"] != p1.Attributes["color"] {
		t.Fatalf("карточка из кэша отличается: %+v vs %+v", p1, p2)
	}
	s := c.Stats()
	if s.Hits != 1 || s.Misses != 1 || s.Sets != 1 || s.PGReads != 1 || s.Bypass != 0 {
		t.Fatalf("счётчики: %+v", s)
	}
}

func TestCacheNotFoundAndStoreErrorsNotCached(t *testing.T) {
	b := cachetest.NewBackend()
	svc, st, c := newCached(t, b, cache.Options{})
	for i := 0; i < 2; i++ {
		if _, src, err := get(t, svc, 999); !errors.Is(err, domain.ErrNotFound) || src != cache.SourceMiss {
			t.Fatalf("несуществующий id: err=%v src=%q", err, src)
		}
	}
	if st.public.Load() != 2 || b.Sets.Load() != 0 {
		t.Fatalf("404 не кэшируется: чтений %d, SET %d", st.public.Load(), b.Sets.Load())
	}
	st.failGet.Store(true)
	if _, _, err := get(t, svc, 3); domain.CodeOf(err) != domain.CodeUnavailable {
		t.Fatalf("ошибка хранилища должна вернуться клиенту, получено %v", err)
	}
	if b.Sets.Load() != 0 || c.Stats().Sets != 0 {
		t.Fatal("ошибка хранилища не кэшируется")
	}
}

func TestCacheUpdateInvalidates(t *testing.T) {
	b := cachetest.NewBackend()
	svc, st, c := newCached(t, b, cache.Options{})
	p := mustGet(t, svc, 5, cache.SourceMiss)
	mustGet(t, svc, 5, cache.SourceHit)

	// Неуспешный Update (конфликт версии) кэш не трогает.
	if _, err := svc.UpdateProduct(context.Background(), 5, p.Version+10, price(777)); !errors.Is(err, domain.ErrVersionConflict) {
		t.Fatalf("ожидался конфликт версии, получено %v", err)
	}
	if b.Invals.Load() != 0 {
		t.Fatalf("неуспешный Update не должен инвалидировать, инвалидаций=%d", b.Invals.Load())
	}
	mustGet(t, svc, 5, cache.SourceHit)
	// Not found тоже не трогает.
	if _, err := svc.UpdateProduct(context.Background(), 9999, 1, price(1)); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("ожидался NotFound, получено %v", err)
	}
	if b.Invals.Load() != 0 {
		t.Fatal("Update несуществующего товара не должен инвалидировать")
	}

	up, err := svc.UpdateProduct(context.Background(), 5, p.Version, price(424242))
	if err != nil {
		t.Fatal(err)
	}
	if b.Invals.Load() != 1 || c.Stats().Invalidations != 1 {
		t.Fatalf("успешный Update: инвалидаций=%d, stats=%+v", b.Invals.Load(), c.Stats())
	}
	if kind, ver := b.State(cache.Key(5)); kind != cache.KindTombstone || ver != up.Version {
		t.Fatalf("после Update в ключе %c%d, ожидался tombstone версии %d", kind, ver, up.Version)
	}
	before := st.public.Load()
	got := mustGet(t, svc, 5, cache.SourceMiss)
	if got.Version != up.Version || got.PriceMinor != 424242 {
		t.Fatalf("после Update публичное чтение видит версию %d цену %d, ожидались %d и 424242", got.Version, got.PriceMinor, up.Version)
	}
	if st.public.Load() != before+1 {
		t.Fatal("после инвалидации карточка должна читаться из хранилища")
	}
	if hit := mustGet(t, svc, 5, cache.SourceHit); hit.Version != up.Version {
		t.Fatalf("в кэш легла версия %d, ожидалась %d", hit.Version, up.Version)
	}
}

func TestCacheHideInvalidates(t *testing.T) {
	b := cachetest.NewBackend()
	svc, st, _ := newCached(t, b, cache.Options{})
	p := mustGet(t, svc, 11, cache.SourceMiss)
	mustGet(t, svc, 11, cache.SourceHit)
	// Неуспешное скрытие (конфликт) не инвалидирует.
	if _, err := svc.HideProduct(context.Background(), 11, p.Version+1); !errors.Is(err, domain.ErrVersionConflict) {
		t.Fatalf("ожидался конфликт, получено %v", err)
	}
	mustGet(t, svc, 11, cache.SourceHit)
	if _, err := svc.HideProduct(context.Background(), 11, p.Version); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, src, err := get(t, svc, 11); !errors.Is(err, domain.ErrNotFound) || src != cache.SourceMiss {
			t.Fatalf("после скрытия: err=%v src=%q, ожидались NotFound и miss", err, src)
		}
	}
	if ok, _ := b.Has(cache.Key(11)); ok {
		t.Fatal("скрытый товар не должен лежать в кэше")
	}
	ctx, tr := cache.WithTrace(context.Background())
	adm, err := svc.GetProductAdmin(ctx, 11)
	if err != nil || adm.Status != domain.StatusHidden {
		t.Fatalf("админское чтение должно видеть скрытый товар: %+v, %v", adm, err)
	}
	if tr.Source() != cache.SourceNone {
		t.Fatalf("админское чтение не помечает источник, получено %q", tr.Source())
	}
	_ = st
}

func TestAdminReadDoesNotTouchCache(t *testing.T) {
	b := cachetest.NewBackend()
	svc, st, _ := newCached(t, b, cache.Options{})
	for i := 0; i < 3; i++ {
		if _, err := svc.GetProductAdmin(context.Background(), 4); err != nil {
			t.Fatal(err)
		}
	}
	if b.Gets.Load()+b.Sets.Load()+b.Invals.Load() != 0 {
		t.Fatalf("админское чтение обратилось к кэшу: GET=%d SET=%d INV=%d", b.Gets.Load(), b.Sets.Load(), b.Invals.Load())
	}
	if st.admin.Load() != 3 {
		t.Fatalf("админских чтений хранилища %d, ожидалось 3", st.admin.Load())
	}
	// Админское чтение не берёт и уже закэшированную карточку.
	mustGet(t, svc, 4, cache.SourceMiss)
	if _, err := svc.GetProductAdmin(context.Background(), 4); err != nil || st.admin.Load() != 4 {
		t.Fatalf("админское чтение после заполнения кэша: err=%v чтений=%d", err, st.admin.Load())
	}
}

func TestCacheDisabledMarksBypass(t *testing.T) {
	svc := service.New(seedgen.NewStore(10))
	mustGet(t, svc, 1, cache.SourceBypass)
	if _, err := svc.UpdateProduct(context.Background(), 1, 1, price(5)); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidationErrorDoesNotFailWrite(t *testing.T) {
	b := cachetest.NewBackend()
	svc, _, c := newCached(t, b, cache.Options{})
	mustGet(t, svc, 2, cache.SourceMiss)
	b.FailInvalidate.Store(true)
	if _, err := svc.UpdateProduct(context.Background(), 2, 1, price(5)); err != nil {
		t.Fatalf("ошибка инвалидации не должна делать запись неуспешной: %v", err)
	}
	if _, err := svc.HideProduct(context.Background(), 3, 1); err != nil {
		t.Fatalf("ошибка инвалидации не должна делать скрытие неуспешным: %v", err)
	}
	if s := c.Stats(); s.InvalidationErrors != 2 || s.Invalidations != 0 {
		t.Fatalf("счётчики: %+v", s)
	}
}

// Гонка: чтение miss → (запись + инвалидация) → SET старого значения. Условный SET не пишет старую версию
// поверх tombstone — ни в этом процессе, ни в другом (состояние только в Redis).
func TestFillSkippedAfterInvalidation(t *testing.T) {
	b := cachetest.NewBackend()
	reader := cache.New(b, cache.Options{Logger: quiet})
	writer := cache.New(b, cache.Options{Logger: quiet}) // другой pod: общего состояния в процессе нет
	store := seedgen.NewStore(5)
	ctx := context.Background()
	if _, src := reader.Lookup(ctx, 3); src != cache.SourceMiss {
		t.Fatalf("ожидался miss, получено %q", src)
	}
	old, _ := store.GetProduct(ctx, 3, false) // читатель прочитал версию 1
	if err := writer.Invalidate(ctx, 3, 2); err != nil {
		t.Fatal(err) // писатель закоммитил версию 2 → tombstone t2
	}
	reader.Fill(ctx, 3, old) // читатель пытается положить версию 1
	if kind, ver := b.State(cache.Key(3)); kind != cache.KindTombstone || ver != 2 {
		t.Fatalf("старая версия попала в кэш после инвалидации: %c%d", kind, ver)
	}
	if s := reader.Stats(); s.SetSkipped != 1 || s.Sets != 0 {
		t.Fatalf("счётчики: %+v", s)
	}
	// Tombstone — miss; карточка новой версии (2) записывается поверх tombstone 2.
	if _, src := reader.Lookup(ctx, 3); src != cache.SourceMiss {
		t.Fatalf("tombstone должен давать miss, получено %q", src)
	}
	fresh := *old
	fresh.Version = 2
	reader.Fill(ctx, 3, &fresh)
	if p, src := reader.Lookup(ctx, 3); src != cache.SourceHit || p.Version != 2 {
		t.Fatalf("после заполнения версии 2: src=%q p=%+v", src, p)
	}
	if s := reader.Stats(); s.TombstoneMisses != 1 || s.Sets != 1 {
		t.Fatalf("счётчики: %+v", s)
	}
	// SET старого значения, успевший раньше инвалидации, заменяется tombstone.
	if _, src := reader.Lookup(ctx, 4); src != cache.SourceMiss {
		t.Fatal("ожидался miss")
	}
	p4, _ := store.GetProduct(ctx, 4, false)
	reader.Fill(ctx, 4, p4)
	if ok, _ := b.Has(cache.Key(4)); !ok {
		t.Fatal("ожидался SET")
	}
	_ = writer.Invalidate(ctx, 4, 2)
	if kind, ver := b.State(cache.Key(4)); kind != cache.KindTombstone || ver != 2 {
		t.Fatalf("инвалидация не заменила старую карточку: %c%d", kind, ver)
	}
}

// Без условного SET (обычный SET + DEL) та же последовательность оставляет в кэше старую версию —
// контроль, что тест выше действительно воспроизводит гонку.
func TestPlainSetWouldBeStale(t *testing.T) {
	data := map[string]int64{}
	key := cache.Key(3)
	readVersion := int64(1) // читатель прочитал версию 1
	delete(data, key)       // писатель закоммитил 2 и сделал DEL
	data[key] = readVersion // обычный SET читателя
	if data[key] != 1 {
		t.Fatal("контроль не воспроизвёл гонку")
	}
	if cache.FillAllowed(cache.EncodeTombstone(2), readVersion) {
		t.Fatal("условный SET должен отказать версии 1 при tombstone 2")
	}
}

func TestCorruptValueIsMiss(t *testing.T) {
	b := cachetest.NewBackend()
	svc, _, c := newCached(t, b, cache.Options{})
	b.Put(cache.Key(6), []byte("c1:{not json"))
	mustGet(t, svc, 6, cache.SourceMiss)
	mustGet(t, svc, 6, cache.SourceHit)
	b.Put(cache.Key(8), []byte(`c1:{"id":9,"status":"active","version":1}`)) // чужой id
	if p := mustGet(t, svc, 8, cache.SourceMiss); p.ID != 8 {
		t.Fatalf("вернулась чужая карточка %d", p.ID)
	}
	if c.Stats().DecodeErrors != 2 {
		t.Fatalf("decode_errors = %d", c.Stats().DecodeErrors)
	}
}

// Bypass-окно на fake-backend: после ошибки Redis не опрашивается до конца окна, затем одна проба.
func TestBypassWindowAndProbe(t *testing.T) {
	b := cachetest.NewBackend()
	svc, st, c := newCached(t, b, cache.Options{Bypass: 150 * time.Millisecond})
	b.Fail.Store(true)
	mustGet(t, svc, 1, cache.SourceBypass)
	if b.Gets.Load() != 1 {
		t.Fatalf("GET=%d", b.Gets.Load())
	}
	for i := 0; i < 5; i++ {
		mustGet(t, svc, 1, cache.SourceBypass)
	}
	if b.Gets.Load() != 1 || b.Sets.Load() != 0 {
		t.Fatalf("в bypass-окне Redis не опрашивается: GET=%d SET=%d", b.Gets.Load(), b.Sets.Load())
	}
	if st.public.Load() != 6 {
		t.Fatalf("все чтения из хранилища: %d", st.public.Load())
	}
	// Инвалидация выполняется и в окне (запись успешна несмотря на ошибку).
	if _, err := svc.UpdateProduct(context.Background(), 2, 1, price(9)); err != nil {
		t.Fatal(err)
	}
	if b.Invals.Load() != 1 {
		t.Fatalf("инвалидация в bypass-окне: %d", b.Invals.Load())
	}
	time.Sleep(170 * time.Millisecond)
	// Окно истекло, Redis всё ещё сбоит: одна проба, новое окно.
	mustGet(t, svc, 1, cache.SourceBypass)
	mustGet(t, svc, 1, cache.SourceBypass)
	if b.Gets.Load() != 2 {
		t.Fatalf("после окна одна проба: GET=%d", b.Gets.Load())
	}
	b.Fail.Store(false)
	time.Sleep(170 * time.Millisecond)
	mustGet(t, svc, 1, cache.SourceMiss) // проба успешна — окно снято
	mustGet(t, svc, 1, cache.SourceHit)
	s := c.Stats()
	if s.BypassEntered != 1 || s.Bypass != 8 || s.Hits != 1 {
		t.Fatalf("счётчики: %+v", s)
	}
}

// Отмена запроса клиентом не считается сбоем Redis.
func TestCanceledRequestDoesNotEnableBypass(t *testing.T) {
	addr := cachetest.HangingServer(t)
	rb := cache.NewRedis(cache.RedisConfig{Addr: addr, Timeout: 200 * time.Millisecond})
	svc, _, c := newCached(t, rb, cache.Options{Timeout: 200 * time.Millisecond, Bypass: time.Minute})
	t.Cleanup(func() { c.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, _ = svc.GetProduct(ctx, 1)
	if s := c.Stats(); s.BypassEntered != 0 || s.Errors != 0 {
		t.Fatalf("отмена запроса включила bypass: %+v", s)
	}
}

// Fallback на реальном клиенте go-redis: закрытый порт и «зависший» сервер.
func TestFallbackRedisUnavailable(t *testing.T) {
	const timeout = 50 * time.Millisecond
	const slack = 250 * time.Millisecond // запас на планировщик и медленный CI
	cases := []struct {
		name    string
		addr    string
		hanging bool
	}{
		{"closed-port", cachetest.ClosedAddr(t), false},
		{"hanging-server", cachetest.HangingServer(t), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rb := cache.NewRedis(cache.RedisConfig{Addr: tc.addr, Timeout: timeout})
			svc, st, c := newCached(t, rb, cache.Options{Timeout: timeout, Bypass: 400 * time.Millisecond})
			t.Cleanup(func() { c.Close() })

			start := time.Now()
			p, src, err := get(t, svc, 12)
			first := time.Since(start)
			if err != nil || p.ID != 12 || src != cache.SourceBypass {
				t.Fatalf("первый запрос: p=%v src=%q err=%v", p, src, err)
			}
			if first > timeout+slack {
				t.Fatalf("первый запрос занял %s, потолок %s", first, timeout+slack)
			}
			if tc.hanging && first < timeout*8/10 {
				t.Fatalf("зависший сервер: ожидалось ожидание ~%s, прошло %s", timeout, first)
			}
			// В bypass-окне повторные запросы не ждут таймаут.
			start = time.Now()
			for i := 0; i < 20; i++ {
				if _, src, err := get(t, svc, 12); err != nil || src != cache.SourceBypass {
					t.Fatalf("запрос в окне: src=%q err=%v", src, err)
				}
			}
			if d := time.Since(start); d > timeout {
				t.Fatalf("20 запросов в bypass-окне заняли %s (> таймаута %s): окно не работает", d, timeout)
			}
			// Запись успешна, инвалидация ограничена таймаутом.
			start = time.Now()
			if _, err := svc.UpdateProduct(context.Background(), 12, 1, price(31)); err != nil {
				t.Fatalf("запись при недоступном Redis: %v", err)
			}
			if d := time.Since(start); d > timeout+slack {
				t.Fatalf("запись заняла %s", d)
			}
			if got := mustGet(t, svc, 12, cache.SourceBypass); got.PriceMinor != 31 {
				t.Fatalf("чтение из хранилища видит цену %d", got.PriceMinor)
			}
			s := c.Stats()
			if s.BypassEntered != 1 || s.InvalidationErrors != 1 || s.Hits != 0 || st.public.Load() != 22 {
				t.Fatalf("счётчики: %+v, чтений хранилища %d", s, st.public.Load())
			}
		})
	}
}

// Реальный Redis ($CATALOG_TEST_REDIS_ADDR): hit/miss, TTL в Redis, обновление, скрытие, восстановление после окна.
func TestRealRedis(t *testing.T) {
	addr := cachetest.RedisAddr(t)
	ctx := context.Background()
	raw := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { raw.Close() })
	ids := []int64{21, 22, 23}
	for _, id := range ids {
		if err := raw.Del(ctx, cache.Key(id)).Err(); err != nil {
			t.Fatalf("Redis %s: %v", addr, err)
		}
	}
	t.Cleanup(func() {
		for _, id := range ids {
			raw.Del(ctx, cache.Key(id))
		}
	})
	rb := cache.NewRedis(cache.RedisConfig{Addr: addr, Timeout: 200 * time.Millisecond})
	svc, st, c := newCached(t, rb, cache.Options{TTL: 30 * time.Second, Timeout: 200 * time.Millisecond})
	t.Cleanup(func() { c.Close() })

	p := mustGet(t, svc, 21, cache.SourceMiss)
	if ttl := raw.TTL(ctx, cache.Key(21)).Val(); ttl <= 25*time.Second || ttl > 30*time.Second {
		t.Fatalf("TTL ключа %s", ttl)
	}
	mustGet(t, svc, 21, cache.SourceHit)
	if st.public.Load() != 1 {
		t.Fatalf("hit обратился к хранилищу: %d", st.public.Load())
	}
	up, err := svc.UpdateProduct(ctx, 21, p.Version, price(5151))
	if err != nil {
		t.Fatal(err)
	}
	if v := raw.Get(ctx, cache.Key(21)).Val(); v != fmt.Sprintf("t%d", up.Version) {
		t.Fatalf("после Update в ключе %q, ожидался tombstone t%d", v, up.Version)
	}
	if got := mustGet(t, svc, 21, cache.SourceMiss); got.Version != up.Version || got.PriceMinor != 5151 {
		t.Fatalf("после Update: %+v", got)
	}
	mustGet(t, svc, 21, cache.SourceHit)

	mustGet(t, svc, 22, cache.SourceMiss)
	if _, err := svc.HideProduct(ctx, 22, 1); err != nil {
		t.Fatal(err)
	}
	if _, src, err := get(t, svc, 22); !errors.Is(err, domain.ErrNotFound) || src != cache.SourceMiss {
		t.Fatalf("после Hide: src=%q err=%v", src, err)
	}
	if adm, err := svc.GetProductAdmin(ctx, 22); err != nil || adm.Status != domain.StatusHidden {
		t.Fatalf("админское чтение после Hide: %+v %v", adm, err)
	}
	if v := raw.Get(ctx, cache.Key(22)).Val(); v != "t2" {
		t.Fatalf("скрытый товар: в ключе %q, ожидался tombstone t2", v)
	}

	// Короткий TTL истекает в Redis.
	short := cache.New(cache.NewRedis(cache.RedisConfig{Addr: addr, Timeout: 500 * time.Millisecond}),
		cache.Options{TTL: 300 * time.Millisecond, Timeout: 500 * time.Millisecond, Logger: log.New(testWriter{t}, "", 0)})
	t.Cleanup(func() { short.Close() })
	svc2 := service.New(seedgen.NewStore(30))
	svc2.SetCache(short)
	mustGet(t, svc2, 23, cache.SourceMiss)
	mustGet(t, svc2, 23, cache.SourceHit)
	time.Sleep(450 * time.Millisecond)
	mustGet(t, svc2, 23, cache.SourceMiss)
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(b []byte) (int, error) { w.t.Log(string(b)); return len(b), nil }
