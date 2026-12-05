package cache_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/adilbek/catalog-sis2/internal/cache/cachetest"
	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/redis/go-redis/v9"
)

var quiet = log.New(io.Discard, "", 0)

func card(id, ver int64) *domain.Product {
	return &domain.Product{ID: id, Title: fmt.Sprintf("p%d v%d", id, ver), CategoryID: 2, BrandID: 1, PriceMinor: 100 * ver,
		Currency: "KZT", InStock: true, Status: domain.StatusActive, Version: ver, UpdatedAt: time.Unix(1700000000+ver, 0).UTC()}
}

func mustCard(t *testing.T, id, ver int64) []byte {
	t.Helper()
	b, err := cache.EncodeCard(card(id, ver))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestParseValue(t *testing.T) {
	c := mustCard(t, 7, 12)
	kind, ver, payload, ok := cache.ParseValue(c)
	if !ok || kind != cache.KindCard || ver != 12 || len(payload) == 0 || payload[0] != '{' {
		t.Fatalf("карточка: kind=%c ver=%d ok=%v payload=%q", kind, ver, ok, payload)
	}
	kind, ver, _, ok = cache.ParseValue(cache.EncodeTombstone(5))
	if !ok || kind != cache.KindTombstone || ver != 5 {
		t.Fatalf("tombstone: kind=%c ver=%d ok=%v", kind, ver, ok)
	}
	for _, bad := range []string{"", "c", "t", "x5", "c5", "cx:{}", "t0", "t-1", `{"id":1}`, "t5x"} {
		if _, _, _, ok := cache.ParseValue([]byte(bad)); ok {
			t.Errorf("%q не должен разбираться", bad)
		}
	}
}

// Правила условной записи: таблица для карточки и tombstone.
func TestFillAndInvalidateRules(t *testing.T) {
	card5, tomb5 := mustCard(t, 1, 5), cache.EncodeTombstone(5)
	cases := []struct {
		name     string
		cur      []byte
		ver      int64
		fill     bool
		invalide bool
	}{
		{"пусто", nil, 5, true, true},
		{"карточка старее", card5, 6, true, true},
		{"карточка той же версии", card5, 5, true, false},
		{"карточка новее", card5, 4, false, false},
		{"tombstone старее", tomb5, 6, true, true},
		{"tombstone той же версии", tomb5, 5, true, false},
		{"tombstone новее", tomb5, 4, false, false},
		{"мусор", []byte("garbage"), 1, true, true},
	}
	for _, tc := range cases {
		if got := cache.FillAllowed(tc.cur, tc.ver); got != tc.fill {
			t.Errorf("%s: FillAllowed(v%d)=%v, ожидалось %v", tc.name, tc.ver, got, tc.fill)
		}
		if got := cache.InvalidateNeeded(tc.cur, tc.ver); got != tc.invalide {
			t.Errorf("%s: InvalidateNeeded(v%d)=%v, ожидалось %v", tc.name, tc.ver, got, tc.invalide)
		}
	}
}

// Повторная и переупорядоченная доставка инвалидаций: итог зависит только от максимальной версии.
func TestInvalidateIdempotentAndOrderIndependent(t *testing.T) {
	ctx := context.Background()
	versions := []int64{2, 3, 4, 5, 6}
	want := cache.EncodeTombstone(6)
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 200; trial++ {
		b := cachetest.NewBackend()
		c := cache.New(b, cache.Options{Logger: quiet})
		// Сначала в кэше карточка версии 1, затем события 2..6 в случайном порядке и с дубликатами.
		c.Fill(ctx, 9, card(9, 1))
		seq := append([]int64(nil), versions...)
		for i := 0; i < 5; i++ {
			seq = append(seq, versions[rng.Intn(len(versions))])
		}
		rng.Shuffle(len(seq), func(i, j int) { seq[i], seq[j] = seq[j], seq[i] })
		for _, v := range seq {
			if err := c.Invalidate(ctx, 9, v); err != nil {
				t.Fatal(err)
			}
		}
		if got := b.Value(cache.Key(9)); string(got) != string(want) {
			t.Fatalf("порядок %v: в ключе %q, ожидался %q", seq, got, want)
		}
		// Старые версии после этого записать нельзя, актуальную (6) — можно.
		for v := int64(1); v <= 5; v++ {
			c.Fill(ctx, 9, card(9, v))
		}
		if kind, ver := b.State(cache.Key(9)); kind != cache.KindTombstone || ver != 6 {
			t.Fatalf("старая версия перезаписала tombstone: %c%d", kind, ver)
		}
		c.Fill(ctx, 9, card(9, 6))
		if kind, ver := b.State(cache.Key(9)); kind != cache.KindCard || ver != 6 {
			t.Fatalf("актуальная версия не записалась: %c%d", kind, ver)
		}
		// Запоздавший дубликат инвалидации не убирает актуальную карточку.
		_ = c.Invalidate(ctx, 9, 6)
		_ = c.Invalidate(ctx, 9, 3)
		if kind, ver := b.State(cache.Key(9)); kind != cache.KindCard || ver != 6 {
			t.Fatalf("запоздавшая инвалидация испортила карточку: %c%d", kind, ver)
		}
	}
}

// Параллельные читатели (как два pod) заполняют кэш разными версиями, пока идут инвалидации:
// после последней инвалидации в ключе никогда нет версии меньше последней.
func TestConcurrentFillNeverRegresses(t *testing.T) {
	ctx := context.Background()
	b := cachetest.NewBackend()
	pods := []*cache.Cache{cache.New(b, cache.Options{Logger: quiet}), cache.New(b, cache.Options{Logger: quiet})}
	var mu sync.Mutex
	latest := int64(1) // «PostgreSQL»: последняя закоммиченная версия
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			c := pods[r%2]
			for {
				select {
				case <-stop:
					return
				default:
				}
				mu.Lock()
				v := latest // прочитали версию из PostgreSQL ...
				mu.Unlock()
				time.Sleep(time.Duration(rand.Intn(200)) * time.Microsecond) // ... и задержались перед SET
				c.Fill(ctx, 3, card(3, v))
			}
		}(r)
	}
	for v := int64(2); v <= 300; v++ {
		mu.Lock()
		latest = v
		mu.Unlock()
		if err := pods[v%2].Invalidate(ctx, 3, v); err != nil {
			t.Fatal(err)
		}
		if _, ver := b.State(cache.Key(3)); ver < v {
			t.Fatalf("после инвалидации версии %d в ключе версия %d", v, ver)
		}
	}
	close(stop)
	wg.Wait()
	if _, ver := b.State(cache.Key(3)); ver != 300 {
		t.Fatalf("итог: версия %d, ожидалась 300", ver)
	}
}

// Lua-скрипты на реальном Redis ведут себя так же, как правила на Go ($CATALOG_TEST_REDIS_ADDR).
func TestRedisScriptsMatchRules(t *testing.T) {
	addr := cachetest.RedisAddr(t)
	ctx := context.Background()
	raw := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { raw.Close() })
	rb := cache.NewRedis(cache.RedisConfig{Addr: addr, Timeout: time.Second})
	t.Cleanup(func() { rb.Close() })
	key := "catalog:test:versioned:" + fmt.Sprint(time.Now().UnixNano())
	t.Cleanup(func() { raw.Del(ctx, key) })
	states := [][]byte{nil, mustCard(t, 1, 5), cache.EncodeTombstone(5), []byte("garbage")}
	for _, st := range states {
		for _, ver := range []int64{4, 5, 6} {
			for _, op := range []string{"fill", "invalidate"} {
				raw.Del(ctx, key)
				if st != nil {
					raw.Set(ctx, key, st, time.Minute)
				}
				var got, want bool
				var err error
				if op == "fill" {
					want = cache.FillAllowed(st, ver)
					got, err = rb.SetIfNewer(ctx, key, ver, mustCard(t, 1, ver), 30*time.Second)
				} else {
					want = cache.InvalidateNeeded(st, ver)
					got, err = rb.Invalidate(ctx, key, ver, 30*time.Second)
				}
				if err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Errorf("%s v%d поверх %q: Redis=%v, правило=%v", op, ver, st, got, want)
				}
				if got {
					if ttl := raw.PTTL(ctx, key).Val(); ttl <= 25*time.Second || ttl > 30*time.Second {
						t.Errorf("%s v%d: TTL %s", op, ver, ttl)
					}
					if op == "invalidate" && raw.Get(ctx, key).Val() != fmt.Sprintf("t%d", ver) {
						t.Errorf("invalidate v%d: значение %q", ver, raw.Get(ctx, key).Val())
					}
				}
			}
		}
	}
}
