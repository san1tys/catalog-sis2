package events_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/events"
	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"github.com/adilbek/catalog-sis2/internal/store/postgres/pgtest"
	"github.com/jackc/pgx/v5/pgxpool"
)

// fakePub — Publisher в памяти: может сбоить, запоминает опубликованное.
type fakePub struct {
	mu   sync.Mutex
	got  []events.Message
	fail bool
	slow time.Duration
}

func (p *fakePub) Publish(ctx context.Context, msgs []events.Message) error {
	if p.slow > 0 {
		time.Sleep(p.slow)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail {
		return errors.New("kafka: broker not available")
	}
	p.got = append(p.got, msgs...)
	return nil
}

func (p *fakePub) all() []events.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]events.Message(nil), p.got...)
}

// setup — схема с каталогом и product_outbox, Store и пул relay в этой схеме.
func setup(t *testing.T) (*postgres.Store, *pgxpool.Pool) {
	t.Helper()
	if !pgtest.Enabled() {
		t.Skip(pgtest.EnvDSN + " не задан: PostgreSQL-тест пропущен")
	}
	schema := pgtest.NewSchema(t, postgres.SeedParams{Products: 20, Categories: 4, Brands: 3, HiddenPercent: 0})
	dsn := os.Getenv(pgtest.EnvDSN)
	st, err := postgres.New(postgres.Config{DSN: dsn, SearchPath: schema})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(bg, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return st, pool
}

func input(title string) domain.ProductInput {
	return domain.ProductInput{CategoryID: 2, BrandID: 1, Title: title, PriceMinor: 500, Currency: "KZT", InStock: true}
}

type row struct {
	pid, ver int64
	typ      string
	pub      bool
	attempts int
}

func outbox(t *testing.T, pool *pgxpool.Pool) []row {
	t.Helper()
	rs, err := pool.Query(bg, `SELECT product_id, version, event_type, published_at IS NOT NULL, attempts FROM product_outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var out []row
	for rs.Next() {
		var r row
		if err := rs.Scan(&r.pid, &r.ver, &r.typ, &r.pub, &r.attempts); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

// Каждое успешное изменение пишет ровно одно событие в той же транзакции; неуспешные и идемпотентные
// повторы — ни одного.
func TestStoreWritesOutboxInSameTransaction(t *testing.T) {
	st, pool := setup(t)
	k := domain.IdemKey{Actor: "a", Key: "k1", Hash: "h", TTL: time.Hour}
	p, _, err := st.CreateIdempotent(bg, k, input("new"))
	if err != nil {
		t.Fatal(err)
	}
	if _, replay, err := st.CreateIdempotent(bg, k, input("new")); err != nil || !replay {
		t.Fatalf("повтор Create: %v %v", replay, err)
	}
	price := int64(777)
	if _, err := st.UpdateProduct(bg, p.ID, 1, domain.ProductPatch{PriceMinor: &price}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateProduct(bg, p.ID, 1, domain.ProductPatch{PriceMinor: &price}); !errors.Is(err, domain.ErrVersionConflict) {
		t.Fatalf("ожидался конфликт версии: %v", err)
	}
	bad := int64(999) // несуществующий бренд: UPDATE падает на FK — откат вместе с событием
	if _, err := st.UpdateProduct(bg, p.ID, 2, domain.ProductPatch{BrandID: &bad}); domain.CodeOf(err) != domain.CodeInvalid {
		t.Fatalf("ожидалась ошибка FK: %v", err)
	}
	if _, _, err := st.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "bad", Hash: "h", TTL: time.Hour},
		domain.ProductInput{CategoryID: 99, BrandID: 1, Title: "x", Currency: "KZT"}); domain.CodeOf(err) != domain.CodeInvalid {
		t.Fatalf("ожидалась ошибка FK при Create: %v", err)
	}
	if v, err := st.HideProduct(bg, p.ID, 2); err != nil || v != 3 {
		t.Fatalf("hide: %d %v", v, err)
	}
	if _, err := st.HideProduct(bg, p.ID, 3); err != nil { // повтор скрытия идемпотентен, события нет
		t.Fatal(err)
	}
	got := outbox(t, pool)
	want := []row{{p.ID, 1, events.TypeCreated, false, 0}, {p.ID, 2, events.TypeUpdated, false, 0}, {p.ID, 3, events.TypeHidden, false, 0}}
	if len(got) != len(want) {
		t.Fatalf("outbox: %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("outbox[%d] = %+v, ожидалось %+v", i, got[i], want[i])
		}
	}
}

// Kafka недоступна: события остаются в outbox (attempts растёт), после восстановления публикуются все,
// по порядку id, и помечаются опубликованными.
func TestRelayKeepsEventsWhileKafkaDown(t *testing.T) {
	st, pool := setup(t)
	for i := 0; i < 5; i++ {
		price := int64(100 + i)
		if _, err := st.UpdateProduct(bg, int64(i+1), 1, domain.ProductPatch{PriceMinor: &price}); err != nil {
			t.Fatal(err)
		}
	}
	pub := &fakePub{fail: true}
	r := events.NewRelay(pool, pub, events.RelayOptions{Batch: 2})
	for i := 0; i < 3; i++ {
		var pe *events.ErrPublish
		if n, err := r.Once(bg); n != 0 || !errors.As(err, &pe) {
			t.Fatalf("при недоступной Kafka: n=%d err=%v", n, err)
		}
	}
	if n, _, err := events.Pending(bg, pool); err != nil || n != 5 {
		t.Fatalf("pending=%d err=%v", n, err)
	}
	if rows := outbox(t, pool); rows[0].attempts != 3 || rows[2].attempts != 0 {
		t.Fatalf("attempts: %+v", rows)
	}
	pub.fail = false
	total := 0
	for {
		n, err := r.Once(bg)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		total += n
	}
	got := pub.all()
	if total != 5 || len(got) != 5 {
		t.Fatalf("опубликовано %d (%d)", total, len(got))
	}
	for i, m := range got {
		if m.ProductID != int64(i+1) || m.Version != 2 || m.Type != events.TypeUpdated || (i > 0 && m.EventID <= got[i-1].EventID) {
			t.Fatalf("сообщение %d: %+v", i, m)
		}
	}
	if n, _, _ := events.Pending(bg, pool); n != 0 {
		t.Fatalf("после восстановления pending=%d", n)
	}
	if s := r.Stats(); s.Published != 5 || s.PublishErrors != 0 { // ошибки Once считает Run, не Once
		t.Fatalf("stats %+v", s)
	}
}

// Два relay параллельно (SKIP LOCKED): каждое событие опубликовано ровно один раз (без сбоев).
func TestTwoRelaysPublishEachEventOnce(t *testing.T) {
	st, pool := setup(t)
	const n = 300
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < n; i += 4 {
				k := domain.IdemKey{Actor: "a", Key: "c" + string(rune('A'+w)) + time.Now().Format("150405.000000000"), Hash: "h", TTL: time.Hour}
				if _, _, err := st.CreateIdempotent(bg, k, input("x")); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	pub := &fakePub{slow: 2 * time.Millisecond}
	ctx, cancel := context.WithCancel(bg)
	var rw sync.WaitGroup
	for i := 0; i < 2; i++ {
		r := events.NewRelay(pool, pub, events.RelayOptions{Batch: 16, Poll: 5 * time.Millisecond})
		rw.Add(1)
		go func() { defer rw.Done(); _ = r.Run(ctx) }()
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		if p, _, _ := events.Pending(bg, pool); p == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	rw.Wait()
	seen := map[int64]int{}
	for _, m := range pub.all() {
		seen[m.EventID]++
	}
	if len(seen) != n {
		t.Fatalf("опубликовано %d разных событий из %d", len(seen), n)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("событие %d опубликовано %d раз", id, c)
		}
	}
}

// Очистка удаляет только опубликованные строки старше retention.
func TestRelayCleanupKeepsPending(t *testing.T) {
	st, pool := setup(t)
	for i := 0; i < 3; i++ {
		price := int64(5 + i)
		if _, err := st.UpdateProduct(bg, int64(i+1), 1, domain.ProductPatch{PriceMinor: &price}); err != nil {
			t.Fatal(err)
		}
	}
	r := events.NewRelay(pool, &fakePub{}, events.RelayOptions{Batch: 2, Retention: time.Millisecond})
	if _, err := r.Once(bg); err != nil { // публикует 2 из 3
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if n, err := r.Cleanup(bg); err != nil || n != 2 {
		t.Fatalf("cleanup: %d %v", n, err)
	}
	rows := outbox(t, pool)
	if len(rows) != 1 || rows[0].pub || rows[0].pid != 3 {
		t.Fatalf("после очистки: %+v", rows)
	}
}
