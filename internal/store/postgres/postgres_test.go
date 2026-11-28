package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/store/memory"
	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"github.com/adilbek/catalog-sis2/internal/store/postgres/pgtest"
)

var bg = context.Background()

func seed(t *testing.T, n, hidden int) *postgres.Store {
	return pgtest.New(t, postgres.SeedParams{Products: n, Categories: 6, Brands: 7, HiddenPercent: hidden})
}

func input(title string) domain.ProductInput {
	return domain.ProductInput{CategoryID: 2, BrandID: 1, Title: title, Description: "d", PriceMinor: 500, Currency: "KZT", InStock: true, Attributes: map[string]string{"k": "v"}, ImageKeys: []string{"a.jpg"}}
}

func code(t *testing.T, err error, want domain.Code) {
	t.Helper()
	if domain.CodeOf(err) != want {
		t.Fatalf("want %s, got %v", want, err)
	}
}

// Первый Create после seed получает свободный id (N+1), а не 1 и не конфликт PK.
func TestFirstCreateAfterSeedGetsFreeID(t *testing.T) {
	for _, n := range []int{1, 50, 1000} {
		s := seed(t, n, 3)
		p, replayed, err := s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "k", Hash: "h", TTL: time.Hour}, input("first"))
		if err != nil || replayed || p.ID != int64(n+1) {
			t.Fatalf("n=%d: id=%v replayed=%v err=%v", n, p, replayed, err)
		}
	}
}

// Одинаковые параметры дают одинаковые данные; разные схемы не влияют друг на друга.
func TestSeedDeterministic(t *testing.T) {
	a, b := seed(t, 300, 5), seed(t, 300, 5)
	for id := int64(1); id <= 300; id++ {
		x, errA := a.GetProduct(bg, id, true)
		y, errB := b.GetProduct(bg, id, true)
		if errA != nil || errB != nil || !reflect.DeepEqual(x, y) {
			t.Fatalf("id %d differs: %v %v %v %v", id, x, y, errA, errB)
		}
	}
	hidden, cats := 0, map[int64]bool{}
	for id := int64(1); id <= 300; id++ {
		p, _ := a.GetProduct(bg, id, true)
		cats[p.CategoryID] = true
		if p.Status == domain.StatusHidden {
			hidden++
			if p.Version != 2 {
				t.Fatalf("hidden version %d", p.Version)
			}
		}
	}
	if hidden == 0 || hidden > 40 || len(cats) < 3 {
		t.Fatalf("distribution: hidden=%d categories=%d", hidden, len(cats))
	}
}

// walk проходит выдачу страницами по 100 так же, как service (keyset), и возвращает id по порядку.
func walk(t *testing.T, s interface {
	Search(context.Context, domain.SearchQuery, *domain.Position) ([]domain.ProductSummary, bool, error)
}, q domain.SearchQuery) []domain.ProductSummary {
	t.Helper()
	if err := q.Normalize(); err != nil {
		t.Fatal(err)
	}
	q.Limit = 100
	var all []domain.ProductSummary
	var after *domain.Position
	for pages := 0; pages < 100000; pages++ {
		items, more, err := s.Search(bg, q, after)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, items...)
		if !more {
			return all
		}
		last := items[len(items)-1]
		key := last.ID
		if q.Sort == domain.SortPriceAsc || q.Sort == domain.SortPriceDesc {
			key = last.PriceMinor
		}
		after = &domain.Position{Key: key, ID: last.ID}
	}
	t.Fatal("pagination did not finish")
	return nil
}

// PostgreSQL обязан давать ту же выдачу, что и эталон memory, на тех же данных:
// все сортировки, фильтры, текстовый поиск с экранированием, скрытые товары.
func TestSearchMatchesMemoryReference(t *testing.T) {
	const n = 4000 // ids 1009, 2018, 3027 (3 штуки) с заголовком "50%_off"; цен с совпадениями хватает для tie-break
	pg := seed(t, n, 5)
	cats, err := pg.ListCategories(bg)
	if err != nil {
		t.Fatal(err)
	}
	ref := memory.New(cats, 7)
	// Одна сессия на чтение всех строк: тысячи отдельных GetProduct упираются в проброс портов Docker.
	c, err := pg.Conn(bg)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := c.Query(bg, `SELECT id, category_id, brand_id, title, description, price_minor, currency, in_stock, attributes, image_keys, status, version, updated_at FROM products ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var hiddenIDs []int64
	for rows.Next() {
		var p domain.Product
		var attrs []byte
		var status string
		if err := rows.Scan(&p.ID, &p.CategoryID, &p.BrandID, &p.Title, &p.Description, &p.PriceMinor, &p.Currency, &p.InStock, &attrs, &p.ImageKeys, &status, &p.Version, &p.UpdatedAt); err != nil {
			t.Fatal(err)
		}
		in := domain.ProductInput{CategoryID: p.CategoryID, BrandID: p.BrandID, Title: p.Title, Description: p.Description, PriceMinor: p.PriceMinor, Currency: p.Currency, InStock: p.InStock, ImageKeys: p.ImageKeys}
		if _, err := ref.Add(in); err != nil {
			t.Fatal(err)
		}
		if status == "hidden" {
			hiddenIDs = append(hiddenIDs, p.ID)
		}
	}
	rows.Close()
	c.Close(bg)
	if rows.Err() != nil || len(hiddenIDs) == 0 {
		t.Fatalf("загрузка эталона: %v, скрытых %d", rows.Err(), len(hiddenIDs))
	}
	for _, id := range hiddenIDs {
		if _, err := ref.HideProduct(bg, id, 1); err != nil {
			t.Fatal(err)
		}
	}
	lo, hi := int64(300000), int64(500000)
	cases := []domain.SearchQuery{
		{},                          // newest, id DESC
		{Sort: domain.SortPriceAsc}, // tie-break по id
		{Sort: domain.SortPriceDesc},
		{CategoryID: 2, Sort: domain.SortNewest},
		{BrandID: 3, Sort: domain.SortPriceAsc},
		{CategoryID: 4, BrandID: 1, Sort: domain.SortPriceDesc},
		{PriceMin: &lo, PriceMax: &hi, Sort: domain.SortPriceAsc},
		{PriceMin: &lo, PriceMax: &hi, Sort: domain.SortPriceDesc, CategoryID: 2},
		{Q: "phone"},
		{Q: "PHONE", Sort: domain.SortPriceAsc},
		{Q: "Pro Phone 00", Sort: domain.SortRelevance},
		{Q: "0001009"},
		{Q: "50%_off"},
		{Q: "%"},
		{Q: "_"},
		{Q: `\`},
		{Q: "50%"},
		{Q: "%_"},
		{Q: "no such title"},
		{Q: "brand003", CategoryID: 3},
	}
	for i, q := range cases {
		got, want := walk(t, pg, q), walk(t, ref, q)
		if len(got) == 0 && q.Q != "no such title" && q.Q != `\` {
			t.Errorf("case %d %+v: пустая выдача — тест ничего не проверяет", i, q)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("case %d %+v: pg=%d items, memory=%d items", i, q, len(got), len(want))
			for j := 0; j < len(got) && j < len(want); j++ {
				if !reflect.DeepEqual(got[j], want[j]) {
					t.Errorf("  first diff at %d: pg=%+v memory=%+v", j, got[j], want[j])
					break
				}
			}
		}
	}
	// Экранирование: "%" и "_" ищутся как обычные символы, а не шаблон.
	if got := walk(t, pg, domain.SearchQuery{Q: "%"}); len(got) != 3 {
		t.Errorf(`q="%%" должен найти ровно 3 товара с "50%%_off", нашёл %d`, len(got))
	}
	if got := walk(t, pg, domain.SearchQuery{Q: `\`}); len(got) != 0 {
		t.Errorf(`q="\" не должен ничего найти, нашёл %d`, len(got))
	}
	// newest — убывание ID.
	ids := walk(t, pg, domain.SearchQuery{})
	for i := 1; i < len(ids); i++ {
		if ids[i-1].ID <= ids[i].ID {
			t.Fatalf("newest не по убыванию id: %d, %d", ids[i-1].ID, ids[i].ID)
		}
	}
}

func TestVisibilityAndVersioning(t *testing.T) {
	s := seed(t, 50, 0)
	p, _, err := s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "k", Hash: "h", TTL: time.Hour}, input("vis"))
	if err != nil {
		t.Fatal(err)
	}
	title := "renamed"
	u, err := s.UpdateProduct(bg, p.ID, 1, domain.ProductPatch{Title: &title})
	if err != nil || u.Version != 2 || u.Title != title {
		t.Fatalf("update: %+v %v", u, err)
	}
	_, err = s.UpdateProduct(bg, p.ID, 1, domain.ProductPatch{Title: &title})
	code(t, err, domain.CodeVersionConflict)
	_, err = s.HideProduct(bg, p.ID, 1)
	code(t, err, domain.CodeVersionConflict)
	v, err := s.HideProduct(bg, p.ID, 2)
	if err != nil || v != 3 {
		t.Fatalf("hide: %d %v", v, err)
	}
	if v, err = s.HideProduct(bg, p.ID, 99); err != nil || v != 3 { // повтор идемпотентен
		t.Fatalf("repeat hide: %d %v", v, err)
	}
	_, err = s.GetProduct(bg, p.ID, false)
	code(t, err, domain.CodeNotFound)
	if h, err := s.GetProduct(bg, p.ID, true); err != nil || h.Status != domain.StatusHidden || h.Version != 3 {
		t.Fatalf("admin get: %+v %v", h, err)
	}
	_, err = s.UpdateProduct(bg, p.ID, 3, domain.ProductPatch{Title: &title})
	code(t, err, domain.CodeNotFound)
	_, err = s.HideProduct(bg, 9999, 1)
	code(t, err, domain.CodeNotFound)
	for _, it := range walk(t, s, domain.SearchQuery{Q: "renamed"}) {
		t.Fatalf("скрытый товар в выдаче: %+v", it)
	}
}

func TestUpdateAtomicOnBadReference(t *testing.T) {
	s := seed(t, 50, 0)
	bad, title := int64(999), "should not persist"
	_, err := s.UpdateProduct(bg, 1, 1, domain.ProductPatch{BrandID: &bad, Title: &title})
	code(t, err, domain.CodeInvalid)
	p, _ := s.GetProduct(bg, 1, false)
	if p.Version != 1 || p.Title == title || p.BrandID == 999 {
		t.Fatalf("частичная запись: %+v", p)
	}
	_, _, err = s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "bad", Hash: "h", TTL: time.Hour}, domain.ProductInput{CategoryID: 99, BrandID: 1, Title: "x", Currency: "KZT"})
	code(t, err, domain.CodeInvalid)
	if s.Len() != 50 {
		t.Fatalf("неудачный Create оставил товар: %d", s.Len())
	}
	// Ключ не «сгорел»: тот же ключ с корректным телом срабатывает.
	if _, replayed, err := s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "bad", Hash: "h2", TTL: time.Hour}, input("ok")); err != nil || replayed {
		t.Fatalf("ключ после неудачи: %v %v", replayed, err)
	}
}

func TestIdempotencyKeepsOriginalResponseAndTTL(t *testing.T) {
	s := seed(t, 50, 0)
	k := domain.IdemKey{Actor: "a", Key: "orig", Hash: "h", TTL: time.Hour}
	first, _, err := s.CreateIdempotent(bg, k, input("original"))
	if err != nil {
		t.Fatal(err)
	}
	title := "patched"
	if _, err := s.UpdateProduct(bg, first.ID, 1, domain.ProductPatch{Title: &title, Attributes: map[string]string{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HideProduct(bg, first.ID, 2); err != nil {
		t.Fatal(err)
	}
	again, replayed, err := s.CreateIdempotent(bg, k, input("original"))
	if err != nil || !replayed || !reflect.DeepEqual(first, again) || again.Version != 1 || again.Title != "original" || again.Status != domain.StatusActive {
		t.Fatalf("повтор должен вернуть первоначальный ответ: %+v replayed=%v err=%v", again, replayed, err)
	}
	k.Hash = "other"
	_, _, err = s.CreateIdempotent(bg, k, input("different"))
	code(t, err, domain.CodeKeyReuse)

	// TTL: после истечения ключ допускает новую операцию.
	short := domain.IdemKey{Actor: "a", Key: "ttl", Hash: "h", TTL: 30 * time.Millisecond}
	one, _, _ := s.CreateIdempotent(bg, short, input("ttl"))
	time.Sleep(60 * time.Millisecond)
	two, replayed, err := s.CreateIdempotent(bg, short, input("ttl"))
	if err != nil || replayed || two.ID == one.ID {
		t.Fatalf("после TTL ожидалась новая операция: %+v %v %v", two, replayed, err)
	}
	// Другой исполнитель — независимое пространство ключей.
	short.Actor = "b"
	three, replayed, err := s.CreateIdempotent(bg, short, input("ttl"))
	if err != nil || replayed || three.ID == two.ID {
		t.Fatalf("actor b: %+v %v %v", three, replayed, err)
	}
}

func TestConcurrentDuplicatesAndBodyConflict(t *testing.T) {
	s := seed(t, 50, 0)
	var wg sync.WaitGroup
	type res struct {
		id  int64
		err error
	}
	out := make(chan res, 30)
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			hash, title := "same", "same body"
			if i%3 == 0 {
				hash, title = fmt.Sprintf("diff-%d", i), fmt.Sprintf("diff %d", i)
			}
			p, _, err := s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "race", Hash: hash, TTL: time.Hour}, input(title))
			if err != nil {
				out <- res{err: err}
				return
			}
			out <- res{id: p.ID}
		}(i)
	}
	wg.Wait()
	close(out)
	ids := map[int64]bool{}
	for r := range out {
		if r.err != nil {
			if !errors.Is(r.err, domain.ErrKeyReuse) {
				t.Fatalf("неожиданная ошибка: %v", r.err)
			}
			continue
		}
		ids[r.id] = true
	}
	if len(ids) != 1 || s.Len() != 51 {
		t.Fatalf("ожидался ровно один созданный товар: ids=%v len=%d", ids, s.Len())
	}
}

func TestConcurrentPatchSingleWinner(t *testing.T) {
	s := seed(t, 50, 0)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ok, conflict := 0, 0
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			title := fmt.Sprintf("t%d", i)
			_, err := s.UpdateProduct(bg, 1, 1, domain.ProductPatch{Title: &title})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				ok++
			case errors.Is(err, domain.ErrVersionConflict):
				conflict++
			default:
				t.Errorf("ошибка: %v", err)
			}
		}(i)
	}
	wg.Wait()
	p, _ := s.GetProduct(bg, 1, false)
	if ok != 1 || conflict != 19 || p.Version != 2 {
		t.Fatalf("ok=%d conflict=%d version=%d", ok, conflict, p.Version)
	}
}

func TestEscapeLike(t *testing.T) {
	if got := postgres.EscapeLike(`a%b_c\d`); got != `a\%b\_c\\d` {
		t.Fatal(got)
	}
}

// NUL в тексте PostgreSQL не хранит: клиент должен получить INVALID_ARGUMENT, а не внутреннюю ошибку.
func TestNULIsInvalidArgument(t *testing.T) {
	s := seed(t, 24, 0)
	_, _, err := s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "nul", Hash: "h", TTL: time.Hour}, input("bad\x00title"))
	code(t, err, domain.CodeInvalid)
	_, _, err = s.Search(bg, domain.SearchQuery{Q: "a\x00b", Sort: domain.SortNewest, Limit: 5}, nil)
	code(t, err, domain.CodeInvalid)
	in := input("ok")
	in.Attributes = map[string]string{"k": "v\x00"}
	_, _, err = s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "nul2", Hash: "h2", TTL: time.Hour}, in)
	code(t, err, domain.CodeInvalid)
}

// Режим пула (S2): тот же контракт, что без пула; операции идут через небольшой пул (MaxConns меньше числа горутин).
func TestPoolModeMatchesNoPool(t *testing.T) {
	for _, simple := range []bool{false, true} {
		s := pgtest.NewWith(t, postgres.SeedParams{Products: 300, Categories: 6, Brands: 7, HiddenPercent: 5}, func(c *postgres.Config) {
			c.Pool, c.MaxConns, c.SimpleProtocol = true, 3, simple
		})
		var wg sync.WaitGroup
		errs := make(chan error, 40)
		for i := 0; i < 40; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if _, err := s.GetProduct(bg, int64(i%300+1), true); err != nil {
					errs <- err
				}
				if _, _, err := s.Search(bg, domain.SearchQuery{Limit: 5, CategoryID: 2, Sort: domain.SortPriceAsc}, nil); err != nil {
					errs <- err
				}
				if _, _, err := s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: fmt.Sprintf("k%d", i%4), Hash: "h", TTL: time.Hour}, input("p")); err != nil {
					errs <- err
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("simple=%v: %v", simple, err)
		}
		if n := s.Len(); n != 304 { // 300 + по одному на каждый из 4 ключей идемпотентности
			t.Fatalf("simple=%v: Len=%d, ожидалось 304", simple, n)
		}
		// Откат при ошибке не оставляет «грязной» сессии в пуле.
		if _, err := s.UpdateProduct(bg, 1, 1, domain.ProductPatch{CategoryID: ptr(int64(999))}); err == nil {
			t.Fatal("ожидалась ошибка ссылки")
		}
		if _, err := s.GetProduct(bg, 1, true); err != nil {
			t.Fatal(err)
		}
	}
}

func ptr[T any](v T) *T { return &v }
