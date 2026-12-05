package e2e_test

import (
	"bytes"
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/app"
	"github.com/adilbek/catalog-sis2/internal/client"
	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/service"
)

// startKeyed — экземпляр API с заданными ключами курсоров (SIS #4: несколько pod).
func startKeyed(t *testing.T, store service.Store, keys ...[]byte) *app.App {
	t.Helper()
	svc, err := service.NewWithCursorKeys(store, keys...)
	if err != nil {
		t.Fatal(err)
	}
	a, err := app.Start(svc, "127.0.0.1:0", "127.0.0.1:0", 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ctx, cancel := context.WithTimeout(bg, time.Second); defer cancel(); a.Shutdown(ctx) })
	return a
}

func searchAll(t *testing.T, clients []client.Catalog, q domain.SearchQuery) []int64 {
	t.Helper()
	var ids []int64
	for i := 0; ; i++ {
		page, err := clients[i%len(clients)].Search(bg, q)
		if err != nil {
			t.Fatalf("page %d via instance %d: %v", i, i%len(clients), err)
		}
		for _, it := range page.Items {
			ids = append(ids, it.ID)
		}
		if page.NextCursor == "" {
			return ids
		}
		q.Cursor = page.NextCursor
	}
}

// Курсор, выданный экземпляром A, продолжает выдачу на экземпляре B с тем же
// ключом: результат совпадает с выдачей одного экземпляра, без пропусков и дублей.
// Хранилище общее: memory или, при CATALOG_TEST_PG_DSN, общая схема PostgreSQL.
func TestCursorPortableAcrossInstances(t *testing.T) {
	store := newStore(t, 60)
	key := bytes.Repeat([]byte{0x5a}, 32)
	other := bytes.Repeat([]byte{0xa5}, 32)
	a := startKeyed(t, store, key)
	b := startKeyed(t, store, key)
	for _, protocol := range []string{"rest", "grpc"} {
		t.Run(protocol, func(t *testing.T) {
			ca, cb := connect(t, a, protocol), connect(t, b, protocol)
			for _, sort := range []string{domain.SortPriceAsc, domain.SortPriceDesc, domain.SortNewest} {
				q := domain.SearchQuery{Sort: sort, Limit: 7}
				single := searchAll(t, []client.Catalog{ca}, q)
				mixed := searchAll(t, []client.Catalog{ca, cb}, q)
				if len(single) != 60 {
					t.Fatalf("%s: один экземпляр вернул %d товаров", sort, len(single))
				}
				if !reflect.DeepEqual(single, mixed) {
					t.Fatalf("%s: выдача через A/B отличается от одного экземпляра", sort)
				}
			}
		})
	}

	t.Run("different key rejected", func(t *testing.T) {
		c := startKeyed(t, store, other)
		ca, cc := connect(t, a, "rest"), connect(t, c, "rest")
		q := domain.SearchQuery{Sort: domain.SortPriceAsc, Limit: 7}
		page, err := ca.Search(bg, q)
		if err != nil || page.NextCursor == "" {
			t.Fatalf("first page: %v", err)
		}
		q.Cursor = page.NextCursor
		_, err = cc.Search(bg, q)
		wantCode(t, err, domain.CodeInvalid)
	})

	t.Run("rotation: previous key still verifies", func(t *testing.T) {
		rotated := startKeyed(t, store, other, key) // новый ключ подписывает, старый проверяется
		ca, cr := connect(t, a, "rest"), connect(t, rotated, "rest")
		q := domain.SearchQuery{Sort: domain.SortPriceAsc, Limit: 7}
		single := searchAll(t, []client.Catalog{ca}, q)
		page, err := ca.Search(bg, q) // курсор подписан старым ключом
		if err != nil || page.NextCursor == "" {
			t.Fatalf("first page: %v", err)
		}
		got := []int64{}
		for _, it := range page.Items {
			got = append(got, it.ID)
		}
		q.Cursor = page.NextCursor
		got = append(got, searchAll(t, []client.Catalog{cr}, q)...)
		if !reflect.DeepEqual(single, got) {
			t.Fatal("курсор старого ключа не продолжил выдачу после ротации")
		}
	})

	t.Run("random key instance rejects", func(t *testing.T) {
		r := start(t, store, 2*time.Second) // service.New: случайный ключ, прежний режим
		ca, cr := connect(t, a, "rest"), connect(t, r, "rest")
		page, err := ca.Search(bg, domain.SearchQuery{Sort: domain.SortNewest, Limit: 7})
		if err != nil || page.NextCursor == "" {
			t.Fatalf("first page: %v", err)
		}
		_, err = cr.Search(bg, domain.SearchQuery{Sort: domain.SortNewest, Limit: 7, Cursor: page.NextCursor})
		wantCode(t, err, domain.CodeInvalid)
	})
}

func TestNewWithCursorKeysValidates(t *testing.T) {
	if _, err := service.NewWithCursorKeys(nil); err == nil {
		t.Fatal("без ключей должна быть ошибка")
	}
	if _, err := service.NewWithCursorKeys(nil, make([]byte, 31)); err == nil {
		t.Fatal("короткий ключ должен отклоняться")
	}
}
