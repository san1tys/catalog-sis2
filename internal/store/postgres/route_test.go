package postgres_test

import (
	"os"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"github.com/adilbek/catalog-sis2/internal/store/postgres/pgtest"
)

func wantStats(t *testing.T, s *postgres.Store, want map[string]int64) {
	t.Helper()
	got := s.RouteStats()
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("RouteStats[%s]=%d, want %d (all: %v)", k, got[k], v, got)
		}
	}
}

// «Реплика» — другая схема той же БД с другими данными: 30 товаров и 9 категорий против 50 и 6.
func TestRoutingToReplica(t *testing.T) {
	for _, pool := range []bool{false, true} {
		replica := pgtest.NewSchema(t, postgres.SeedParams{Products: 30, Categories: 9, Brands: 7, HiddenPercent: 0})
		s := pgtest.NewWith(t, postgres.SeedParams{Products: 50, Categories: 6, Brands: 7, HiddenPercent: 0}, func(c *postgres.Config) {
			c.ReplicaDSN = os.Getenv(pgtest.EnvDSN)
			c.ReplicaSearchPath = replica
			c.Pool = pool
		})
		// публичные чтения видят «реплику»
		cats, err := s.ListCategories(bg)
		if err != nil || len(cats) != 9 {
			t.Fatalf("pool=%v categories=%d err=%v, want 9 from replica", pool, len(cats), err)
		}
		if _, err := s.GetProduct(bg, 40, false); domain.CodeOf(err) != domain.CodeNotFound {
			t.Fatalf("public get 40 must hit replica (not found), got %v", err)
		}
		if p, err := s.GetProduct(bg, 10, false); err != nil || p.ID != 10 {
			t.Fatalf("public get 10: %v %v", p, err)
		}
		items, _, err := s.Search(bg, domain.SearchQuery{Limit: 100}, nil)
		if err != nil || len(items) != 30 {
			t.Fatalf("search=%d err=%v, want 30 from replica", len(items), err)
		}
		// админское чтение и записи — на primary
		if p, err := s.GetProduct(bg, 40, true); err != nil || p.ID != 40 {
			t.Fatalf("admin get 40 must hit primary: %v %v", p, err)
		}
		if n := s.Len(); n != 50 {
			t.Fatalf("Len=%d, want 50 (primary)", n)
		}
		p, _, err := s.CreateIdempotent(bg, domain.IdemKey{Actor: "a", Key: "k", Hash: "h", TTL: time.Hour}, input("routed"))
		if err != nil || p.ID != 51 {
			t.Fatalf("create on primary: %v %v", p, err)
		}
		title := "upd"
		if _, err := s.UpdateProduct(bg, 51, 1, domain.ProductPatch{Title: &title}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.HideProduct(bg, 51, 2); err != nil {
			t.Fatal(err)
		}
		// запись не видна на «реплике»
		items, _, _ = s.Search(bg, domain.SearchQuery{Limit: 100}, nil)
		if len(items) != 30 {
			t.Fatalf("replica must not see primary writes, got %d", len(items))
		}
		wantStats(t, s, map[string]int64{
			"replica_reads": 5, "replica_get": 2, "replica_search": 2, "replica_categories": 1,
			"primary_reads": 1, "primary_admin_get": 1, "primary_writes": 3,
		})
		in, err := s.PingReplica(bg)
		if err != nil || in {
			t.Fatalf("PingReplica: in=%v err=%v (тестовая «реплика» не в recovery)", in, err)
		}
	}
}

func TestNoReplicaAllOnPrimary(t *testing.T) {
	t.Setenv(postgres.EnvReplicaDSN, "")
	s := seed(t, 20, 0)
	if _, err := s.ListCategories(bg); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetProduct(bg, 1, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Search(bg, domain.SearchQuery{Limit: 5}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetProduct(bg, 1, true); err != nil {
		t.Fatal(err)
	}
	wantStats(t, s, map[string]int64{"primary_reads": 4, "replica_reads": 0, "primary_writes": 0})
	if _, err := s.PingReplica(bg); err == nil {
		t.Fatal("PingReplica without replica must fail")
	}
}
