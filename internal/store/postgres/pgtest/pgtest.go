// Package pgtest создаёт изолированную схему PostgreSQL для тестов.
package pgtest

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

// EnvDSN — DSN тестовой базы. Если не задан, PG-тесты пропускаются.
const EnvDSN = "CATALOG_TEST_PG_DSN"

// Enabled сообщает, включены ли PostgreSQL-тесты.
func Enabled() bool { return os.Getenv(EnvDSN) != "" }

// New создаёт уникальную схему, применяет DDL, делает seed и возвращает Store,
// работающий в этой схеме. Схема удаляется в t.Cleanup.
func New(t testing.TB, p postgres.SeedParams) *postgres.Store {
	t.Helper()
	return NewWith(t, p, nil)
}

// NewSchema создаёт уникальную схему с DDL и seed в базе из CATALOG_TEST_PG_DSN и возвращает её имя.
// Схема удаляется в t.Cleanup. Нужна, например, для «реплики» — второй схемы той же БД.
func NewSchema(t testing.TB, p postgres.SeedParams) string {
	t.Helper()
	dsn := os.Getenv(EnvDSN)
	if dsn == "" {
		t.Skipf("%s не задан: PostgreSQL-тест пропущен", EnvDSN)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	schema := fmt.Sprintf("t_%d_%06d", time.Now().UnixNano()%1e12, rand.Intn(1e6))
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal("bad test DSN")
	}
	cfg.RuntimeParams["search_path"] = schema
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), dsn)
		if err == nil {
			_, _ = c.Exec(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
			c.Close(context.Background())
		}
	})
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if err := postgres.Migrate(ctx, conn); err != nil {
		t.Fatal(err)
	}
	if err := postgres.Seed(ctx, conn, p); err != nil {
		t.Fatal(err)
	}
	return schema
}

// NewWith — как New, но позволяет изменить Config (пул, простой протокол и т.п.) до создания Store.
func NewWith(t testing.TB, p postgres.SeedParams, mod func(*postgres.Config)) *postgres.Store {
	t.Helper()
	dsn := os.Getenv(EnvDSN)
	if dsn == "" {
		t.Skipf("%s не задан: PostgreSQL-тест пропущен", EnvDSN)
	}
	schema := NewSchema(t, p)
	c := postgres.Config{DSN: dsn, SearchPath: schema}
	if mod != nil {
		mod(&c)
	}
	s, err := postgres.New(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}
