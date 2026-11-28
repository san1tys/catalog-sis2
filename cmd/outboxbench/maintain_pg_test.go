package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Интеграционный тест: создаёт временную базу в PostgreSQL из CATALOG_TEST_PG_DSN (как internal/store/postgres/pgtest);
// без переменной пропускается.
func TestEnsurePartitionsIntegration(t *testing.T) {
	const env = "CATALOG_TEST_PG_DSN"
	if os.Getenv(env) == "" {
		t.Skipf("%s не задан: PostgreSQL-тест пропущен", env)
	}
	ctx := context.Background()
	admin, err := connectDB(ctx, env, "")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	db := fmt.Sprintf("outbox_t_%d", time.Now().UnixNano()%1e12)
	if _, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{db}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{db}.Sanitize()+" WITH (FORCE)")
	c, err := connectDB(ctx, env, db)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	for _, q := range []string{partDDL, ensureFuncSQL} {
		if _, err = c.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := isPartitioned(ctx, c); err != nil || !ok {
		t.Fatalf("isPartitioned=%v err=%v", ok, err)
	}
	created, err := ensurePartitions(ctx, c, 1)
	if err != nil || len(created) != 2 {
		t.Fatalf("created=%v err=%v", created, err)
	}
	ts := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, 3).Add(12 * time.Hour)
	ins := func() (string, error) {
		var id int64
		var tbl string
		tx, err := c.Begin(ctx)
		if err != nil {
			return "", err
		}
		defer tx.Rollback(ctx)
		err = tx.QueryRow(ctx, futureInsertSQL, ts).Scan(&id, &tbl)
		return tbl, err
	}
	_, err = ins()
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "23514" {
		t.Fatalf("ожидался SQLSTATE 23514, получено %v", err)
	}
	if created, err = ensurePartitions(ctx, c, 3); err != nil || len(created) != 2 {
		t.Fatalf("created=%v err=%v", created, err) // дни +2 и +3 (0 и +1 уже есть)
	}
	want, _, _ := DayBounds(ts)
	if tbl, err := ins(); err != nil || tbl != want {
		t.Fatalf("tbl=%q want=%q err=%v", tbl, want, err)
	}
	if again, err := ensurePartitions(ctx, c, 3); err != nil || len(again) != 0 {
		t.Fatalf("идемпотентность: %v %v", again, err)
	}
}
