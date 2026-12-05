// Команда migrate накатывает на уже существующую базу поисковые индексы S1 и таблицу product_outbox
// (SIS #4, transactional outbox) — идемпотентно.
// Пример: CATALOG_PG_DSN=... go run ./cmd/migrate
// Без индексов (S0) базу получают из эталонной копии: make pg-restore-s0.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

func main() {
	dsn := flag.String("pg-dsn", "", "DSN (по умолчанию $"+postgres.EnvDSN+")")
	flag.Parse()
	cfg := postgres.Config{DSN: *dsn}.FromEnv()
	if cfg.DSN == "" {
		log.Fatalf("задайте -pg-dsn или $%s", postgres.EnvDSN)
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, cfg.DSN)
	if err != nil {
		log.Fatalf("подключение: %v", err)
	}
	defer conn.Close(ctx)
	start := time.Now()
	if err := postgres.ApplyIndexes(ctx, conn); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("индексы S1 применены за %s\n", time.Since(start).Round(time.Millisecond))
	start = time.Now()
	if err := postgres.ApplyOutbox(ctx, conn); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("таблица product_outbox (outbox SIS #4) готова за %s\n", time.Since(start).Round(time.Millisecond))
}
