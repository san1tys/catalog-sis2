// Команда seed создаёт схему S0 и детерминированно заполняет её данными.
// Пример: CATALOG_PG_DSN=... go run ./cmd/seed -db catalog_seed -products 2000000
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

func main() {
	dsn := flag.String("pg-dsn", "", "DSN администратора (по умолчанию $"+postgres.EnvDSN+")")
	db := flag.String("db", "", "создать (если нет) и заполнить эту базу; пусто = база из DSN")
	products := flag.Int("products", 2_000_000, "число товаров (малый режим: 1000)")
	cats := flag.Int("categories", 20, "число категорий (>=3)")
	brands := flag.Int("brands", 50, "число брендов")
	hidden := flag.Int("hidden-percent", 3, "доля скрытых товаров, %")
	flag.Parse()

	cfg := postgres.Config{DSN: *dsn}.FromEnv()
	if cfg.DSN == "" {
		log.Fatalf("задайте -pg-dsn или $%s", postgres.EnvDSN)
	}
	ctx := context.Background()
	target, err := pgx.ParseConfig(cfg.DSN)
	if err != nil {
		log.Fatal("не удалось разобрать DSN")
	}
	if *db != "" && *db != target.Database {
		admin, err := pgx.ConnectConfig(ctx, target.Copy())
		if err != nil {
			log.Fatalf("подключение: %v", err)
		}
		var exists bool
		if err := admin.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, *db).Scan(&exists); err != nil {
			log.Fatal(err)
		}
		if !exists {
			if _, err := admin.Exec(ctx, `CREATE DATABASE `+pgx.Identifier{*db}.Sanitize()); err != nil {
				log.Fatal(err)
			}
		}
		admin.Close(ctx)
		target.Database = *db
	}
	conn, err := pgx.ConnectConfig(ctx, target)
	if err != nil {
		log.Fatalf("подключение: %v", err)
	}
	defer conn.Close(ctx)
	start := time.Now()
	if err := postgres.DropTables(ctx, conn); err != nil {
		log.Fatal(err)
	}
	if err := postgres.Migrate(ctx, conn); err != nil {
		log.Fatal(err)
	}
	p := postgres.SeedParams{Products: *products, Categories: *cats, Brands: *brands, HiddenPercent: *hidden}
	if err := postgres.Seed(ctx, conn, p); err != nil {
		fmt.Fprintln(os.Stderr, "seed:", err)
		os.Exit(1)
	}
	fmt.Printf("seed готов: db=%s products=%d categories=%d brands=%d hidden=%d%% за %s\n", target.Database, p.Products, p.Categories, p.Brands, p.HiddenPercent, time.Since(start).Round(time.Millisecond))
}
