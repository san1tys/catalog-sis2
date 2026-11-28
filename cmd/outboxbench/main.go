// Команда outboxbench — отдельный замер outbox для SIS #3 (S3), со своим профилем нагрузки.
// Она не связана с профилем каталога S0–S2 и не меняет решение SIS #1 «products — обычная таблица».
//
// Подкоманды:
//
//	seed     создать базу с таблицей outbox_events (plain|part) и детерминированными данными;
//	checksum напечатать сводку и md5 данных (для сверки вариантов и повторов);
//	load     нагрузка: писатели, релеи (claim+mark), читатели; p50/p95/p99 по группам;
//	cleanup  очистка старых обработанных событий + проверка сохранности недоставленных;
//	maintain создать будущие дневные партиции (-ahead N [-every DUR]); для plain — no-op;
//	futurecheck проверка вставки за пределом готовых партиций (падение до maintain, успех после, идемпотентность).
//
// DSN берутся из окружения (пароль не попадает в аргументы и вывод): OUTBOX_ADMIN_DSN (для seed, база postgres)
// и OUTBOX_PG_DSN (рабочая база). Клиент — pgxpool напрямую в PostgreSQL, как S2a (MaxConns 20, extended protocol).
package main

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: outboxbench seed|checksum|load|cleanup|maintain|futurecheck [flags]")
		os.Exit(2)
	}
	var err error
	code := 0
	switch os.Args[1] {
	case "seed":
		err = cmdSeed(os.Args[2:])
	case "checksum":
		err = cmdChecksum(os.Args[2:])
	case "load":
		err = cmdLoad(os.Args[2:])
	case "cleanup":
		code, err = cmdCleanup(os.Args[2:])
	case "maintain":
		err = cmdMaintain(os.Args[2:])
	case "futurecheck":
		code, err = cmdFuturecheck(os.Args[2:])
	default:
		err = fmt.Errorf("неизвестная подкоманда %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "ошибка:", redact(err.Error()))
		code = 1
	}
	os.Exit(code)
}

var dsnRe = regexp.MustCompile(`postgres(ql)?://[^\s]*`)

// redact убирает DSN из текста ошибок на случай, если драйвер его процитирует.
func redact(s string) string { return dsnRe.ReplaceAllString(s, "postgres://<скрыто>") }

// poolConfig — pgxpool напрямую в PostgreSQL, как S2a: MaxConns 20, extended protocol (по умолчанию pgx).
func poolConfig(dsn string, maxConns int32) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("bad DSN")
	}
	cfg.MaxConns = maxConns
	cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	cfg.ConnConfig.RuntimeParams["application_name"] = "outboxbench"
	return cfg, nil
}

func openPool(ctx context.Context, maxConns int32) (*pgxpool.Pool, error) {
	dsn := os.Getenv("OUTBOX_PG_DSN")
	cfg, err := poolConfig(dsn, maxConns)
	if err != nil {
		return nil, fmt.Errorf("OUTBOX_PG_DSN: %w", err)
	}
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return p, p.Ping(ctx)
}

func connectDB(ctx context.Context, envName, dbName string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(os.Getenv(envName))
	if err != nil {
		return nil, fmt.Errorf("%s: bad DSN", envName)
	}
	if dbName != "" {
		cfg.Database = dbName
	}
	return pgx.ConnectConfig(ctx, cfg)
}

// ---------- метаданные ----------

func getMeta(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, k string) (string, error) {
	var v string
	err := q.QueryRow(ctx, `SELECT v FROM s3_meta WHERE k=$1`, k).Scan(&v)
	return v, err
}

func loadLayout(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (Layout, string, int64, error) {
	var l Layout
	var variant string
	g := func(k string) string { v, _ := getMeta(ctx, q, k); return v }
	anchor, err := time.Parse(time.RFC3339, g("anchor"))
	if err != nil {
		return l, "", 0, fmt.Errorf("meta anchor: %w", err)
	}
	var events, seed, exp int64
	fmt.Sscan(g("events"), &events)
	fmt.Sscan(g("seed"), &seed)
	fmt.Sscan(g("expected_pending_old"), &exp)
	variant = g("variant")
	return NewLayout(uint64(seed), events, anchor), variant, exp, nil
}

func partNames(l Layout) []string { // дни от начала истории до +4 суток после anchor
	var out []string
	for d := l.StartsAt.Truncate(24 * time.Hour); !d.After(l.Anchor.Truncate(24*time.Hour).AddDate(0, 0, 4)); d = d.AddDate(0, 0, 1) {
		out = append(out, PartitionName(d))
	}
	return out
}

// tableFilter — все таблицы данных outbox (одна для plain; партиции для part; родитель-партиционированная таблица не считается).
const tableFilter = `c.relnamespace = 'public'::regnamespace AND c.relkind = 'r' AND (c.relname = 'outbox_events' OR c.relname LIKE 'outbox\_events\_p%')`

func strOr(s, d string) string {
	if strings.TrimSpace(s) == "" {
		return d
	}
	return s
}
