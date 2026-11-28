package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/adilbek/catalog-sis2/internal/app"
	"github.com/adilbek/catalog-sis2/internal/seedgen"
	"github.com/adilbek/catalog-sis2/internal/service"
	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	httpAddr := flag.String("http-addr", "127.0.0.1:8080", "REST HTTP/1.1 address")
	grpcAddr := flag.String("grpc-addr", "127.0.0.1:50051", "gRPC address")
	products := flag.Int("products", 2000, "initial product count (memory store only)")
	timeout := flag.Duration("timeout", 2*time.Second, "server request timeout ceiling")
	storeKind := flag.String("store", "memory", "storage backend: memory | postgres")
	pgDSN := flag.String("pg-dsn", "", "PostgreSQL DSN (по умолчанию $"+postgres.EnvDSN+"; пароль лучше передавать через окружение)")
	pgConnTimeout := flag.Duration("pg-connect-timeout", 5*time.Second, "PostgreSQL connect timeout")
	pgPool := flag.Bool("pg-pool", false, "PostgreSQL: пул соединений pgxpool (по умолчанию выключен: сессия на операцию)")
	pgMaxConns := flag.Int("pg-max-conns", 16, "pgxpool: MaxConns")
	pgMinConns := flag.Int("pg-min-conns", 0, "pgxpool: MinConns")
	pgMaxLife := flag.Duration("pg-max-conn-lifetime", time.Hour, "pgxpool: MaxConnLifetime")
	pgMaxIdle := flag.Duration("pg-max-conn-idle-time", 30*time.Minute, "pgxpool: MaxConnIdleTime")
	pgSimple := flag.Bool("pg-simple-protocol", false, "pgx: простой протокол без prepared statements (нужно для PgBouncer в transaction mode)")
	pgReplicaDSN := flag.String("pg-replica-dsn", "", "PostgreSQL read replica DSN (по умолчанию $"+postgres.EnvReplicaDSN+"): публичные чтения идут на неё, записи и админские чтения — на primary")
	pgDiag := flag.Bool("pg-diag", false, "диагностика: писать в лог исходные ошибки pgx за 503/504 и сводку по классам причин (без пароля)")
	flag.Parse()
	if *timeout <= 0 {
		log.Fatal("timeout must be positive")
	}
	var store service.Store
	var desc string
	var pgStore *postgres.Store
	stopDiag := func() {}
	switch *storeKind {
	case "memory":
		if *products < 24 {
			log.Fatal("products must be >= 24")
		}
		store = seedgen.NewStore(*products)
		desc = fmt.Sprintf("%d in-memory products", *products)
	case "postgres":
		cfg := postgres.Config{DSN: *pgDSN, ConnectTimeout: *pgConnTimeout, Pool: *pgPool, MaxConns: int32(*pgMaxConns), MinConns: int32(*pgMinConns),
			MaxConnLifetime: *pgMaxLife, MaxConnIdleTime: *pgMaxIdle, SimpleProtocol: *pgSimple, ReplicaDSN: *pgReplicaDSN}.FromEnv()
		pg, err := postgres.New(cfg)
		if err != nil {
			log.Fatal(err)
		}
		pctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = pg.Ping(pctx)
		cancel()
		if err != nil {
			log.Fatalf("PostgreSQL недоступен (%s): %v", cfg.Describe(), err)
		}
		if cfg.ReplicaDSN != "" {
			// Защита: DSN реплики не должен случайно указывать на primary.
			rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
			inRecovery, rerr := pg.PingReplica(rctx)
			rcancel()
			if rerr != nil {
				log.Fatalf("PostgreSQL replica недоступна (%s): %v", cfg.Describe(), rerr)
			}
			if !inRecovery && !cfg.AllowReplicaNotInRecovery {
				log.Fatalf("PostgreSQL replica (%s): pg_is_in_recovery() = false, DSN реплики указывает не на реплику", cfg.Describe())
			}
		}
		store = pg
		pgStore = pg
		if *pgDiag {
			stopDiag = pg.EnableDiag(os.Stderr, 5*time.Second, cfg.DSN)
		}
		if *pgPool {
			desc = "postgres " + cfg.Describe() + " (пул соединений)"
		} else {
			desc = "postgres " + cfg.Describe() + " (сессия на операцию)"
		}
	default:
		log.Fatalf("unknown -store %q (memory | postgres)", *storeKind)
	}
	a, err := app.Start(service.New(store), *httpAddr, *grpcAddr, *timeout)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Catalog: REST http://%s, gRPC %s; store: %s\n", a.HTTPAddr(), a.GRPCAddr(), desc)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case <-ctx.Done():
	case err := <-a.Errors():
		log.Printf("server stopped: %v", err)
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	a.Shutdown(shutdown)
	stopDiag()
	if pgStore != nil {
		if b, err := json.Marshal(pgStore.RouteStats()); err == nil {
			fmt.Fprintf(os.Stderr, "route-stats: %s\n", b)
		}
		pgStore.Close()
	}
}
