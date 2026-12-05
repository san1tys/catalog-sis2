package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/adilbek/catalog-sis2/internal/app"
	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/adilbek/catalog-sis2/internal/cursor"
	"github.com/adilbek/catalog-sis2/internal/seedgen"
	"github.com/adilbek/catalog-sis2/internal/service"
	"github.com/adilbek/catalog-sis2/internal/store/postgres"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

func main() {
	httpAddr := flag.String("http-addr", envOr(envHTTPAddr, "127.0.0.1:8080"), "REST HTTP/1.1 address (по умолчанию $"+envHTTPAddr+" или 127.0.0.1:8080; в pod — 0.0.0.0:8080)")
	grpcAddr := flag.String("grpc-addr", envOr(envGRPCAddr, "127.0.0.1:50051"), "gRPC address (по умолчанию $"+envGRPCAddr+" или 127.0.0.1:50051)")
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
	cursorKeyFile := flag.String("cursor-key-file", "", "файл с общим ключом подписи курсоров поиска (base64, >= 32 байт; через запятую/строку — предыдущие ключи для ротации). По умолчанию — $"+envCursorKey+"; без ключа — случайный ключ процесса")
	shutdownDelay := flag.Duration("shutdown-delay", 0, "после SIGTERM: сколько отдавать /readyz=503, продолжая обслуживать запросы, до остановки (в Kubernetes — 5s; локально 0)")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "сколько ждать завершения начатых запросов при остановке")
	readyTimeout := flag.Duration("ready-timeout", app.DefaultReadyTimeout, "таймаут проверки хранилища в /readyz")
	redisAddr := flag.String("redis-addr", os.Getenv(envRedisAddr), "Redis host:port для cache-aside публичных карточек (по умолчанию $"+envRedisAddr+"; пусто — кэш выключен). Пароль, если нужен, — только $"+envRedisPassword)
	cacheTTL := flag.Duration("cache-ttl", envDuration(envCacheTTL, cache.DefaultTTL), "TTL карточки в Redis (по умолчанию $"+envCacheTTL+" или 60s)")
	redisTimeout := flag.Duration("redis-timeout", envDuration(envRedisTimeout, cache.DefaultTimeout), "потолок одной операции с Redis (dial/read/write); при превышении — чтение из PostgreSQL (по умолчанию $"+envRedisTimeout+" или 50ms)")
	redisBypass := flag.Duration("redis-bypass", envDuration(envRedisBypass, cache.DefaultBypass), "после ошибки Redis столько времени читать мимо кэша, затем одна пробная операция (по умолчанию $"+envRedisBypass+" или 1s; 0 — без окна)")
	redisPool := flag.Int("redis-pool-size", 0, "размер пула соединений Redis (0 — по умолчанию go-redis: 10 × GOMAXPROCS)")
	cacheWriteInval := flag.Bool("cache-write-invalidate", envBool(envCacheWriteInval, true), "после успешной записи сразу писать в Redis tombstone новой версии (по умолчанию $"+envCacheWriteInval+" или true); false — инвалидирует только consumer событий outbox → Kafka")
	cacheFillDelay := flag.Duration("cache-fill-delay", envDuration(envCacheFillDelay, 0), "ТОЛЬКО для проверки гонки на стенде: пауза между чтением PostgreSQL и SET в Redis (по умолчанию $"+envCacheFillDelay+" или 0)")
	cacheStatsEvery := flag.Duration("cache-stats-every", envDuration(envCacheStatsEvery, 10*time.Second), "как часто печатать cache-stats в stderr при включённом кэше (по умолчанию $"+envCacheStatsEvery+" или 10s; 0 — только при завершении)")
	flag.Parse()
	if *timeout <= 0 {
		log.Fatal("timeout must be positive")
	}
	if *shutdownDelay < 0 || *shutdownTimeout <= 0 || *readyTimeout <= 0 {
		log.Fatal("shutdown-delay must be >= 0, shutdown-timeout and ready-timeout must be positive")
	}
	cursorKeys, keySource, err := loadCursorKeys(*cursorKeyFile)
	if err != nil {
		log.Fatal(err)
	}
	var store service.Store
	var desc string
	var pgStore *postgres.Store
	var ready func(context.Context) error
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
		ready = pg.Ping // через пул при -pg-pool; реплика в готовность не входит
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
	var svc *service.Service
	if cursorKeys == nil {
		svc = service.New(store)
		log.Printf("cursor key: не задан (-cursor-key-file / $%s) — случайный ключ процесса; курсоры поиска не переносимы между экземплярами", envCursorKey)
	} else {
		if svc, err = service.NewWithCursorKeys(store, cursorKeys...); err != nil {
			log.Fatal(err)
		}
		log.Printf("cursor key: из %s (ключей: %d, первый подписывает)", keySource, len(cursorKeys))
	}
	var productCache *cache.Cache
	stopCacheStats := func() {}
	if *redisAddr != "" {
		if *cacheTTL <= 0 || *redisTimeout <= 0 || *redisBypass < 0 || *redisPool < 0 {
			log.Fatal("cache-ttl and redis-timeout must be positive, redis-bypass and redis-pool-size must be >= 0")
		}
		rb := cache.NewRedis(cache.RedisConfig{Addr: *redisAddr, Password: os.Getenv(envRedisPassword), Timeout: *redisTimeout, PoolSize: *redisPool})
		productCache = cache.New(rb, cache.Options{TTL: *cacheTTL, Timeout: *redisTimeout, Bypass: *redisBypass, FillDelay: *cacheFillDelay})
		svc.SetCache(productCache)
		svc.SetWriteInvalidation(*cacheWriteInval)
		pctx, cancel := context.WithTimeout(context.Background(), *redisTimeout)
		perr := rb.Ping(pctx)
		cancel()
		ping := "PING ok"
		if perr != nil {
			// Кэш опционален: API стартует и обслуживает чтения из PostgreSQL, Redis пробуется снова.
			ping = "PING не прошёл (" + perr.Error() + "), чтения пойдут в PostgreSQL до восстановления"
		}
		inval := "в запросе записи и consumer событий"
		if !*cacheWriteInval {
			inval = "только consumer событий (в запросе записи выключена)"
		}
		log.Printf("cache: включён, Redis %s, TTL %s, таймаут %s, bypass %s, ключи %s{id} (версионированные, tombstone), инвалидация: %s; %s", *redisAddr, *cacheTTL, *redisTimeout, *redisBypass, cache.KeyPrefix, inval, ping)
		if *cacheFillDelay > 0 {
			log.Printf("cache: ВНИМАНИЕ — cache-fill-delay %s (режим проверки гонки, не для замеров)", *cacheFillDelay)
		}
		if *cacheStatsEvery > 0 {
			done := make(chan struct{})
			t := time.NewTicker(*cacheStatsEvery)
			go func() {
				for {
					select {
					case <-t.C:
						productCache.WriteStats(os.Stderr)
					case <-done:
						return
					}
				}
			}()
			stopCacheStats = func() { t.Stop(); close(done) }
		}
	} else {
		log.Printf("cache: выключен (-redis-addr / $%s не задан), публичные карточки читаются из хранилища", envRedisAddr)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	a, err := app.StartWith(svc, app.Options{HTTPAddr: *httpAddr, GRPCAddr: *grpcAddr, Timeout: *timeout, Ready: ready, ReadyTimeout: *readyTimeout})
	if err != nil {
		// log.Fatal не выполняет defer: пул закрываем явно.
		stopDiag()
		stopCacheStats()
		if productCache != nil {
			_ = productCache.Close()
		}
		if pgStore != nil {
			pgStore.Close()
		}
		log.Fatal(err)
	}
	fmt.Printf("Catalog: REST http://%s, gRPC %s; store: %s\n", a.HTTPAddr(), a.GRPCAddr(), desc)
	failed := false
	delay := *shutdownDelay
	select {
	case <-ctx.Done():
		stop() // повторный сигнал завершит процесс сразу
		log.Printf("shutdown: сигнал получен; /readyz=503, пауза %s, затем ожидание запросов до %s", delay, *shutdownTimeout)
	case err := <-a.Errors():
		// Транспорт упал: процесс всё равно выйдет с кодом 1, пауза для Endpoints только задержит перезапуск.
		log.Printf("server stopped: %v", err)
		failed = true
		delay = 0
	}
	shutdown, cancel := context.WithTimeout(context.Background(), delay+*shutdownTimeout)
	defer cancel()
	start := time.Now()
	a.GracefulStop(shutdown, delay)
	log.Printf("shutdown: транспорты остановлены за %s", time.Since(start).Round(time.Millisecond))
	stopDiag()
	stopCacheStats()
	if productCache != nil {
		productCache.WriteStats(os.Stderr)
		_ = productCache.Close()
	}
	if pgStore != nil {
		if b, err := json.Marshal(pgStore.RouteStats()); err == nil {
			fmt.Fprintf(os.Stderr, "route-stats: %s\n", b)
		}
		pgStore.Close()
		log.Printf("shutdown: пул PostgreSQL закрыт")
	}
	if failed {
		os.Exit(1)
	}
}

const (
	envCursorKey = "CATALOG_CURSOR_KEY"
	envHTTPAddr  = "CATALOG_HTTP_ADDR"
	envGRPCAddr  = "CATALOG_GRPC_ADDR"

	envRedisAddr       = "CATALOG_REDIS_ADDR"
	envRedisPassword   = "CATALOG_REDIS_PASSWORD" // только окружение; не печатается
	envCacheTTL        = "CATALOG_CACHE_TTL"
	envRedisTimeout    = "CATALOG_REDIS_TIMEOUT"
	envRedisBypass     = "CATALOG_REDIS_BYPASS"
	envCacheStatsEvery = "CATALOG_CACHE_STATS_EVERY"
	envCacheWriteInval = "CATALOG_CACHE_WRITE_INVALIDATE"
	envCacheFillDelay  = "CATALOG_CACHE_FILL_DELAY"
)

// envBool читает true/false из окружения (strconv.ParseBool); неверное значение — ошибка запуска.
func envBool(name string, def bool) bool {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		log.Fatalf("$%s: %v", name, err)
	}
	return b
}

// envDuration читает длительность из окружения (формат time.ParseDuration); неверное значение — ошибка запуска.
func envDuration(name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		log.Fatalf("$%s: %v", name, err)
	}
	return d
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// loadCursorKeys читает ключи курсоров из файла (приоритет) или из окружения.
// Значение ключа никогда не печатается. nil без ошибки — ключ не задан.
func loadCursorKeys(file string) ([][]byte, string, error) {
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, "", fmt.Errorf("cursor key file: %w", err)
		}
		keys, err := cursor.ParseKeys(string(b))
		if err != nil {
			return nil, "", fmt.Errorf("%s: %w", file, err)
		}
		return keys, "файла " + file, nil
	}
	if v, ok := os.LookupEnv(envCursorKey); ok {
		keys, err := cursor.ParseKeys(v)
		if err != nil {
			return nil, "", fmt.Errorf("$%s: %w", envCursorKey, err)
		}
		return keys, "$" + envCursorKey, nil
	}
	return nil, "", nil
}
