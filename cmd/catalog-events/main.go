// Команда catalog-events — события товара SIS #4: outbox (PostgreSQL) → Kafka → инвалидация кэша (Redis).
//
// Подкоманды:
//
//	relay    публикация product_outbox в Kafka (отдельный Deployment outbox-relay);
//	consume  consumer group: инвалидация карточек в Redis версией события (Deployment cache-invalidator);
//	topic    создать топик, если его нет (идемпотентно);
//	lag      печатать lag consumer group в CSV раз в -every (для замеров);
//	race     проверка гонки «параллельный GET кладёт в кэш старую версию после инвалидации» на нескольких pod API.
//
// Секреты (DSN PostgreSQL, пароль Redis) — только из окружения: CATALOG_PG_DSN, CATALOG_REDIS_PASSWORD.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/adilbek/catalog-sis2/internal/events"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: catalog-events relay|consume|topic|lag|race [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch os.Args[1] {
	case "relay":
		err = cmdRelay(ctx, os.Args[2:])
	case "consume":
		err = cmdConsume(ctx, os.Args[2:])
	case "topic":
		err = cmdTopic(ctx, os.Args[2:])
	case "lag":
		err = cmdLag(ctx, os.Args[2:])
	case "race":
		err = cmdRace(ctx, os.Args[2:])
	default:
		err = fmt.Errorf("неизвестная подкоманда %q", os.Args[1])
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "catalog-events:", redact(err.Error()))
		os.Exit(1)
	}
}

var dsnRe = regexp.MustCompile(`postgres(ql)?://[^\s]*`)

func redact(s string) string { return dsnRe.ReplaceAllString(s, "postgres://<скрыто>") }

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envDur(name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			log.Fatalf("$%s: %v", name, err)
		}
		return d
	}
	return def
}

type kafkaFlags struct {
	brokers, topic, group string
	timeout               time.Duration
}

func (k *kafkaFlags) register(fs *flag.FlagSet, group bool) {
	fs.StringVar(&k.brokers, "brokers", envOr("CATALOG_KAFKA_BROKERS", "kafka:9092"), "брокеры Kafka через запятую (по умолчанию $CATALOG_KAFKA_BROKERS или kafka:9092)")
	fs.StringVar(&k.topic, "topic", envOr("CATALOG_KAFKA_TOPIC", events.DefaultTopic), "топик событий товара")
	if group {
		fs.StringVar(&k.group, "group", envOr("CATALOG_KAFKA_GROUP", events.DefaultGroup), "consumer group")
	}
	fs.DurationVar(&k.timeout, "kafka-timeout", 3*time.Second, "таймаут dial и запросов к брокеру")
}

func (k kafkaFlags) config() events.KafkaConfig {
	return events.KafkaConfig{Brokers: strings.Split(k.brokers, ","), Topic: k.topic, Group: k.group, Timeout: k.timeout}
}

// serveHealth — /livez и /stats (JSON) для проб Kubernetes и сбора счётчиков скриптами.
func serveHealth(addr string, stats func() any) func() {
	if addr == "" {
		return func() {}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(stats())
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("health %s: %v", addr, err)
		}
	}()
	return func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(c)
	}
}

// printStats печатает счётчики строкой "<name>-stats: {json}" раз в every и при остановке.
func printStats(ctx context.Context, name string, every time.Duration, stats func() any) func() {
	emit := func() {
		if b, err := json.Marshal(stats()); err == nil {
			fmt.Fprintf(os.Stderr, "%s-stats: %s\n", name, b)
		}
	}
	done := make(chan struct{})
	if every > 0 {
		go func() {
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				select {
				case <-t.C:
					emit()
				case <-done:
					return
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	return func() { close(done); emit() }
}

func cmdRelay(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("relay", flag.ExitOnError)
	var kf kafkaFlags
	kf.register(fs, false)
	dsn := fs.String("pg-dsn", "", "DSN PostgreSQL каталога (по умолчанию $CATALOG_PG_DSN)")
	maxConns := fs.Int("pg-max-conns", 4, "pgxpool MaxConns")
	batch := fs.Int("batch", 200, "строк outbox за транзакцию")
	poll := fs.Duration("poll", 100*time.Millisecond, "пауза, если очередь пуста")
	pubTimeout := fs.Duration("publish-timeout", 5*time.Second, "потолок публикации батча в Kafka")
	backoffMax := fs.Duration("backoff-max", 5*time.Second, "потолок паузы между повторами при ошибке")
	retention := fs.Duration("retention", 24*time.Hour, "удалять опубликованные строки старше (0 — не удалять)")
	httpAddr := fs.String("http-addr", ":8081", "адрес /livez и /stats (пусто — выключено)")
	statsEvery := fs.Duration("stats-every", 10*time.Second, "период строки relay-stats в stderr")
	_ = fs.Parse(args)
	if *dsn == "" {
		*dsn = os.Getenv("CATALOG_PG_DSN")
	}
	if *dsn == "" {
		return errors.New("задайте -pg-dsn или $CATALOG_PG_DSN")
	}
	pc, err := pgxpool.ParseConfig(*dsn)
	if err != nil {
		return errors.New("bad DSN")
	}
	pc.MaxConns = int32(*maxConns)
	pc.ConnConfig.ConnectTimeout = 5 * time.Second
	pc.ConnConfig.RuntimeParams["application_name"] = "outbox-relay"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return err
	}
	defer pool.Close()
	pub, err := events.NewKafkaPublisher(kf.config(), *pubTimeout)
	if err != nil {
		return err
	}
	defer pub.Close()
	r := events.NewRelay(pool, pub, events.RelayOptions{Batch: *batch, Poll: *poll, PublishTimeout: *pubTimeout, BackoffMax: *backoffMax,
		Retention: *retention, Logger: log.Default()})
	stats := func() any {
		s := r.Stats()
		out := map[string]any{"relay": s}
		qctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if n, age, err := events.Pending(qctx, pool); err == nil {
			out["outbox_pending"], out["outbox_oldest_ms"] = n, age.Milliseconds()
		}
		cancel()
		return out
	}
	stopHealth := serveHealth(*httpAddr, stats)
	defer stopHealth()
	stopStats := printStats(ctx, "relay", *statsEvery, stats)
	defer stopStats()
	log.Printf("relay: outbox → Kafka %s топик %s; батч %d, poll %s, publish-timeout %s, retention %s", kf.brokers, kf.topic, *batch, *poll, *pubTimeout, *retention)
	return r.Run(ctx)
}

func cmdConsume(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	var kf kafkaFlags
	kf.register(fs, true)
	redisAddr := fs.String("redis-addr", envOr("CATALOG_REDIS_ADDR", "redis:6379"), "Redis кэша карточек")
	redisTimeout := fs.Duration("redis-timeout", envDur("CATALOG_REDIS_TIMEOUT", 200*time.Millisecond), "таймаут операции Redis")
	ttl := fs.Duration("cache-ttl", envDur("CATALOG_CACHE_TTL", cache.DefaultTTL), "TTL tombstone (= TTL карточки у API)")
	maxPoll := fs.Int("max-poll", 500, "записей за один Poll")
	httpAddr := fs.String("http-addr", ":8081", "адрес /livez и /stats (пусто — выключено)")
	statsEvery := fs.Duration("stats-every", 10*time.Second, "период строки consumer-stats в stderr")
	_ = fs.Parse(args)
	rb := cache.NewRedis(cache.RedisConfig{Addr: *redisAddr, Password: os.Getenv("CATALOG_REDIS_PASSWORD"), Timeout: *redisTimeout})
	c := cache.New(rb, cache.Options{TTL: *ttl, Timeout: *redisTimeout, Bypass: 0, Logger: log.Default()})
	defer c.Close()
	src, err := events.NewKafkaSource(kf.config(), *maxPoll)
	if err != nil {
		return err
	}
	cons := events.NewConsumer(src, events.NewHandler(c), events.ConsumerOptions{Logger: log.Default()})
	stats := func() any { return map[string]any{"consumer": cons.Stats(), "cache": c.Stats()} }
	stopHealth := serveHealth(*httpAddr, stats)
	defer stopHealth()
	stopStats := printStats(ctx, "consumer", *statsEvery, stats)
	defer stopStats()
	log.Printf("consumer: Kafka %s топик %s группа %s → Redis %s (таймаут %s, TTL tombstone %s)", kf.brokers, kf.topic, kf.group, *redisAddr, *redisTimeout, *ttl)
	err = cons.Run(ctx)
	src.Close() // выход из группы: партиции сразу переходят другому участнику
	return err
}

func cmdTopic(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("topic", flag.ExitOnError)
	var kf kafkaFlags
	kf.register(fs, false)
	parts := fs.Int("partitions", 3, "число партиций")
	wait := fs.Duration("wait", 60*time.Second, "сколько ждать доступности брокера")
	_ = fs.Parse(args)
	deadline := time.Now().Add(*wait)
	for {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		created, err := events.EnsureTopic(cctx, kf.config(), int32(*parts))
		cancel()
		if err == nil {
			fmt.Printf("topic %s: %s\n", kf.topic, map[bool]string{true: "создан", false: "уже есть"}[created])
			return nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return err
		}
		time.Sleep(time.Second)
	}
}

// cmdLag печатает CSV: ts_ms,lag,end,committed,partitions,error — раз в -every, -count раз (0 — до сигнала).
func cmdLag(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("lag", flag.ExitOnError)
	var kf kafkaFlags
	kf.register(fs, true)
	every := fs.Duration("every", time.Second, "период")
	count := fs.Int("count", 0, "число замеров (0 — до сигнала)")
	header := fs.Bool("header", true, "печатать заголовок CSV")
	_ = fs.Parse(args)
	kf.timeout = min(kf.timeout, *every+time.Second)
	l, err := events.NewLagger(kf.config())
	if err != nil {
		return err
	}
	defer l.Close()
	if *header {
		fmt.Println("ts_ms,lag,end_offsets,committed,partitions,error")
	}
	t := time.NewTicker(*every)
	defer t.Stop()
	for i := 0; *count == 0 || i < *count; i++ {
		now := time.Now()
		sctx, cancel := context.WithTimeout(ctx, *every)
		s, err := l.Sample(sctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			fmt.Printf("%d,,,,,%s\n", now.UnixMilli(), strings.ReplaceAll(err.Error(), ",", ";"))
		} else {
			fmt.Printf("%d,%d,%d,%d,%d,\n", now.UnixMilli(), s.Lag, s.End, s.Committed, s.Parts)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
	return nil
}
