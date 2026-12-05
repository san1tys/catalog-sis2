package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisConfig — подключение к Redis. Пароль передаётся только из окружения/файла и не печатается.
type RedisConfig struct {
	Addr     string
	Password string
	Timeout  time.Duration // dial/read/write и ожидание соединения из пула
	PoolSize int           // 0 — по умолчанию go-redis (10 × GOMAXPROCS)
}

// RedisBackend — Backend поверх go-redis: пул соединений, короткие таймауты, без повторов.
type RedisBackend struct{ c *redis.Client }

// NewRedis создаёт клиента. Соединения открываются лениво: недоступный Redis не мешает старту API.
func NewRedis(cfg RedisConfig) *RedisBackend {
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	return &RedisBackend{c: redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		// RESP2 и без CLIENT SETINFO: при новом соединении нет лишних команд (HELLO, SETINFO).
		Protocol:        2,
		DisableIdentity: true,
		DialTimeout:     cfg.Timeout,
		ReadTimeout:     cfg.Timeout,
		WriteTimeout:    cfg.Timeout,
		PoolTimeout:     cfg.Timeout,
		PoolSize:        cfg.PoolSize,
		// Повтор после таймаута удвоил бы задержку запроса; fallback на PostgreSQL делает Cache.
		MaxRetries: -1,
		// Дедлайн контекста операции (Timeout или раньше, если истекает бюджет запроса) соблюдается.
		ContextTimeoutEnabled: true,
	})}
}

func (r *RedisBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b, err := r.c.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNil
	}
	return b, err
}

func (r *RedisBackend) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	return r.c.Set(ctx, key, val, ttl).Err()
}

func (r *RedisBackend) Del(ctx context.Context, key string) error { return r.c.Del(ctx, key).Err() }

// Ping — проверка при старте (только для лога; на готовность pod не влияет).
func (r *RedisBackend) Ping(ctx context.Context) error { return r.c.Ping(ctx).Err() }

func (r *RedisBackend) Close() error { return r.c.Close() }
