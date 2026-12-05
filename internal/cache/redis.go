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

// Lua-скрипты условной записи. Правила совпадают с FillAllowed и InvalidateNeeded (cache.go): версия значения —
// число после первого символа ('c' — карточка "c<ver>:<json>", 't' — tombstone "t<ver>"); нераспознанное
// значение перезаписывается. Версии товара — bigint, в Lua (double) точны до 2^53.
var (
	setIfNewerScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
local ver = tonumber(ARGV[1])
if cur then
  local cv = tonumber(string.match(cur, '^[ct](%d+)'))
  if cv and cv > ver then return 0 end
end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
return 1`)
	invalidateScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
local ver = tonumber(ARGV[1])
if cur then
  local cv = tonumber(string.match(cur, '^[ct](%d+)'))
  if cv and cv >= ver then return 0 end
end
redis.call('SET', KEYS[1], 't' .. ARGV[1], 'PX', ARGV[2])
return 1`)
)

func ttlMillis(ttl time.Duration) int64 {
	if ms := ttl.Milliseconds(); ms > 0 {
		return ms
	}
	return 1
}

// SetIfNewer — атомарный условный SET (EVALSHA; после рестарта Redis — один EVAL с загрузкой скрипта).
func (r *RedisBackend) SetIfNewer(ctx context.Context, key string, ver int64, val []byte, ttl time.Duration) (bool, error) {
	n, err := setIfNewerScript.Run(ctx, r.c, []string{key}, ver, val, ttlMillis(ttl)).Int()
	return n == 1, err
}

// Invalidate — атомарная запись tombstone версии ver, если в ключе нет версии >= ver.
func (r *RedisBackend) Invalidate(ctx context.Context, key string, ver int64, ttl time.Duration) (bool, error) {
	n, err := invalidateScript.Run(ctx, r.c, []string{key}, ver, ttlMillis(ttl)).Int()
	return n == 1, err
}

// Ping — проверка при старте (только для лога; на готовность pod не влияет).
func (r *RedisBackend) Ping(ctx context.Context) error { return r.c.Ping(ctx).Err() }

func (r *RedisBackend) Close() error { return r.c.Close() }
