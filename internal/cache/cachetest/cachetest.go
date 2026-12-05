// Package cachetest — тестовые помощники для cache: Backend в памяти со счётчиками и внедрением ошибок,
// «зависший» TCP-сервер и адрес закрытого порта, опциональный реальный Redis из $CATALOG_TEST_REDIS_ADDR.
package cachetest

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
)

// EnvRedisAddr — адрес реального Redis для интеграционных тестов (без него они пропускаются).
const EnvRedisAddr = "CATALOG_TEST_REDIS_ADDR"

// RedisAddr возвращает адрес тестового Redis или пропускает тест.
func RedisAddr(t testing.TB) string {
	t.Helper()
	a := os.Getenv(EnvRedisAddr)
	if a == "" {
		t.Skip("$" + EnvRedisAddr + " не задан: тест с реальным Redis пропущен")
	}
	return a
}

// ErrInjected — ошибка, которую возвращает Backend при Fail = true.
var ErrInjected = errors.New("cachetest: injected failure")

// Backend — cache.Backend в памяти с теми же правилами условной записи, что Lua-скрипты Redis
// (cache.FillAllowed, cache.InvalidateNeeded). TTL хранится, но не истекает (тестам он не нужен).
type Backend struct {
	mu   sync.Mutex
	data map[string][]byte
	ttl  map[string]time.Duration

	Gets, Sets, Invals atomic.Int64 // вызовы Get, SetIfNewer, Invalidate (включая неуспешные)
	Fail               atomic.Bool  // все операции возвращают ErrInjected
	FailInvalidate     atomic.Bool  // только Invalidate возвращает ErrInjected
	// BeforeWrite, если задан, вызывается внутри SetIfNewer/Invalidate до захвата блокировки
	// (для тестов гонок: позволяет вклинить другую операцию).
	BeforeWrite func(op, key string)
}

func NewBackend() *Backend {
	return &Backend{data: map[string][]byte{}, ttl: map[string]time.Duration{}}
}

func (b *Backend) Get(ctx context.Context, key string) ([]byte, error) {
	b.Gets.Add(1)
	if b.Fail.Load() {
		return nil, ErrInjected
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if !ok {
		return nil, cache.ErrNil
	}
	return append([]byte(nil), v...), nil
}

func (b *Backend) SetIfNewer(ctx context.Context, key string, ver int64, val []byte, ttl time.Duration) (bool, error) {
	b.Sets.Add(1)
	if b.Fail.Load() {
		return false, ErrInjected
	}
	if b.BeforeWrite != nil {
		b.BeforeWrite("set", key)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !cache.FillAllowed(b.data[key], ver) {
		return false, nil
	}
	b.data[key] = append([]byte(nil), val...)
	b.ttl[key] = ttl
	return true, nil
}

func (b *Backend) Invalidate(ctx context.Context, key string, ver int64, ttl time.Duration) (bool, error) {
	b.Invals.Add(1)
	if b.Fail.Load() || b.FailInvalidate.Load() {
		return false, ErrInjected
	}
	if b.BeforeWrite != nil {
		b.BeforeWrite("invalidate", key)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !cache.InvalidateNeeded(b.data[key], ver) {
		return false, nil
	}
	b.data[key] = cache.EncodeTombstone(ver)
	b.ttl[key] = ttl
	return true, nil
}

func (b *Backend) Close() error { return nil }

// Value возвращает сырое значение ключа (nil — ключа нет).
func (b *Backend) Value(key string) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if v, ok := b.data[key]; ok {
		return append([]byte(nil), v...)
	}
	return nil
}

// State разбирает значение ключа: вид ('c' карточка, 't' tombstone, 0 — ключа нет или формат не распознан) и версия.
func (b *Backend) State(key string) (kind byte, ver int64) {
	v := b.Value(key)
	if v == nil {
		return 0, 0
	}
	kind, ver, _, ok := cache.ParseValue(v)
	if !ok {
		return 0, 0
	}
	return kind, ver
}

// Has сообщает, есть ли в ключе карточка (не tombstone), и TTL ключа.
func (b *Backend) Has(key string) (bool, time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.data[key]
	if ok {
		kind, _, _, parsed := cache.ParseValue(v)
		ok = parsed && kind == cache.KindCard
	}
	return ok, b.ttl[key]
}

// Put кладёт значение напрямую (для проверок повреждённых значений).
func (b *Backend) Put(key string, val []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[key] = val
}

// ClosedAddr возвращает адрес порта, на котором никто не слушает (соединение сразу отклоняется).
func ClosedAddr(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

// HangingServer принимает TCP-соединения и молчит: ни одна команда Redis не получает ответа.
// Закрывается в t.Cleanup.
func HangingServer(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	return l.Addr().String()
}
