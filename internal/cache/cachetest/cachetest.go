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

// Backend — cache.Backend в памяти. TTL хранится, но не истекает (тестам он не нужен).
type Backend struct {
	mu   sync.Mutex
	data map[string][]byte
	ttl  map[string]time.Duration

	Gets, Sets, Dels atomic.Int64
	Fail             atomic.Bool // все операции возвращают ErrInjected
	FailDel          atomic.Bool // только DEL возвращает ErrInjected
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

func (b *Backend) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	b.Sets.Add(1)
	if b.Fail.Load() {
		return ErrInjected
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data[key] = append([]byte(nil), val...)
	b.ttl[key] = ttl
	return nil
}

func (b *Backend) Del(ctx context.Context, key string) error {
	b.Dels.Add(1)
	if b.Fail.Load() || b.FailDel.Load() {
		return ErrInjected
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.data, key)
	delete(b.ttl, key)
	return nil
}

func (b *Backend) Close() error { return nil }

// Has сообщает, есть ли ключ, и его TTL.
func (b *Backend) Has(key string) (bool, time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.data[key]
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
