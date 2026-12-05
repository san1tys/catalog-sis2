// Package app запускает два транспорта одного сервиса.
package app

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/adilbek/catalog-sis2/internal/service"
	"github.com/adilbek/catalog-sis2/internal/transport/grpcserver"
	"github.com/adilbek/catalog-sis2/internal/transport/httpserver"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// Пути проверок для Kubernetes. Они обслуживаются вне обёртки /v1:
// не требуют заголовков дедлайна и не меняют контракт API.
const (
	LivezPath  = "/livez"
	ReadyzPath = "/readyz"
)

// DefaultReadyTimeout — сколько ждать проверку хранилища в /readyz.
const DefaultReadyTimeout = time.Second

// Options — настройки запуска.
type Options struct {
	HTTPAddr, GRPCAddr string
	Timeout            time.Duration // потолок времени запроса
	// Ready проверяет зависимости для /readyz (например, Ping PostgreSQL через пул).
	// nil — зависимостей нет (memory), готовность определяется только завершением.
	Ready        func(context.Context) error
	ReadyTimeout time.Duration // по умолчанию DefaultReadyTimeout
}

type App struct {
	http                       *http.Server
	grpc                       *grpc.Server
	health                     *health.Server
	httpListener, grpcListener net.Listener
	errors                     chan error
	draining                   atomic.Bool
	ready                      func(context.Context) error
	readyTimeout               time.Duration
}

// Start запускает REST и gRPC без проверки зависимостей (прежний интерфейс).
func Start(svc *service.Service, httpAddr, grpcAddr string, timeout time.Duration) (*App, error) {
	return StartWith(svc, Options{HTTPAddr: httpAddr, GRPCAddr: grpcAddr, Timeout: timeout})
}

// StartWith запускает REST (с /livez и /readyz) и gRPC (со стандартным grpc.health.v1).
func StartWith(svc *service.Service, o Options) (*App, error) {
	hl, err := net.Listen("tcp", o.HTTPAddr)
	if err != nil {
		return nil, err
	}
	gl, err := net.Listen("tcp", o.GRPCAddr)
	if err != nil {
		hl.Close()
		return nil, err
	}
	if o.ReadyTimeout <= 0 {
		o.ReadyTimeout = DefaultReadyTimeout
	}
	a := &App{grpc: grpcserver.New(svc, o.Timeout), health: health.NewServer(), httpListener: hl, grpcListener: gl,
		errors: make(chan error, 2), ready: o.Ready, readyTimeout: o.ReadyTimeout}
	healthpb.RegisterHealthServer(a.grpc, a.health) // статус "" и catalog.v1.CatalogService — SERVING
	a.health.SetServingStatus("catalog.v1.CatalogService", healthpb.HealthCheckResponse_SERVING)

	api := httpserver.New(svc, o.Timeout)
	root := http.NewServeMux()
	root.HandleFunc("GET "+LivezPath, a.livez)
	root.HandleFunc("GET "+ReadyzPath, a.readyz)
	root.Handle("/", api)
	a.http = httpserver.NewServer(o.HTTPAddr, root)
	go func() {
		err := a.http.Serve(hl)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		a.errors <- err
	}()
	go func() { a.errors <- a.grpc.Serve(gl) }()
	return a, nil
}

func (a *App) HTTPAddr() string     { return a.httpListener.Addr().String() }
func (a *App) GRPCAddr() string     { return a.grpcListener.Addr().String() }
func (a *App) Errors() <-chan error { return a.errors }

// livez: процесс жив и обслуживает HTTP. В хранилище не ходит, чтобы сбой БД
// не приводил к перезапуску всех pod.
func (a *App) livez(w http.ResponseWriter, _ *http.Request) { writeText(w, http.StatusOK, "ok") }

// readyz: pod готов принимать трафик. 503 во время завершения и при недоступном хранилище.
func (a *App) readyz(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		writeText(w, http.StatusServiceUnavailable, "shutting down")
		return
	}
	if a.ready != nil {
		ctx, cancel := context.WithTimeout(r.Context(), a.readyTimeout)
		err := a.ready(ctx)
		cancel()
		if err != nil {
			writeText(w, http.StatusServiceUnavailable, "store unavailable")
			return
		}
	}
	writeText(w, http.StatusOK, "ok")
}

func writeText(w http.ResponseWriter, status int, body string) {
	h := w.Header()
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body + "\n"))
}

// Draining сообщает, начато ли завершение.
func (a *App) Draining() bool { return a.draining.Load() }

// BeginDrain переводит /readyz и grpc.health.v1 в «не готов». Запросы продолжают
// обслуживаться: Kubernetes успевает убрать pod из Endpoints.
func (a *App) BeginDrain() {
	if a.draining.CompareAndSwap(false, true) {
		a.health.Shutdown() // все сервисы — NOT_SERVING
	}
}

// GracefulStop — последовательность завершения по SIGTERM: readiness → 503,
// пауза delay (обслуживание продолжается), затем Shutdown в пределах ctx.
// Пауза прерывается, если ctx истёк раньше.
func (a *App) GracefulStop(ctx context.Context, delay time.Duration) {
	a.BeginDrain()
	if delay > 0 {
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
		}
	}
	a.Shutdown(ctx)
}

// Shutdown закрывает слушатели и ждёт завершения начатых запросов HTTP и gRPC;
// по истечении ctx оставшиеся соединения закрываются принудительно.
func (a *App) Shutdown(ctx context.Context) {
	a.BeginDrain()
	done := make(chan struct{})
	go func() { a.grpc.GracefulStop(); close(done) }()
	if err := a.http.Shutdown(ctx); err != nil {
		_ = a.http.Close()
	}
	select {
	case <-done:
	case <-ctx.Done():
		a.grpc.Stop()
	}
}
