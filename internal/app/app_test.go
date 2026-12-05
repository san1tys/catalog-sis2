package app_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/app"
	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/seedgen"
	"github.com/adilbek/catalog-sis2/internal/service"
	"github.com/adilbek/catalog-sis2/internal/transport/restconv"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// slowStore задерживает поиск, чтобы получить запрос «в полёте» во время остановки.
type slowStore struct {
	service.Store
	delay   time.Duration
	started chan struct{}
}

func (s *slowStore) Search(ctx context.Context, q domain.SearchQuery, after *domain.Position) ([]domain.ProductSummary, bool, error) {
	select {
	case s.started <- struct{}{}:
	default:
	}
	select {
	case <-time.After(s.delay):
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
	return s.Store.Search(ctx, q, after)
}

func get(t *testing.T, url string) (int, string, http.Header) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func grpcHealth(t *testing.T, addr, service string) healthpb.HealthCheckResponse_ServingStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, addr, grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: service})
	if err != nil {
		t.Fatal(err)
	}
	return r.GetStatus()
}

func TestHealthEndpoints(t *testing.T) {
	var storeDown atomic.Bool
	ready := func(ctx context.Context) error {
		if storeDown.Load() {
			return errors.New("down")
		}
		return nil
	}
	a, err := app.StartWith(service.New(seedgen.NewStore(30)), app.Options{HTTPAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0", Timeout: time.Second, Ready: ready})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		a.Shutdown(ctx)
	}()
	base := "http://" + a.HTTPAddr()
	if code, body, h := get(t, base+app.LivezPath); code != 200 || body != "ok\n" || h.Get(restconv.HeaderRequestID) != "" {
		t.Fatalf("livez: %d %q", code, body)
	}
	if code, _, _ := get(t, base+app.ReadyzPath); code != 200 {
		t.Fatalf("readyz: %d", code)
	}
	// Контракт /v1 не изменился: request-id на месте.
	if code, _, h := get(t, base+"/v1/categories"); code != 200 || h.Get(restconv.HeaderRequestID) == "" {
		t.Fatalf("/v1/categories: %d", code)
	}
	if st := grpcHealth(t, a.GRPCAddr(), "catalog.v1.CatalogService"); st != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("grpc health: %v", st)
	}
	storeDown.Store(true)
	if code, _, _ := get(t, base+app.ReadyzPath); code != 503 {
		t.Fatalf("readyz при недоступном хранилище: %d", code)
	}
	if code, _, _ := get(t, base+app.LivezPath); code != 200 {
		t.Fatalf("livez не должен зависеть от хранилища: %d", code)
	}
}

// Последовательность SIGTERM на уровне app: readiness → 503 сразу, запросы
// обслуживаются во время паузы, начатый запрос доходит до конца, затем остановка.
func TestGracefulStopDrainsInFlight(t *testing.T) {
	store := &slowStore{Store: seedgen.NewStore(30), delay: 600 * time.Millisecond, started: make(chan struct{}, 1)}
	a, err := app.StartWith(service.New(store), app.Options{HTTPAddr: "127.0.0.1:0", GRPCAddr: "127.0.0.1:0", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + a.HTTPAddr()

	inflight := make(chan error, 1)
	go func() {
		resp, err := http.Get(base + "/v1/search?sort=newest&limit=5")
		if err == nil {
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 {
				err = errors.New(resp.Status)
			}
		}
		inflight <- err
	}()
	<-store.started

	stopped := make(chan struct{})
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		a.GracefulStop(ctx, 300*time.Millisecond)
		close(stopped)
	}()
	deadline := time.Now().Add(time.Second)
	for !a.Draining() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if code, body, _ := get(t, base+app.ReadyzPath); code != 503 {
		t.Fatalf("readyz во время завершения: %d %q", code, body)
	}
	if code, _, _ := get(t, base+app.LivezPath); code != 200 {
		t.Fatalf("livez во время паузы: %d", code)
	}
	if st := grpcHealth(t, a.GRPCAddr(), ""); st != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("grpc health во время завершения: %v", st)
	}
	if err := <-inflight; err != nil {
		t.Fatalf("начатый запрос не завершился: %v", err)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("GracefulStop не завершился")
	}
	for i := 0; i < 2; i++ {
		if err := <-a.Errors(); err != nil {
			t.Fatalf("serve: %v", err)
		}
	}
	if _, err := http.Get(base + app.LivezPath); err == nil {
		t.Fatal("после остановки HTTP ещё принимает соединения")
	}
}
