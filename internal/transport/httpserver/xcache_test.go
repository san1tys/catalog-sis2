package httpserver_test

import (
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/adilbek/catalog-sis2/internal/cache/cachetest"
	"github.com/adilbek/catalog-sis2/internal/seedgen"
	"github.com/adilbek/catalog-sis2/internal/service"
	"github.com/adilbek/catalog-sis2/internal/transport/httpserver"
)

func do(t *testing.T, method, url string, hdr map[string]string, body string) *http.Response {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rd)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp
}

func expect(t *testing.T, resp *http.Response, status int, xcache string) {
	t.Helper()
	if resp.StatusCode != status {
		t.Fatalf("%s %s: статус %d, ожидался %d", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, status)
	}
	got, present := resp.Header.Get(cache.HeaderXCache), len(resp.Header.Values(cache.HeaderXCache)) > 0
	if xcache == "" && present {
		t.Fatalf("%s: X-Cache не ожидался, получено %q", resp.Request.URL.Path, got)
	}
	if got != xcache {
		t.Fatalf("%s: X-Cache %q, ожидался %q", resp.Request.URL.Path, got, xcache)
	}
}

func TestXCacheHeader(t *testing.T) {
	svc := service.New(seedgen.NewStore(20))
	svc.SetCache(cache.New(cachetest.NewBackend(), cache.Options{Logger: log.New(io.Discard, "", 0)}))
	srv := httptest.NewServer(httpserver.New(svc, time.Second))
	defer srv.Close()
	u := srv.URL

	expect(t, do(t, "GET", u+"/v1/products/3", nil, ""), 200, "miss")
	r := do(t, "GET", u+"/v1/products/3", nil, "")
	expect(t, r, 200, "hit")
	if r.Header.Get("ETag") != `"1"` {
		t.Fatalf("ETag из кэша: %q", r.Header.Get("ETag"))
	}
	expect(t, do(t, "GET", u+"/v1/products/3", map[string]string{"If-None-Match": `"1"`}, ""), 304, "hit")
	expect(t, do(t, "GET", u+"/v1/admin/products/3", nil, ""), 200, "")
	expect(t, do(t, "GET", u+"/v1/products/0", nil, ""), 400, "")

	expect(t, do(t, "PATCH", u+"/v1/admin/products/3", map[string]string{"If-Match": `"1"`, "Content-Type": "application/json"}, `{"price_minor":777}`), 200, "")
	r = do(t, "GET", u+"/v1/products/3", nil, "")
	expect(t, r, 200, "miss")
	if r.Header.Get("ETag") != `"2"` {
		t.Fatalf("после PATCH ETag %q, ожидался \"2\"", r.Header.Get("ETag"))
	}
	expect(t, do(t, "GET", u+"/v1/products/3", nil, ""), 200, "hit")

	expect(t, do(t, "DELETE", u+"/v1/admin/products/3", map[string]string{"If-Match": `"2"`}, ""), 204, "")
	expect(t, do(t, "GET", u+"/v1/products/3", nil, ""), 404, "miss")
	expect(t, do(t, "GET", u+"/v1/admin/products/3", nil, ""), 200, "")
}

func TestXCacheBypassWhenDisabledOrDown(t *testing.T) {
	srv := httptest.NewServer(httpserver.New(service.New(seedgen.NewStore(5)), time.Second))
	defer srv.Close()
	expect(t, do(t, "GET", srv.URL+"/v1/products/2", nil, ""), 200, "bypass")
	expect(t, do(t, "GET", srv.URL+"/v1/products/99", nil, ""), 404, "bypass")

	svc := service.New(seedgen.NewStore(5))
	svc.SetCache(cache.New(cache.NewRedis(cache.RedisConfig{Addr: cachetest.ClosedAddr(t)}), cache.Options{Logger: log.New(io.Discard, "", 0)}))
	down := httptest.NewServer(httpserver.New(svc, time.Second))
	defer down.Close()
	for i := 0; i < 3; i++ {
		expect(t, do(t, "GET", down.URL+"/v1/products/2", nil, ""), 200, "bypass")
	}
}
