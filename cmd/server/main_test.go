package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/adilbek/catalog-sis2/internal/domain"
)

// buildServer собирает бинарник сервера во временный каталог.
func buildServer(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("сборка бинарника пропущена в -short")
	}
	bin := filepath.Join(t.TempDir(), "server")
	out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// cleanEnv — окружение без настроек сервера, чтобы тест не зависел от машины.
func cleanEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "CATALOG_") {
			env = append(env, kv)
		}
	}
	return env
}

type proc struct {
	cmd    *exec.Cmd
	mu     sync.Mutex
	stderr bytes.Buffer
	addr   string
	exited chan error
}

func (p *proc) logs() string { p.mu.Lock(); defer p.mu.Unlock(); return p.stderr.String() }

type lockedWriter struct{ p *proc }

func (w lockedWriter) Write(b []byte) (int, error) {
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	return w.p.stderr.Write(b)
}

func startServer(t *testing.T, bin string, env []string, args ...string) *proc {
	t.Helper()
	p := &proc{cmd: exec.Command(bin, append([]string{"-http-addr", "127.0.0.1:0", "-grpc-addr", "127.0.0.1:0", "-products", "50"}, args...)...), exited: make(chan error, 1)}
	p.cmd.Env = append(cleanEnv(), env...)
	p.cmd.Stderr = lockedWriter{p}
	stdout, err := p.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.cmd.Process.Kill() })
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = p.cmd.Wait()
		t.Fatalf("сервер не стартовал: %v\n%s", err, p.logs())
	}
	go func() { _, _ = io.Copy(io.Discard, stdout); p.exited <- p.cmd.Wait() }()
	_, rest, ok := strings.Cut(line, "REST http://")
	if !ok {
		t.Fatalf("нет адреса в %q", line)
	}
	p.addr, _, _ = strings.Cut(rest, ",")
	return p
}

func status(url string) int {
	resp, err := http.Get(url)
	if err != nil {
		return -1
	}
	resp.Body.Close()
	return resp.StatusCode
}

// SIGTERM процессу: /readyz сразу 503, начатый запрос (тело ещё досылается)
// завершается успешно, процесс выходит с кодом 0. Ключ курсоров не попадает в лог.
func TestSIGTERMGracefulShutdown(t *testing.T) {
	bin := buildServer(t)
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	p := startServer(t, bin, []string{"CATALOG_CURSOR_KEY=" + key}, "-shutdown-delay", "700ms", "-shutdown-timeout", "5s", "-timeout", "5s")
	base := "http://" + p.addr
	if c := status(base + "/livez"); c != 200 {
		t.Fatalf("livez: %d", c)
	}
	if c := status(base + "/readyz"); c != 200 {
		t.Fatalf("readyz: %d", c)
	}

	body, _ := json.Marshal(domain.ProductInput{CategoryID: 2, BrandID: 1, Title: "sigterm in-flight", PriceMinor: 100, Currency: "KZT", InStock: true})
	conn, err := net.Dial("tcp", p.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	half := len(body) / 2
	fmt.Fprintf(conn, "POST /v1/admin/products HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nX-Actor-Id: test\r\nIdempotency-Key: sigterm-test-1\r\nContent-Length: %d\r\n\r\n", len(body))
	_, _ = conn.Write(body[:half])
	time.Sleep(100 * time.Millisecond) // сервер принял заголовки: запрос «в полёте»

	sent := time.Now()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	got503 := false
	for time.Since(sent) < 600*time.Millisecond {
		if status(base+"/readyz") == 503 {
			got503 = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !got503 {
		t.Fatalf("readyz не перешёл в 503 после SIGTERM\n%s", p.logs())
	}
	if c := status(base + "/v1/categories"); c != 200 {
		t.Fatalf("во время паузы запросы должны обслуживаться: %d", c)
	}
	_, _ = conn.Write(body[half:])
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("начатый запрос оборван: %v\n%s", err, p.logs())
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("начатый запрос: %s", resp.Status)
	}
	select {
	case err := <-p.exited:
		if err != nil {
			t.Fatalf("код выхода: %v\n%s", err, p.logs())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("процесс не завершился")
	}
	if el := time.Since(sent); el < 700*time.Millisecond {
		t.Fatalf("процесс вышел раньше shutdown-delay: %s", el)
	}
	logs := p.logs()
	if strings.Contains(logs, key) {
		t.Fatal("ключ курсоров попал в лог")
	}
	for _, want := range []string{"cursor key: из $CATALOG_CURSOR_KEY", "shutdown: сигнал получен", "shutdown: транспорты остановлены"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("в логе нет %q:\n%s", want, logs)
		}
	}
}

// Без настроек — прежний режим с предупреждением; битый ключ — понятная ошибка без значения ключа.
func TestCursorKeyConfig(t *testing.T) {
	bin := buildServer(t)
	p := startServer(t, bin, nil)
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	if err := <-p.exited; err != nil {
		t.Fatalf("exit: %v", err)
	}
	if !strings.Contains(p.logs(), "курсоры поиска не переносимы") {
		t.Fatalf("нет предупреждения о случайном ключе:\n%s", p.logs())
	}

	short := base64.StdEncoding.EncodeToString([]byte("too-short-key"))
	file := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(file, []byte(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		env, args []string
		want      string
	}{
		{env: []string{"CATALOG_CURSOR_KEY=" + short}, want: "нужно не меньше 32"},
		{env: []string{"CATALOG_CURSOR_KEY=%%%"}, want: "не base64"},
		{env: []string{"CATALOG_CURSOR_KEY="}, want: "пустое значение"},
		{args: []string{"-cursor-key-file", filepath.Join(t.TempDir(), "missing")}, want: "cursor key file"},
	} {
		cmd := exec.Command(bin, append([]string{"-http-addr", "127.0.0.1:0", "-grpc-addr", "127.0.0.1:0"}, tc.args...)...)
		cmd.Env = append(cleanEnv(), tc.env...)
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		if !errors.As(err, &ee) || !strings.Contains(string(out), tc.want) || strings.Contains(string(out), short) {
			t.Fatalf("%v %v: err=%v out=%s", tc.env, tc.args, err, out)
		}
	}
	// Ключ из файла (смонтированный Secret) имеет приоритет над окружением.
	p = startServer(t, bin, []string{"CATALOG_CURSOR_KEY=" + short}, "-cursor-key-file", file)
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	if err := <-p.exited; err != nil {
		t.Fatalf("exit: %v\n%s", err, p.logs())
	}
	if !strings.Contains(p.logs(), "cursor key: из файла") {
		t.Fatalf("ключ из файла не применён:\n%s", p.logs())
	}
}
