package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDiagClassifyAndSanitize(t *testing.T) {
	addr := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.EADDRNOTAVAIL)}
	if got := classify(fmt.Errorf("failed to connect: %w", addr)); !strings.HasPrefix(got, "cannot_assign_address") {
		t.Fatalf("class=%s", got)
	}
	if got := classify(context.DeadlineExceeded); got != "deadline_exceeded" {
		t.Fatalf("class=%s", got)
	}
	if got := classify(errors.New("boom")); got != "other" {
		t.Fatalf("class=%s", got)
	}

	var buf bytes.Buffer
	d := &Diag{w: &buf, secrets: []string{"s3cr3tpw"}, classes: map[string]int64{}, sites: map[string]int64{}}
	d.record(errors.New("dial postgres://u:s3cr3tpw@h:5432/db failed password=s3cr3tpw host=h"), "connect", 503)
	out := buf.String() + d.Summary()
	if strings.Contains(out, "s3cr3tpw") {
		t.Fatalf("пароль просочился: %s", out)
	}
	if !strings.Contains(out, "n503=1") {
		t.Fatalf("нет счётчика: %s", out)
	}
}

// Включённая диагностика не меняет результат mapErr и не падает без пула.
func TestDiagEnableStop(t *testing.T) {
	s, err := New(Config{DSN: "postgres://u:pw@127.0.0.1:1/db?sslmode=disable", ConnectTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	stop := s.EnableDiag(&buf, time.Hour, "pw")
	if err := s.Ping(context.Background()); err == nil {
		t.Fatal("ожидалась ошибка подключения")
	}
	stop()
	if !strings.Contains(buf.String(), "connection_refused") || strings.Contains(buf.String(), "pw@") {
		t.Fatalf("неожиданный вывод: %s", buf.String())
	}
}
