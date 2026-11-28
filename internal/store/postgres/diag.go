package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Диагностика причин 503/504 (выключена по умолчанию, поведение Store не меняет).
// Когда mapErr превращает ошибку pgx в 503 (подключение/недоступность) или оставляет
// deadline/cancel (→504), здесь запоминается ИСХОДНАЯ ошибка: класс причины, место
// (connect/acquire/query) и первые N санитизированных текстов. Пароль и DSN из текста вырезаются.

const diagMaxSamples = 20

var activeDiag atomic.Pointer[Diag]

func diagRecord(err error, site string, status int) {
	if d := activeDiag.Load(); d != nil {
		d.record(err, site, status)
	}
}

type Diag struct {
	mu      sync.Mutex
	w       io.Writer
	secrets []string
	classes map[string]int64
	sites   map[string]int64
	n503    int64
	n504    int64
	samples int
	pool    func() string
}

var (
	reURLCreds = regexp.MustCompile(`(?i)(postgres(?:ql)?://[^:/@\s]*):[^@\s]*@`)
	rePassKV   = regexp.MustCompile(`(?i)(password\s*=\s*)('[^']*'|\S+)`)
)

func (d *Diag) sanitize(s string) string {
	for _, sec := range d.secrets {
		if sec != "" {
			s = strings.ReplaceAll(s, sec, "***")
		}
	}
	s = reURLCreds.ReplaceAllString(s, "${1}:***@")
	s = rePassKV.ReplaceAllString(s, "${1}***")
	return s
}

// classify — класс причины по типам ошибки, затем по тексту.
func classify(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		if pe.Code == "53300" {
			return "too_many_clients(53300)"
		}
		return "pg_error_" + pe.Code
	}
	var en syscall.Errno
	if errors.As(err, &en) {
		switch en {
		case syscall.EADDRNOTAVAIL:
			return "cannot_assign_address(EADDRNOTAVAIL)"
		case syscall.ECONNREFUSED:
			return "connection_refused"
		case syscall.ECONNRESET:
			return "connection_reset"
		case syscall.ETIMEDOUT:
			return "tcp_timeout(ETIMEDOUT)"
		case syscall.EMFILE, syscall.ENFILE:
			return "too_many_open_files"
		}
	}
	txt := err.Error()
	switch {
	case strings.Contains(txt, "cannot assign requested address"):
		return "cannot_assign_address(EADDRNOTAVAIL)"
	case strings.Contains(txt, "connection refused"):
		return "connection_refused"
	case strings.Contains(txt, "too many clients"):
		return "too_many_clients(53300)"
	case strings.Contains(txt, "connection reset"):
		return "connection_reset"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return "net_timeout(i/o)"
	}
	var oe *net.OpError
	if errors.As(err, &oe) {
		return "net_other"
	}
	if strings.Contains(txt, "EOF") {
		return "eof"
	}
	return "other"
}

func (d *Diag) record(err error, site string, status int) {
	cls := classify(err)
	d.mu.Lock()
	defer d.mu.Unlock()
	if status == 504 {
		d.n504++
	} else {
		d.n503++
	}
	d.classes[fmt.Sprintf("%d/%s", status, cls)]++
	d.sites[site]++
	if d.samples < diagMaxSamples {
		d.samples++
		fmt.Fprintf(d.w, "diag-sample #%d status=%d site=%s class=%s type=%T err=%q\n", d.samples, status, site, cls, err, d.sanitize(err.Error()))
	}
}

// Summary — одна строка со счётчиками (и статистикой пула, если он включён).
func (d *Diag) Summary() string {
	d.mu.Lock()
	keys := make([]string, 0, len(d.classes))
	for k := range d.classes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, d.classes[k]))
	}
	var sites []string
	for k, v := range d.sites {
		sites = append(sites, fmt.Sprintf("%s=%d", k, v))
	}
	sort.Strings(sites)
	out := fmt.Sprintf("diag-summary: n503=%d n504(deadline/cancel)=%d classes{%s} sites{%s}", d.n503, d.n504, strings.Join(parts, " "), strings.Join(sites, " "))
	pool := d.pool
	d.mu.Unlock()
	if pool != nil {
		out += " " + pool()
	}
	return out
}

// EnableDiag включает диагностику: сводка пишется в w раз в period и при StopDiag.
// secrets — дополнительные строки, которые нужно вырезать из текстов ошибок (DSN, пароль).
func (s *Store) EnableDiag(w io.Writer, period time.Duration, secrets ...string) (stop func()) {
	if w == nil {
		w = os.Stderr
	}
	d := &Diag{w: w, secrets: append([]string{s.cfg.Password}, secrets...), classes: map[string]int64{}, sites: map[string]int64{}}
	if s.pool != nil {
		pool := s.pool
		d.pool = func() string {
			st := pool.Stat()
			return fmt.Sprintf("pool{acquired=%d idle=%d total=%d max=%d acquire_count=%d empty_acquire=%d canceled_acquire=%d acquire_dur_total=%s new_conns=%d lifetime_destroy=%d idle_destroy=%d}",
				st.AcquiredConns(), st.IdleConns(), st.TotalConns(), st.MaxConns(), st.AcquireCount(), st.EmptyAcquireCount(), st.CanceledAcquireCount(), st.AcquireDuration().Round(time.Millisecond), st.NewConnsCount(), st.MaxLifetimeDestroyCount(), st.MaxIdleDestroyCount())
		}
	}
	s.diag = d
	activeDiag.Store(d)
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(period)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				fmt.Fprintln(w, d.Summary())
			case <-done:
				return
			}
		}
	}()
	return func() {
		close(done)
		wg.Wait()
		fmt.Fprintln(w, "final "+d.Summary())
		activeDiag.CompareAndSwap(d, nil)
	}
}
