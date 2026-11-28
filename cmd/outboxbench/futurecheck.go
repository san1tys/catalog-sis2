package main

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

var partRe = regexp.MustCompile(`outbox_events_p\d{8}`)

// planPartitions — множество партиций, упомянутых в тексте плана.
func planPartitions(plan string) []string {
	seen := map[string]bool{}
	for _, m := range partRe.FindAllString(plan, -1) {
		seen[m] = true
	}
	var out []string
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

const futureInsertSQL = `INSERT INTO outbox_events (aggregate_id, event_type, payload, created_at, attempts)
 VALUES (999999, 'futurecheck', '{"futurecheck":true}'::jsonb, $1, 0) RETURNING id, tableoid::regclass::text`

// cmdFuturecheck проверяет поведение вставки за пределом диапазона готовых партиций. Все тестовые строки откатываются.
// Код возврата 1, если хотя бы один шаг не прошёл.
func cmdFuturecheck(args []string) (int, error) {
	ctx := context.Background()
	c, err := connectDB(ctx, "OUTBOX_PG_DSN", "")
	if err != nil {
		return 1, err
	}
	defer c.Close(ctx)
	l, variant, _, err := loadLayout(ctx, c)
	if err != nil {
		return 1, err
	}
	if part, err := isPartitioned(ctx, c); err != nil || !part {
		return 1, fmt.Errorf("futurecheck нужна база variant=part (variant=%q): %v", variant, err)
	}
	fail := false
	step := func(ok bool, format string, a ...any) {
		st := "PASS"
		if !ok {
			st, fail = "FAIL", true
		}
		fmt.Printf("[%s] %s\n", st, fmt.Sprintf(format, a...))
	}

	before, err := computeChecksum(ctx, c, l.Cutoff)
	if err != nil {
		return 1, err
	}
	fmt.Printf("checksum до: %s\n", before.Line())

	var lastName string
	if err = c.QueryRow(ctx, `SELECT max(c.relname) FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid WHERE i.inhparent='public.outbox_events'::regclass`).Scan(&lastName); err != nil {
		return 1, err
	}
	lastDay, err := time.Parse("20060102", strings.TrimPrefix(lastName, "outbox_events_p"))
	if err != nil {
		return 1, fmt.Errorf("имя последней партиции %q: %w", lastName, err)
	}
	testTS := lastDay.AddDate(0, 0, 2).Add(12 * time.Hour)
	newName, newFrom, newTo := DayBounds(testTS)
	fmt.Printf("последняя существующая партиция: %s; тестовый created_at=%s (последняя + 2 суток); ожидаемая партиция: %s [%s, %s)\n",
		lastName, testTS.Format(time.RFC3339), newName, newFrom.Format(time.RFC3339), newTo.Format(time.RFC3339))

	// (a) без maintain вставка падает.
	tx, err := c.Begin(ctx)
	if err != nil {
		return 1, err
	}
	var id int64
	var tbl string
	errA := tx.QueryRow(ctx, futureInsertSQL, testTS).Scan(&id, &tbl)
	tx.Rollback(ctx)
	var pe *pgconn.PgError
	okA := errors.As(errA, &pe) && pe.Code == "23514" && strings.Contains(pe.Message, "no partition of relation")
	if pe != nil {
		step(okA, "(a) INSERT без maintain отклонён: SQLSTATE %s, %q", pe.Code, pe.Message)
	} else {
		step(false, "(a) INSERT без maintain должен падать, а вернул err=%v", errA)
	}

	// (b) maintain с запасом, достаточным для покрытия тестовой даты.
	today := time.Now().UTC().Truncate(24 * time.Hour)
	ahead := int(newFrom.Sub(today)/(24*time.Hour)) + 1
	if ahead < 0 {
		ahead = 0
	}
	created, err := ensurePartitions(ctx, c, ahead)
	if err != nil {
		return 1, err
	}
	fmt.Printf("maintain ahead=%d создал %d партиций: %s\n", ahead, len(created), strings.Join(created, " "))
	has := false
	for _, n := range created {
		has = has || n == newName
	}
	step(has, "(b1) maintain создал партицию %s", newName)

	tx, err = c.Begin(ctx)
	if err != nil {
		return 1, err
	}
	if err = tx.QueryRow(ctx, futureInsertSQL, testTS).Scan(&id, &tbl); err != nil {
		tx.Rollback(ctx)
		step(false, "(b2) INSERT после maintain: %v", redact(err.Error()))
	} else {
		step(tbl == newName, "(b2) INSERT после maintain прошёл, id=%d, tableoid=%s (ожидалось %s)", id, tbl, newName)
		// (d) EXPLAIN запроса по новой дате затрагивает ровно одну партицию (строка видна внутри транзакции).
		q := fmt.Sprintf(`EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT id, aggregate_id, event_type, created_at FROM outbox_events WHERE created_at >= '%s' AND created_at < '%s'`,
			newFrom.Format("2006-01-02 15:04:05+00"), newTo.Format("2006-01-02 15:04:05+00"))
		rows, qerr := tx.Query(ctx, q)
		var sb strings.Builder
		if qerr == nil {
			for rows.Next() {
				var line string
				rows.Scan(&line)
				sb.WriteString(line + "\n")
			}
			rows.Close()
		}
		plan := sb.String()
		fmt.Printf("---- EXPLAIN (ANALYZE, BUFFERS, COSTS OFF), фильтр по новой дате ----\n%s----\n", plan)
		parts := planPartitions(plan)
		step(qerr == nil && len(parts) == 1 && parts[0] == newName, "(d) EXPLAIN затрагивает ровно одну партицию: %v", parts)
		tx.Rollback(ctx)
	}

	// (c) повторный maintain идемпотентен.
	again, err := ensurePartitions(ctx, c, ahead)
	if err != nil {
		return 1, err
	}
	step(len(again) == 0, "(c) повторный maintain ahead=%d создал %d партиций", ahead, len(again))

	// (e) данные не изменились.
	after, err := computeChecksum(ctx, c, l.Cutoff)
	if err != nil {
		return 1, err
	}
	fmt.Printf("checksum после: %s\n", after.Line())
	step(before.Line() == after.Line(), "(e) checksum данных не изменился (тестовые строки откатены)")
	var cnt int64
	if err = c.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE event_type='futurecheck'`).Scan(&cnt); err != nil {
		return 1, err
	}
	step(cnt == 0, "(e) тестовых строк не осталось (%d)", cnt)

	fmt.Printf("futurecheck: %s\n", map[bool]string{true: "FAIL", false: "PASS"}[fail])
	if fail {
		return 1, nil
	}
	return 0, nil
}
