package main

import (
	"context"
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Сопровождение дневных партиций outbox_events (variant=part).
//
// Функция outbox_ensure_partitions создаёт недостающие дневные партиции на окно [from_day, from_day+ahead_days] (UTC).
// Она идемпотентна (CREATE TABLE IF NOT EXISTS) и возвращает имена только что созданных партиций.
// DEFAULT-партиции намеренно нет: строки с неожиданным created_at попадали бы в неё молча, а CREATE/ATTACH новой
// партиции потребовал бы проверить DEFAULT на пересекающиеся строки (с блокировкой и полным сканированием DEFAULT).
// Без DEFAULT вставка за пределом диапазона падает громко (SQLSTATE 23514), а партиции создаёт maintain заранее.
const ensureFuncSQL = `
CREATE OR REPLACE FUNCTION outbox_ensure_partitions(ahead_days int, from_day date DEFAULT (now() AT TIME ZONE 'UTC')::date)
RETURNS SETOF text LANGUAGE plpgsql AS $fn$
DECLARE
  d date;
  pname text;
BEGIN
  IF ahead_days < 0 THEN RAISE EXCEPTION 'ahead_days must be >= 0'; END IF;
  FOR d IN SELECT g::date FROM generate_series(from_day, from_day + ahead_days, interval '1 day') g LOOP
    pname := 'outbox_events_p' || to_char(d, 'YYYYMMDD');
    IF to_regclass(format('public.%I', pname)) IS NULL THEN
      EXECUTE format('CREATE TABLE public.%I PARTITION OF public.outbox_events FOR VALUES FROM (%L) TO (%L)',
        pname, to_char(d, 'YYYY-MM-DD') || ' 00:00:00+00', to_char(d + 1, 'YYYY-MM-DD') || ' 00:00:00+00');
      RETURN NEXT pname;
    END IF;
  END LOOP;
END
$fn$`

// DayBounds — имя и границы [From, To) дневной партиции UTC для момента t.
func DayBounds(t time.Time) (name string, from, to time.Time) {
	from = t.UTC().Truncate(24 * time.Hour)
	return PartitionName(from), from, from.AddDate(0, 0, 1)
}

// DaysAhead — дни from..from+ahead включительно (UTC), для которых функция создаёт партиции.
func DaysAhead(from time.Time, ahead int) []time.Time {
	var out []time.Time
	d := from.UTC().Truncate(24 * time.Hour)
	for i := 0; i <= ahead; i++ {
		out = append(out, d.AddDate(0, 0, i))
	}
	return out
}

// isPartitioned сообщает, партиционирована ли outbox_events (для plain maintain — no-op).
func isPartitioned(ctx context.Context, c *pgx.Conn) (bool, error) {
	var ok bool
	err := c.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_partitioned_table WHERE partrelid = to_regclass('public.outbox_events'))`).Scan(&ok)
	return ok, err
}

// ensurePartitions вызывает SQL-функцию; возвращает имена созданных партиций.
func ensurePartitions(ctx context.Context, c *pgx.Conn, ahead int) ([]string, error) {
	rows, err := c.Query(ctx, `SELECT * FROM outbox_ensure_partitions($1)`, ahead)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func cmdMaintain(args []string) error {
	fs := flag.NewFlagSet("maintain", flag.ExitOnError)
	ahead := fs.Int("ahead", 7, "создать партиции на сегодня .. сегодня+N суток (UTC)")
	every := fs.Duration("every", 0, "интервал повтора; 0 — один раз")
	fs.Parse(args)
	ctx := context.Background()
	c, err := connectDB(ctx, "OUTBOX_PG_DSN", "")
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	for {
		part, err := isPartitioned(ctx, c)
		if err != nil {
			return err
		}
		if !part {
			fmt.Println("maintain: outbox_events не партиционирована (plain), партиций создавать не нужно (no-op)")
		} else {
			created, err := ensurePartitions(ctx, c, *ahead)
			if err != nil {
				return err
			}
			fmt.Printf("maintain: ahead=%d создано партиций=%d [%s]\n", *ahead, len(created), strings.Join(created, " "))
		}
		if *every <= 0 {
			return nil
		}
		time.Sleep(*every)
	}
}
