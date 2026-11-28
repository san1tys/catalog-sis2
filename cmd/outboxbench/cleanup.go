package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
)

// PartResult — результат очистки одной партиции (variant=part).
type PartResult struct {
	Partition string  `json:"partition"`
	Path      string  `json:"path"` // drop | delete | empty
	Rows      int64   `json:"rows_removed"`
	Seconds   float64 `json:"seconds"`
	Batches   int     `json:"batches,omitempty"`
}

// CleanupResult — всё, что пишется в cleanup.json.
type CleanupResult struct {
	Variant             string       `json:"variant"`
	Cutoff              string       `json:"cutoff"`
	BatchSize           int          `json:"delete_batch_size"`
	Before              Checksum     `json:"before"`
	After               Checksum     `json:"after"`
	CleanupSeconds      float64      `json:"cleanup_seconds"`
	DeletedRows         int64        `json:"deleted_rows"`
	DeleteSeconds       float64      `json:"delete_seconds"`
	DropSeconds         float64      `json:"detach_drop_seconds"`
	DroppedPartitions   int          `json:"dropped_partitions"`
	DeletedPartitions   int          `json:"partitions_cleaned_by_delete"`
	Parts               []PartResult `json:"partitions,omitempty"`
	SizeBefore          int64        `json:"total_bytes_before"`
	SizeAfterCleanup    int64        `json:"total_bytes_after_cleanup"`
	SizeAfterVacuum     int64        `json:"total_bytes_after_vacuum"`
	DeadTupAfterCleanup int64        `json:"n_dead_tup_after_cleanup"`
	LiveTupAfterCleanup int64        `json:"n_live_tup_after_cleanup"`
	DeadTupAfterVacuum  int64        `json:"n_dead_tup_after_vacuum"`
	VacuumSeconds       float64      `json:"vacuum_seconds"`
	AutovacuumSeen      int64        `json:"autovacuum_count_total"`
	PartitionsBefore    int          `json:"tables_before"`
	PartitionsAfter     int          `json:"tables_after"`
	ExpectedPendingOld  int64        `json:"expected_pending_old_from_seed"`
	Violations          []string     `json:"violations"`
	Result              string       `json:"result"`
}

const deleteBatchSQL = `DELETE FROM %s WHERE id IN (
  SELECT id FROM %s WHERE id > $1 AND created_at < $2 AND processed_at IS NOT NULL ORDER BY id LIMIT $3) RETURNING id`

// deleteProcessedOld удаляет обработанные строки старше порога батчами по keyset (по id). Возвращает число строк и батчей.
func deleteProcessedOld(ctx context.Context, c *pgx.Conn, table string, cutoff time.Time, batch int) (int64, int, error) {
	var total int64
	var last int64
	batches := 0
	q := fmt.Sprintf(deleteBatchSQL, table, table)
	for {
		rows, err := c.Query(ctx, q, last, cutoff, batch)
		if err != nil {
			return total, batches, err
		}
		n := 0
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return total, batches, err
			}
			if id > last {
				last = id
			}
			n++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return total, batches, err
		}
		if n == 0 {
			return total, batches, nil
		}
		total += int64(n)
		batches++
	}
}

func tableStats(ctx context.Context, c *pgx.Conn) (size, dead, live, autovac int64, tables int, err error) {
	err = c.QueryRow(ctx, `SELECT coalesce(sum(pg_total_relation_size(c.oid)),0)::bigint, count(*) FROM pg_class c WHERE `+tableFilter).Scan(&size, &tables)
	if err != nil {
		return
	}
	err = c.QueryRow(ctx, `SELECT coalesce(sum(n_dead_tup),0)::bigint, coalesce(sum(n_live_tup),0)::bigint, coalesce(sum(autovacuum_count),0)::bigint
	  FROM pg_stat_user_tables c WHERE relname = 'outbox_events' OR relname LIKE 'outbox\_events\_p%'`).Scan(&dead, &live, &autovac)
	return
}

func cmdCleanup(args []string) (int, error) {
	fs := flag.NewFlagSet("cleanup", flag.ExitOnError)
	out := fs.String("out", "", "каталог результата")
	batch := fs.Int("batch", 10000, "размер батча DELETE")
	fs.Parse(args)
	if *out == "" {
		return 2, fmt.Errorf("нужен -out")
	}
	ctx := context.Background()
	c, err := connectDB(ctx, "OUTBOX_PG_DSN", "")
	if err != nil {
		return 1, err
	}
	defer c.Close(ctx)
	l, variant, expected, err := loadLayout(ctx, c)
	if err != nil {
		return 1, err
	}
	res := CleanupResult{Variant: variant, Cutoff: l.Cutoff.Format(time.RFC3339), BatchSize: *batch, ExpectedPendingOld: expected}

	// Снимок «до» и CHECKPOINT (не входят во время очистки: у обоих вариантов одинаково).
	if res.Before, err = computeChecksum(ctx, c, l.Cutoff); err != nil {
		return 1, err
	}
	if _, err = c.Exec(ctx, `CHECKPOINT`); err != nil {
		return 1, err
	}
	res.SizeBefore, _, _, _, res.PartitionsBefore, err = tableStats(ctx, c)
	if err != nil {
		return 1, err
	}
	fmt.Printf("до очистки: всего=%d недоставленных=%d (старше порога %d) обработанных старше порога=%d размер=%d байт\n",
		res.Before.TotalRows, res.Before.PendingAll, res.Before.PendingOld, res.Before.ProcessedOld, res.SizeBefore)

	// ---- очистка (замеряется) ----
	t0 := time.Now()
	switch variant {
	case "plain":
		n, b, err := deleteProcessedOld(ctx, c, "outbox_events", l.Cutoff, *batch)
		if err != nil {
			return 1, err
		}
		res.DeletedRows = n
		res.DeleteSeconds = time.Since(t0).Seconds()
		res.Parts = append(res.Parts, PartResult{Partition: "outbox_events", Path: "delete", Rows: n, Seconds: res.DeleteSeconds, Batches: b})
	case "part":
		for day := l.StartsAt.Truncate(24 * time.Hour); day.Before(l.Cutoff); day = day.AddDate(0, 0, 1) {
			name := PartitionName(day)
			var exists bool
			if err := c.QueryRow(ctx, `SELECT to_regclass('public.'||$1) IS NOT NULL`, name).Scan(&exists); err != nil {
				return 1, err
			}
			if !exists {
				continue
			}
			p0 := time.Now()
			var hasPending bool
			if err := c.QueryRow(ctx, fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM %s WHERE processed_at IS NULL)`, name)).Scan(&hasPending); err != nil {
				return 1, err
			}
			pr := PartResult{Partition: name}
			if !hasPending {
				var rows int64
				if err := c.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, name)).Scan(&rows); err != nil {
					return 1, err
				}
				d0 := time.Now()
				if _, err := c.Exec(ctx, fmt.Sprintf(`ALTER TABLE outbox_events DETACH PARTITION %s`, name)); err != nil {
					return 1, err
				}
				if _, err := c.Exec(ctx, fmt.Sprintf(`DROP TABLE %s`, name)); err != nil {
					return 1, err
				}
				res.DropSeconds += time.Since(d0).Seconds()
				res.DroppedPartitions++
				pr.Path, pr.Rows = "drop", rows
				res.DeletedRows += rows
			} else {
				n, b, err := deleteProcessedOld(ctx, c, name, l.Cutoff, *batch)
				if err != nil {
					return 1, err
				}
				res.DeletedPartitions++
				pr.Path, pr.Rows, pr.Batches = "delete", n, b
				res.DeletedRows += n
				res.DeleteSeconds += time.Since(p0).Seconds()
			}
			pr.Seconds = time.Since(p0).Seconds()
			res.Parts = append(res.Parts, pr)
		}
	default:
		return 1, fmt.Errorf("variant %q", variant)
	}
	res.CleanupSeconds = time.Since(t0).Seconds()
	fmt.Printf("очистка: %.3f с, удалено %d строк (партиций отброшено %d, очищено DELETE %d)\n", res.CleanupSeconds, res.DeletedRows, res.DroppedPartitions, res.DeletedPartitions)

	// ---- размер и мёртвые кортежи сразу после очистки (до VACUUM) ----
	time.Sleep(3 * time.Second) // статистика сбрасывается не чаще раза в секунду
	res.SizeAfterCleanup, res.DeadTupAfterCleanup, res.LiveTupAfterCleanup, res.AutovacuumSeen, res.PartitionsAfter, err = tableStats(ctx, c)
	if err != nil {
		return 1, err
	}
	// ---- VACUUM отдельно, не входит во время очистки ----
	v0 := time.Now()
	if _, err = c.Exec(ctx, `VACUUM outbox_events`); err != nil {
		return 1, err
	}
	res.VacuumSeconds = time.Since(v0).Seconds()
	time.Sleep(3 * time.Second)
	res.SizeAfterVacuum, res.DeadTupAfterVacuum, _, _, _, err = tableStats(ctx, c)
	if err != nil {
		return 1, err
	}

	if res.After, err = computeChecksum(ctx, c, l.Cutoff); err != nil {
		return 1, err
	}
	res.Violations = Verify(res.Before.Snapshot, res.After.Snapshot, res.DeletedRows, expected)
	res.Result = "PASS"
	code := 0
	if len(res.Violations) > 0 {
		res.Result, code = "FAIL", 1
	}
	fmt.Printf("после: всего=%d недоставленных=%d (старше порога %d); размер: после очистки %d, после VACUUM %d; n_dead_tup %d -> %d; VACUUM %.3f с\n",
		res.After.TotalRows, res.After.PendingAll, res.After.PendingOld, res.SizeAfterCleanup, res.SizeAfterVacuum, res.DeadTupAfterCleanup, res.DeadTupAfterVacuum, res.VacuumSeconds)
	fmt.Printf("сохранность недоставленных: %s %v\n", res.Result, res.Violations)

	b, _ := json.MarshalIndent(res, "", "  ")
	if err := os.WriteFile(filepath.Join(*out, "cleanup.json"), b, 0o644); err != nil {
		return 1, err
	}
	return code, nil
}
