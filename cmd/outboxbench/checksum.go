package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// rowText — каноническое текстовое представление строки (не зависит от TimeZone сессии).
const rowText = `id::text||'|'||aggregate_id::text||'|'||event_type||'|'||(extract(epoch from created_at)*1000000)::bigint::text||'|'||coalesce((extract(epoch from processed_at)*1000000)::bigint::text,'')||'|'||attempts::text||'|'||payload::text`

const checksumSQL = `
SELECT count(*),
  count(*) FILTER (WHERE processed_at IS NULL),
  count(*) FILTER (WHERE processed_at IS NULL AND created_at < $1),
  count(*) FILTER (WHERE processed_at IS NOT NULL AND created_at < $1),
  count(*) FILTER (WHERE processed_at IS NOT NULL AND created_at >= $1),
  md5(coalesce(string_agg(r, '' ORDER BY id),'')),
  md5(coalesce(string_agg(r, '' ORDER BY id) FILTER (WHERE processed_at IS NULL),'')),
  md5(coalesce(string_agg(r, '' ORDER BY id) FILTER (WHERE processed_at IS NULL AND created_at < $1),''))
FROM (SELECT id, processed_at, created_at, ` + rowText + ` AS r FROM outbox_events) t`

// Checksum — сводка данных outbox_events.
type Checksum struct {
	Snapshot
	MD5All string
}

func computeChecksum(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, cutoff time.Time) (Checksum, error) {
	var c Checksum
	err := q.QueryRow(ctx, checksumSQL, cutoff).Scan(&c.TotalRows, &c.PendingAll, &c.PendingOld, &c.ProcessedOld, &c.ProcessedNotOld,
		&c.MD5All, &c.PendingAllMD5, &c.PendingOldMD5)
	return c, err
}

func (c Checksum) Line() string {
	return fmt.Sprintf("%d|%d|%d|%d|%d|%s|%s|%s", c.TotalRows, c.PendingAll, c.PendingOld, c.ProcessedOld, c.ProcessedNotOld, c.MD5All, c.PendingAllMD5, c.PendingOldMD5)
}

func cmdChecksum(args []string) error {
	fs := flag.NewFlagSet("checksum", flag.ExitOnError)
	db := fs.String("db", "", "имя базы (по умолчанию из OUTBOX_PG_DSN)")
	fs.Parse(args)
	ctx := context.Background()
	c, err := connectDB(ctx, "OUTBOX_PG_DSN", *db)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	l, _, _, err := loadLayout(ctx, c)
	if err != nil {
		return err
	}
	ck, err := computeChecksum(ctx, c, l.Cutoff)
	if err != nil {
		return err
	}
	fmt.Println(ck.Line())
	return nil
}
