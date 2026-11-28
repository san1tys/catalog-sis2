-- S3 (outbox): EXPLAIN (ANALYZE, BUFFERS) одной и той же выборки (события aggregate_id=12345) без фильтра по created_at и с ним,
-- плюс окно по created_at. Разметка '#### Q...' разбирает bench/sis3/s3-explain-partitions.py (какие партиции прочитаны, какие отброшены).
\set QUIET on
SET TimeZone = 'UTC';
SELECT v::timestamptz AS anchor FROM s3_meta WHERE k = 'anchor' \gset
SELECT (date_trunc('day', :'anchor'::timestamptz) - interval '1 day')::text AS d_from \gset
SELECT (date_trunc('day', :'anchor'::timestamptz) + interval '1 day')::text AS d_to \gset
SELECT (:'anchor'::timestamptz - interval '2 days')::text AS w_from \gset
SELECT (:'anchor'::timestamptz - interval '2 days' + interval '5 minutes')::text AS w_to \gset
\set QUIET off
\echo '#### Q1 aggregate_id=12345 БЕЗ фильтра по created_at'
EXPLAIN (ANALYZE, BUFFERS) SELECT id, event_type, created_at, processed_at FROM outbox_events WHERE aggregate_id = 12345 ORDER BY id DESC;
\echo '#### Q2 aggregate_id=12345 С фильтром created_at за вчера и сегодня (UTC)'
EXPLAIN (ANALYZE, BUFFERS) SELECT id, event_type, created_at, processed_at FROM outbox_events WHERE aggregate_id = 12345 AND created_at >= :'d_from' AND created_at < :'d_to' ORDER BY id DESC;
\echo '#### Q3 окно по created_at, 5 минут, 2 суток назад'
EXPLAIN (ANALYZE, BUFFERS) SELECT id, aggregate_id, event_type, created_at FROM outbox_events WHERE created_at >= :'w_from' AND created_at < :'w_to' ORDER BY created_at LIMIT 200;
