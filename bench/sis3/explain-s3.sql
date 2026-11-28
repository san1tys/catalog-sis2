-- S3 (outbox): EXPLAIN (ANALYZE, BUFFERS) для запросов профиля outbox. Один и тот же файл для plain и part (таблица outbox_events).
-- Запросы — те же формы, что выполняет cmd/outboxbench. Модифицирующие запросы идут внутри транзакции с ROLLBACK.
\set QUIET on
SET TimeZone = 'UTC';
SELECT v::timestamptz AS cutoff FROM s3_meta WHERE k = 'cutoff' \gset
SELECT v::timestamptz AS anchor FROM s3_meta WHERE k = 'anchor' \gset
SELECT (:'anchor'::timestamptz - interval '2 days')::text AS w_from \gset
SELECT (:'anchor'::timestamptz - interval '2 days' + interval '5 minutes')::text AS w_to \gset
SELECT (:'cutoff'::timestamptz - interval '4 days')::text AS old_from \gset
\set QUIET off

\echo '=== CLAIM: SELECT ... WHERE processed_at IS NULL AND attempts < 5 ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED (ROLLBACK) ==='
BEGIN;
EXPLAIN (ANALYZE, BUFFERS) SELECT id FROM outbox_events WHERE processed_at IS NULL AND attempts < 5 ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED;
ROLLBACK;

\echo '=== MARK: UPDATE processed_at по 100 id из claim (ROLLBACK) ==='
BEGIN;
EXPLAIN (ANALYZE, BUFFERS) UPDATE outbox_events SET processed_at = now(), attempts = attempts + 1
 WHERE id = ANY(ARRAY(SELECT id FROM outbox_events WHERE processed_at IS NULL AND attempts < 5 ORDER BY id LIMIT 100));
ROLLBACK;

\echo '=== READ by aggregate_id=12345 (ORDER BY id DESC LIMIT 50) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, event_type, created_at, processed_at FROM outbox_events WHERE aggregate_id = 12345 ORDER BY id DESC LIMIT 50;

\echo '=== READ окно по created_at, 5 минут, 2 суток назад (pruning до одной партиции) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, aggregate_id, event_type, created_at FROM outbox_events WHERE created_at >= :'w_from' AND created_at < :'w_to' ORDER BY created_at LIMIT 200;

\echo '=== READ окно по created_at, 5 минут, в старом дне (до порога очистки) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, aggregate_id, event_type, created_at FROM outbox_events WHERE created_at >= :'old_from' AND created_at < (:'old_from'::timestamptz + interval '5 minutes') ORDER BY created_at LIMIT 200;

\echo '=== INSERT одной строки (ROLLBACK) ==='
BEGIN;
EXPLAIN (ANALYZE, BUFFERS) INSERT INTO outbox_events (aggregate_id, event_type, payload, created_at, attempts)
 VALUES (777, 'product.created', '{"v":1,"explain":true}'::jsonb, now(), 0) RETURNING id;
ROLLBACK;

\echo '=== DELETE очистки: один батч 10000 обработанных старше порога (ROLLBACK) ==='
BEGIN;
EXPLAIN (ANALYZE, BUFFERS) DELETE FROM outbox_events WHERE id IN (
  SELECT id FROM outbox_events WHERE id > 0 AND created_at < :'cutoff' AND processed_at IS NOT NULL ORDER BY id LIMIT 10000) RETURNING id;
ROLLBACK;
