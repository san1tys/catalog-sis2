-- S3 (outbox), дополнение для variant=part: EXPLAIN (ANALYZE, BUFFERS) того DELETE, который cmd/outboxbench реально выполняет для партиционированной
-- таблицы (внутри одной партиции, keyset по id), в сравнение с DELETE через родителя из explain-s3.sql. Одиночный прогон вне 3 повторов.
\set QUIET on
SET TimeZone = 'UTC';
SELECT v::timestamptz AS cutoff FROM s3_meta WHERE k = 'cutoff' \gset
\set QUIET off
\echo '=== DELETE батч 10000 внутри партиции outbox_events_p20261118 (дневная партиция с недоставленными; ROLLBACK), 1-й и 2-й запуск ==='
BEGIN;
EXPLAIN (ANALYZE, BUFFERS) DELETE FROM outbox_events_p20261118 WHERE id IN (
  SELECT id FROM outbox_events_p20261118 WHERE id > 0 AND created_at < :'cutoff' AND processed_at IS NOT NULL ORDER BY id LIMIT 10000) RETURNING id;
ROLLBACK;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS) DELETE FROM outbox_events_p20261118 WHERE id IN (
  SELECT id FROM outbox_events_p20261118 WHERE id > 0 AND created_at < :'cutoff' AND processed_at IS NOT NULL ORDER BY id LIMIT 10000) RETURNING id;
ROLLBACK;
\echo '=== то же для plain-таблицы: см. explain.txt (DELETE очистки) ==='
