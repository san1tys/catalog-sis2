#!/usr/bin/env bash
# SIS #3, S3 (outbox): один повтор одного варианта (VARIANT=plain|part). ОТДЕЛЬНЫЙ замер outbox со своим профилем нагрузки;
# к профилю каталога S0–S2 не относится, products остаётся обычной таблицей (SIS #1).
# Клиент: cmd/outboxbench в контейнере alpine в сети NET, pgxpool напрямую в PostgreSQL (postgres:5432), как S2a. Настройки PG по умолчанию.
# Шаги: рестарт контейнера БД, остывание, восстановление outbox_s3 из outbox_s3_seed_$VARIANT, сверка checksum,
# pg_settings, EXPLAIN (холодный и тёплый), нагрузка, очистка + проверка недоставленных. Пароль не печатается и не пишется.
set -euo pipefail
: "${PG_CONTAINER:?}" "${PG_PASSWORD:?}" "${VARIANT:?plain|part}" "${R:?номер повтора}"
NET=${NET:-catalog-sis3-internal}; IMG=${IMG:-alpine:3.20}; ROOT=$(pwd)
WARMUP=${WARMUP:-15s}; DURATION=${DURATION:-90s}; COOLDOWN=${COOLDOWN:-30}; BATCH=${BATCH:-10000}; MAX_CONNS=${MAX_CONNS:-20}
OUT=${OUT:-bench/results/sis3/s3}; case "$OUT" in /*) echo "OUT должен быть относительным путём" >&2; exit 2;; esac; D="$OUT/$VARIANT/repeat-$R"
case "$VARIANT" in plain|part) ;; *) echo "VARIANT?" >&2; exit 2 ;; esac
psqlc() { docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
export OUTBOX_PG_DSN="postgres://catalog:${PG_PASSWORD}@postgres:5432/outbox_s3?sslmode=disable"   # для docker run -e (без значения в аргументах)
bench_run() { docker run --rm --network "$NET" -e OUTBOX_PG_DSN -v "$ROOT/bin/linux/outboxbench:/outboxbench:ro" -v "$ROOT/$D:/out" "$IMG" /outboxbench "$@"; }
rm -rf "$D"; mkdir -p "$D"

docker network inspect "$NET" --format '{{range .Containers}}{{.Name}} {{end}}' | grep -qw "$PG_CONTAINER" || docker network connect --alias postgres "$NET" "$PG_CONTAINER"
echo "== [$VARIANT r$R] рестарт контейнера БД и остывание ${COOLDOWN}s"
docker restart "$PG_CONTAINER" >/dev/null
until docker exec "$PG_CONTAINER" pg_isready -U catalog -d postgres -q; do sleep 1; done
sleep "$COOLDOWN"

echo "== восстановление outbox_s3 из outbox_s3_seed_$VARIANT"
t0=$(date +%s)
psqlc -d postgres -qc 'DROP DATABASE IF EXISTS outbox_s3 WITH (FORCE)' -c "CREATE DATABASE outbox_s3 TEMPLATE outbox_s3_seed_$VARIANT"
echo "restore_seconds=$(( $(date +%s) - t0 ))" > "$D/restore.txt"
bench_run checksum > "$D/checksum-before.txt"
# steady state: будущие дневные партиции создаются заранее (для plain — no-op); результат — в maintain.txt
bench_run maintain -ahead "${AHEAD:-7}" | tee "$D/maintain.txt"
EXPECT=$(grep -v '^#' "$OUT/seed-checksum.txt" | tr -d '\n')
cat "$D/checksum-before.txt"
if [ "$(tr -d '\n' < "$D/checksum-before.txt")" != "$EXPECT" ]; then echo "CHECKSUM НЕ СОВПАЛ" >&2; exit 1; fi
echo "checksum_ok=1" >> "$D/restore.txt"
psqlc -d outbox_s3 -tA -c "select name||'='||setting||coalesce(' (ед. '||unit||')','') from pg_settings where name in ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit','fsync','autovacuum','checkpoint_timeout','max_wal_size','wal_compression') order by 1" > "$D/pg-settings.txt"
psqlc -d outbox_s3 -c "select relname, relkind, pg_size_pretty(pg_total_relation_size(c.oid)) total, pg_size_pretty(pg_relation_size(c.oid)) heap from pg_class c where relnamespace='public'::regnamespace and relkind in ('r','p') order by relname" > "$D/sizes-before.txt"

{ echo '#### прогон 1 (сразу после рестарта и восстановления, кэш холодный)'; psqlc -d outbox_s3 < bench/sis3/explain-s3.sql; echo; echo '#### прогон 2 (тёплый)'; psqlc -d outbox_s3 < bench/sis3/explain-s3.sql; } > "$D/explain.txt" 2>&1
psqlc -d outbox_s3 -qc 'CHECKPOINT'

echo "== нагрузка ($VARIANT r$R)"
bench_run load -out /out -repeat "$R" -warmup "$WARMUP" -duration "$DURATION" -max-conns "$MAX_CONNS" -seed "$R" | tee "$D/load.log"

echo "== очистка и проверка недоставленных ($VARIANT r$R)"
set +e
bench_run cleanup -out /out -batch "$BATCH" | tee "$D/cleanup.log"
rc=${PIPESTATUS[0]}
set -e
echo "cleanup_exit_code=$rc" >> "$D/restore.txt"
psqlc -d outbox_s3 -c "select s.relname, pg_size_pretty(pg_total_relation_size(s.relid)) total, s.n_live_tup, s.n_dead_tup, s.autovacuum_count, s.vacuum_count from pg_stat_user_tables s where s.relname like 'outbox_events%' order by s.relname" > "$D/sizes-after.txt"
exit "$rc"
