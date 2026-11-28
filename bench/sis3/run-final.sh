#!/usr/bin/env bash
# SIS #3, итоговый бенчмарк каталога: ОДИН повтор одного режима на изолированном стенде (compose.final.yaml).
#   MODE=s0   — S0: PostgreSQL без индексов S1, API без пула (сессия на операцию): `-store postgres`;
#   MODE=std  — штатная конфигурация: индексы S1 (bench/sis3/s1-indexes.sql) + pgxpool: `-pg-pool -pg-max-conns 20`.
# Одинаково в обоих режимах: образ и настройки PostgreSQL по умолчанию, рестарт БД + остывание, свежая копия catalog из catalog_seed,
# сверка checksum, EXPLAIN, набор данных, смесь запросов, seed генератора, прогрев и длительность, `-pg-diag`.
# Нагрузка: CONC читателей в замкнутом цикле (READ_RATE=0) ИЛИ фиксированный темп чтения READ_RATE запросов/с (open-loop),
# плюс писатель с фиксированным темпом WRITE_RATE. Результат — $OUT/repeat-$R/.
# Нужны: PG_PASSWORD (не печатается и не пишется), R, MODE, OUT; собранные bin/linux/server и bin/linux/loadgen.
set -euo pipefail
: "${PG_PASSWORD:?}" "${MODE:?s0|std}" "${R:?номер повтора}" "${OUT:?каталог результатов серии}"
PG_CONTAINER=${PG_CONTAINER:-catalog-sis3-final-pg}
NET=${NET:-catalog-sis3-final_default}
DURATION=${DURATION:-120s}; WARMUP=${WARMUP:-15s}; CONC=${CONC:-16}; WRITE_RATE=${WRITE_RATE:-10}
READ_RATE=${READ_RATE:-0}; MAX_INFLIGHT=${MAX_INFLIGHT:-2000}
MAX_ID=${MAX_ID:-1030927}; MAX_CONNS=${MAX_CONNS:-20}; COOLDOWN=${COOLDOWN:-20}
IMG=${IMG:-alpine:3.20}
EXPECT_CHECKSUM=${EXPECT_CHECKSUM:-1030927|30927|1|1030927|41922479563f07fd787371520ff5e955}
API=catalog-sis3-final-api; ROOT=$(pwd)
case "$MODE" in
  s0)  FLAGS="-pg-diag" ;;
  std) FLAGS="-pg-pool -pg-max-conns $MAX_CONNS -pg-diag" ;;
  *) echo "MODE?" >&2; exit 2 ;;
esac
D="$OUT/repeat-$R"
psqlc() { docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
rm -rf "$D"; mkdir -p "$D"
export CATALOG_PG_DSN="postgres://catalog:${PG_PASSWORD}@postgres:5432/catalog?sslmode=disable"
SAMPLERS=()
cleanup() { docker rm -f "$API" >/dev/null 2>&1 || true; for p in "${SAMPLERS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
docker rm -f "$API" >/dev/null 2>&1 || true

echo "== [$MODE r$R] рестарт БД и остывание ${COOLDOWN}s"
docker restart "$PG_CONTAINER" >/dev/null
until docker exec "$PG_CONTAINER" pg_isready -U catalog -d postgres -q; do sleep 1; done
sleep "$COOLDOWN"
t0=$(date +%s)
psqlc -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
echo "restore_seconds=$(( $(date +%s) - t0 ))" > "$D/restore.txt"
psqlc -d catalog -tA -F'|' < bench/results/sis3/checksum.sql > "$D/checksum-before.txt"
if [ "$(tr -d '\n' < "$D/checksum-before.txt")" != "$EXPECT_CHECKSUM" ]; then echo "CHECKSUM НЕ СОВПАЛ" >&2; cat "$D/checksum-before.txt" >&2; exit 1; fi
echo "checksum_ok=1" >> "$D/restore.txt"
if [ "$MODE" = std ]; then psqlc -d catalog < bench/sis3/s1-indexes.sql > "$D/indexes.txt" 2>&1; else echo "(индексы S1 не создавались)" > "$D/indexes.txt"; fi
psqlc -d catalog -qc 'CHECKPOINT'
psqlc -d catalog -tA -c "select indexname||' '||pg_size_pretty(pg_relation_size(indexname::regclass)) from pg_indexes where tablename='products' order by 1" > "$D/products-indexes.txt"
psqlc -d catalog -tA -c "select name||'='||setting||coalesce(' (ед. '||unit||')','') from pg_settings where name in ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit','fsync') order by 1" > "$D/pg-settings.txt"
{ echo '#### прогон 1 (сразу после восстановления, кэш холодный)'; psqlc -d catalog < bench/sis3/explain.sql; echo; echo '#### прогон 2 (тёплый)'; psqlc -d catalog < bench/sis3/explain.sql; } > "$D/explain.txt" 2>&1
DBSTAT="select now(), tup_returned, tup_fetched, xact_commit, blks_read, blks_hit from pg_stat_database where datname='catalog'"
psqlc -d postgres -tA -F, -c "$DBSTAT" > "$D/dbstat-before.csv"

docker run -d --name "$API" --network "$NET" -e CATALOG_PG_DSN \
  -v "$ROOT/bin/linux/server:/server:ro" "$IMG" /server -store postgres -http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051 $FLAGS >/dev/null
sleep 3
echo "flags: $FLAGS" > "$D/server-flags.txt"
{ echo "mode=$MODE"; echo "conc=$CONC read_rate=$READ_RATE write_rate=$WRITE_RATE max_inflight=$MAX_INFLIGHT warmup=$WARMUP duration=$DURATION max_id=$MAX_ID"; } > "$D/run-params.txt"
( set +e; echo "ts,pg_cpu_pct,pg_mem,api_cpu_pct,api_mem"
  while docker inspect -f '{{.State.Running}}' "$API" 2>/dev/null | grep -q true; do
    p=$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$PG_CONTAINER" | tr -d ' ' | sed 's/\/[^,]*$//')
    a=$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$API" | tr -d ' ' | sed 's/\/[^,]*$//')
    echo "$(date -u +%H:%M:%S),$p,$a"; sleep 3
  done ) > "$D/resources.csv" 2>/dev/null & SAMPLERS+=($!)
printf '%s\n' '\pset format unaligned' '\pset tuples_only on' '\pset fieldsep ,' \
  "select extract(epoch from clock_timestamp())::bigint, count(*), count(*) filter (where state='active') from pg_stat_activity where datname='catalog';" '\watch 1' |
  docker exec -i -e PGAPPNAME=finalsampler "$PG_CONTAINER" psql -U catalog -d postgres -q 2>/dev/null | grep --line-buffered -E '^[0-9]{10},' | { echo "ts_epoch,pg_conns,active"; cat; } > "$D/pgconn.csv" & SAMPLERS+=($!)
sleep 2

LG=(-http-addr "$API:8080" -concurrency "$CONC" -warmup "$WARMUP" -duration "$DURATION" -write-rate "$WRITE_RATE" -max-id "$MAX_ID" -repeat "$R" -out /out)
[ "$READ_RATE" != 0 ] && LG+=(-read-rate "$READ_RATE" -max-inflight "$MAX_INFLIGHT")
echo "== loadgen ($MODE r$R): ${LG[*]}"
docker run --rm --network "$NET" -v "$ROOT/bin/linux/loadgen:/loadgen:ro" -v "$ROOT/$D:/out" "$IMG" /loadgen "${LG[@]}" | tee "$D/loadgen.log"
sleep 2
psqlc -d postgres -tA -F, -c "$DBSTAT" > "$D/dbstat-after.csv"
psqlc -d postgres -qc "select pg_terminate_backend(pid) from pg_stat_activity where application_name='finalsampler'" >/dev/null || true
docker stop -t 5 "$API" >/dev/null
docker logs "$API" > "$D/server.log" 2>&1
psqlc -d catalog -c "select count(*) products, count(*) filter (where status='hidden') hidden, max(id) max_id, max(id)-$MAX_ID created_by_load from products" > "$D/rows-after.txt"
cleanup
