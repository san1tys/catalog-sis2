#!/usr/bin/env bash
# SIS #3, S1 (internal): API, loadgen и PostgreSQL в одной Docker-сети; API ходит в БД по имени сервиса postgres:5432,
# опубликованный порт БД не используется. Стенд, профиль, seed и таймауты те же, что в run-s0-internal.sh (без пула); добавлены два индекса из bench/sis3/s1-indexes.sql,
# которые накатываются после каждого восстановления базы, до EXPLAIN и замера.
# Нужны: PG_CONTAINER (имя контейнера БД, уже подключённого к сети NET с алиасом postgres), PG_PASSWORD (не печатается),
# собранные bin/linux/server и bin/linux/loadgen.
set -euo pipefail
: "${PG_CONTAINER:?}" "${PG_PASSWORD:?}"
NET=${NET:-catalog-sis3-internal}
OUT=${OUT:-bench/results/sis3/s1}
REPEATS=${REPEATS:-3}
DURATION=${DURATION:-120s}
WARMUP=${WARMUP:-15s}
CONC=${CONC:-16}
WRITE_RATE=${WRITE_RATE:-10}
MAX_ID=${MAX_ID:-1030927}
FIRST=${FIRST:-1}
IMG=${IMG:-alpine:3.20}
API=catalog-sis3-api
ROOT=$(pwd)
psqlc() { docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
mkdir -p "$OUT"
for r in $(seq "$FIRST" $((FIRST + REPEATS - 1))); do
  D="$OUT/repeat-$r"; rm -rf "$D"; mkdir -p "$D"
  echo "== повтор $r: восстановление catalog из catalog_seed"
  t0=$(date +%s)
  psqlc -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
  echo "restore_seconds=$(( $(date +%s) - t0 ))" > "$D/restore.txt"
  psqlc -d catalog -tA < bench/results/sis3/checksum.sql > "$D/checksum-before.txt"
  cat "$D/checksum-before.txt"
  echo "== индексы S1"
  psqlc -d catalog < bench/sis3/s1-indexes.sql > "$D/indexes.txt" 2>&1
  cat "$D/indexes.txt"
  psqlc -d catalog -qc 'CHECKPOINT'
  docker exec "$PG_CONTAINER" psql -U catalog -d catalog -tA -c "select name||'='||setting||coalesce(' (ед. '||unit||')','') from pg_settings where name in ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit','fsync') order by 1" > "$D/pg-settings.txt"
  echo "== EXPLAIN (холодный прогон, затем тёплый)"
  { echo '#### прогон 1 (сразу после восстановления, кэш холодный)'; psqlc -d catalog < bench/sis3/explain.sql; echo; echo '#### прогон 2 (тёплый)'; psqlc -d catalog < bench/sis3/explain.sql; } > "$D/explain.txt" 2>&1
  docker rm -f "$API" >/dev/null 2>&1 || true
  docker run -d --name "$API" --network "$NET" \
    -e CATALOG_PG_DSN="postgres://catalog:${PG_PASSWORD}@postgres:5432/catalog?sslmode=disable" \
    -v "$ROOT/bin/linux/server:/server:ro" "$IMG" /server -store postgres -http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051 >/dev/null
  sleep 3
  docker logs "$API" > "$D/server.log" 2>&1
  ( set +o pipefail; set +e; echo "ts,pg_cpu_pct,pg_mem,api_cpu_pct,api_mem"
    while docker inspect -f '{{.State.Running}}' "$API" 2>/dev/null | grep -q true; do
      p=$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$PG_CONTAINER" | tr -d ' ' | sed 's/\/[^,]*$//')
      a=$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$API" | tr -d ' ' | sed 's/\/[^,]*$//')
      echo "$(date -u +%H:%M:%S),$p,$a"; sleep 3
    done ) > "$D/resources.csv" 2>/dev/null &
  MON=$!
  docker run --rm --network "$NET" -v "$ROOT/bin/linux/loadgen:/loadgen:ro" -v "$ROOT/$D:/out" "$IMG" \
    /loadgen -http-addr "$API:8080" -concurrency "$CONC" -warmup "$WARMUP" -duration "$DURATION" -write-rate "$WRITE_RATE" -max-id "$MAX_ID" -repeat "$r" -out /out | tee "$D/loadgen.log"
  docker logs "$API" > "$D/server.log" 2>&1
  docker rm -f "$API" >/dev/null 2>&1 || true
  wait $MON 2>/dev/null || true
  psqlc -d catalog -c "select count(*) products, count(*) filter (where status='hidden') hidden, max(id) max_id, max(id)-$MAX_ID created_by_load from products" > "$D/rows-after.txt"
  psqlc -d postgres -tA -c "select 'sessions_now', count(*) from pg_stat_activity" >> "$D/rows-after.txt"
done
./bin/loadgen -aggregate "$OUT"
