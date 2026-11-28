#!/usr/bin/env bash
# SIS #3, S0: повторы замера на одинаковых исходных данных.
# Нужны: PG_CONTAINER, PG_PORT, PG_PASSWORD (пароль не печатается), собранные bin/server и bin/loadgen.
# База catalog_seed — эталон; перед каждым повтором catalog пересоздаётся из неё.
set -euo pipefail
: "${PG_CONTAINER:?}" "${PG_PORT:?}" "${PG_PASSWORD:?}"
OUT=${OUT:-bench/results/sis3/s0}
REPEATS=${REPEATS:-3}
DURATION=${DURATION:-120s}
WARMUP=${WARMUP:-15s}
CONC=${CONC:-16}
WRITE_RATE=${WRITE_RATE:-10}
MAX_ID=${MAX_ID:-1030927}
HTTP=127.0.0.1:${HTTP_PORT:-18081}
GRPC=127.0.0.1:${GRPC_PORT:-15052}
psqlc() { docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
mkdir -p "$OUT"
FIRST=${FIRST:-1}
for r in $(seq "$FIRST" $((FIRST + REPEATS - 1))); do
  D="$OUT/repeat-$r"; rm -rf "$D"; mkdir -p "$D"
  echo "== повтор $r: восстановление catalog из catalog_seed"
  t0=$(date +%s)
  psqlc -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
  echo "restore_seconds=$(( $(date +%s) - t0 ))" > "$D/restore.txt"
  psqlc -d catalog -tA < bench/results/sis3/checksum.sql > "$D/checksum-before.txt"
  cat "$D/checksum-before.txt"
  psqlc -d catalog -qc 'CHECKPOINT'
  (cd "$D" && docker exec "$PG_CONTAINER" psql -U catalog -d catalog -tA -c "select name||'='||setting||coalesce(' (ед. '||unit||')','') from pg_settings where name in ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit','fsync') order by 1" > pg-settings.txt)
  echo "== EXPLAIN (холодный прогон, затем тёплый)"
  { echo '#### прогон 1 (сразу после восстановления, кэш холодный)'; psqlc -d catalog < bench/sis3/explain.sql; echo; echo '#### прогон 2 (тёплый)'; psqlc -d catalog < bench/sis3/explain.sql; } > "$D/explain.txt" 2>&1
  CATALOG_PG_DSN="postgres://catalog:${PG_PASSWORD}@127.0.0.1:${PG_PORT}/catalog?sslmode=disable" ./bin/server -store postgres -http-addr "$HTTP" -grpc-addr "$GRPC" > "$D/server.log" 2>&1 &
  SP=$!
  sleep 2
  ( set +o pipefail; set +e; echo "ts,container_cpu_pct,container_mem,server_cpu_pct,server_rss_kb,loadgen_cpu_pct"
    while kill -0 $SP 2>/dev/null; do
      c=$(docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$PG_CONTAINER" | tr -d ' ' | sed 's/\/.*//; s/,/,/')
      s=$(ps -o %cpu=,rss= -p $SP | awk '{print $1","$2}')
      l=$(ps -o %cpu= -p "$(pgrep -f 'bin/loadgen -http' | head -1)" 2>/dev/null | tr -d ' ')
      echo "$(date -u +%H:%M:%S),$c,$s,${l:-0}"; sleep 3
    done ) > "$D/resources.csv" 2>/dev/null &
  MON=$!
  ./bin/loadgen -http-addr "$HTTP" -concurrency "$CONC" -warmup "$WARMUP" -duration "$DURATION" -write-rate "$WRITE_RATE" -max-id "$MAX_ID" -repeat "$r" -out "$D" | tee "$D/loadgen.log"
  kill $SP 2>/dev/null || true; wait $SP 2>/dev/null || true; wait $MON 2>/dev/null || true
  psqlc -d catalog -c "select count(*) products, count(*) filter (where status='hidden') hidden, max(id) max_id, max(id)-$MAX_ID created_by_load from products" > "$D/rows-after.txt"
  psqlc -d postgres -tA -c "select 'max_connections_used_hint', count(*) from pg_stat_activity" >> "$D/rows-after.txt"
done
./bin/loadgen -aggregate "$OUT"
