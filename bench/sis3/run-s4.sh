#!/usr/bin/env bash
# SIS #3, S4: один повтор замера «все чтения на primary» против «публичные чтения на replica».
# Профиль, seed, индексы S1, пул (S2a: pgxpool, MaxConns=20, -pg-diag), loadgen, таймауты и порядок подготовки — как в run-s2.sh (MODE=s2a).
# Отличие режимов только одно — куда сервер направляет публичные Get/Search/ListCategories:
#   MODE=primary — replica запущена и реплицирует, но API её не знает (CATALOG_PG_REPLICA_DSN не задан): все чтения на primary;
#   MODE=replica — задан CATALOG_PG_REPLICA_DSN: публичные чтения на replica, записи и админские чтения на primary.
# Нужны: PG_CONTAINER (primary, в сети NET с алиасом postgres), REPLICA_CONTAINER (физическая реплика, алиас postgres-replica),
# PG_PASSWORD (не печатается и не пишется), R (номер повтора), bin/linux/server и bin/linux/loadgen. Подъём стенда с нуля — make pg-s4-up (bench/sis3/s4-replica-up.sh, compose.s4.yaml).
set -euo pipefail
: "${PG_CONTAINER:?}" "${REPLICA_CONTAINER:?}" "${PG_PASSWORD:?}" "${MODE:?primary|replica}" "${R:?номер повтора}"
NET=${NET:-catalog-sis3-internal}
DURATION=${DURATION:-120s}; WARMUP=${WARMUP:-15s}; CONC=${CONC:-16}; WRITE_RATE=${WRITE_RATE:-10}
MAX_ID=${MAX_ID:-1030927}
IMG=${IMG:-alpine:3.20}
MAX_CONNS=${MAX_CONNS:-20}          # MaxConns каждого пула (primary и, в режиме replica, replica) — как в S2a
COOLDOWN=${COOLDOWN:-30}
CATCHUP_TIMEOUT=${CATCHUP_TIMEOUT:-600}
EXPECT_CHECKSUM=${EXPECT_CHECKSUM:-1030927|30927|1|1030927|41922479563f07fd787371520ff5e955}
API=catalog-sis3-api; ROOT=$(pwd)
case "$MODE" in primary|replica) ;; *) echo "MODE?" >&2; exit 2 ;; esac
FLAGS="-pg-pool -pg-max-conns $MAX_CONNS -pg-diag"
OUT=${OUT:-bench/results/sis3/s4/$MODE}; D="$OUT/repeat-$R"
psqlc()  { docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
psqlr()  { docker exec -i "$REPLICA_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
rm -rf "$D"; mkdir -p "$D"
export PGPASSWORD="$PG_PASSWORD"
export CATALOG_PG_DSN="postgres://catalog:${PG_PASSWORD}@postgres:5432/catalog?sslmode=disable"
if [ "$MODE" = replica ]; then
  export CATALOG_PG_REPLICA_DSN="postgres://catalog:${PG_PASSWORD}@postgres-replica:5432/catalog?sslmode=disable"
  DOCKER_ENV=(-e CATALOG_PG_DSN -e CATALOG_PG_REPLICA_DSN)
else
  unset CATALOG_PG_REPLICA_DSN
  DOCKER_ENV=(-e CATALOG_PG_DSN)
fi
SAMPLERS=()
cleanup() { docker rm -f "$API" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

wait_ready() { until docker exec "$1" pg_isready -U catalog -d postgres -q; do sleep 1; done; }
wait_streaming() {   # primary видит walreceiver в состоянии streaming
  local t=0
  until [ "$(psqlc -d postgres -tA -c "select count(*) from pg_stat_replication where state='streaming'")" = 1 ]; do
    sleep 1; t=$((t+1)); [ $t -gt $CATCHUP_TIMEOUT ] && { echo "replica не подключилась" >&2; exit 1; }
  done
}
wait_catchup() {     # реплика воспроизвела весь WAL primary (replay_lsn = current_wal_lsn)
  local t=0
  until [ "$(psqlc -d postgres -tA -c "select coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn),-1)::bigint from pg_stat_replication where state='streaming' limit 1")" = 0 ]; do
    sleep 1; t=$((t+1)); [ $t -gt $CATCHUP_TIMEOUT ] && { echo "replica не догнала primary за ${CATCHUP_TIMEOUT}s" >&2; exit 1; }
  done
}

echo "== [$MODE r$R] рестарт primary и replica, остывание ${COOLDOWN}s"
docker restart "$PG_CONTAINER" >/dev/null; wait_ready "$PG_CONTAINER"
docker restart "$REPLICA_CONTAINER" >/dev/null; wait_ready "$REPLICA_CONTAINER"
wait_streaming
sleep "$COOLDOWN"

echo "== восстановление catalog из catalog_seed на primary"
t0=$(date +%s)
psqlc -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
echo "restore_seconds=$(( $(date +%s) - t0 ))" > "$D/restore.txt"
psqlc -d catalog -tA < bench/results/sis3/checksum.sql > "$D/checksum-before.txt"
cat "$D/checksum-before.txt"
if [ "$(tr -d '\n' < "$D/checksum-before.txt")" != "$EXPECT_CHECKSUM" ]; then echo "CHECKSUM НЕ СОВПАЛ (primary)" >&2; exit 1; fi
echo "checksum_ok=1" >> "$D/restore.txt"
echo "== индексы S1 (на primary, реплицируются)"
psqlc -d catalog < bench/sis3/s1-indexes.sql > "$D/indexes.txt" 2>&1
psqlc -d catalog -qc 'CHECKPOINT'
t0=$(date +%s); wait_catchup; echo "catchup_after_restore_seconds=$(( $(date +%s) - t0 ))" >> "$D/restore.txt"
psqlr -d catalog -tA < bench/results/sis3/checksum.sql > "$D/checksum-before-replica.txt"
if [ "$(tr -d '\n' < "$D/checksum-before-replica.txt")" != "$EXPECT_CHECKSUM" ]; then echo "CHECKSUM НЕ СОВПАЛ (replica)" >&2; exit 1; fi
echo "replica_checksum_ok=1" >> "$D/restore.txt"
psqlr -d catalog -qc 'CHECKPOINT' || true   # на standby = restartpoint

for n in primary replica; do
  c=$PG_CONTAINER; [ $n = replica ] && c=$REPLICA_CONTAINER
  docker exec "$c" psql -U catalog -d catalog -tA -c "select name||'='||setting||coalesce(' (ед. '||unit||')','') from pg_settings where name in ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit','fsync','hot_standby','hot_standby_feedback','max_standby_streaming_delay','wal_level','max_wal_senders') order by 1" > "$D/pg-settings-$n.txt"
done
# EXPLAIN на обоих узлах (холодный, затем тёплый): кэш прогрет одинаково в обоих режимах, SELECT безопасны на standby
{ for n in primary replica; do
    echo "######## $n"; f=psqlc; [ $n = replica ] && f=psqlr
    echo '#### прогон 1 (кэш холодный)'; $f -d catalog < bench/sis3/explain.sql; echo; echo '#### прогон 2 (тёплый)'; $f -d catalog < bench/sis3/explain.sql
  done; } > "$D/explain.txt" 2>&1

docker run -d --name "$API" --network "$NET" "${DOCKER_ENV[@]}" \
  -v "$ROOT/bin/linux/server:/server:ro" "$IMG" /server -store postgres -http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051 $FLAGS >/dev/null
sleep 3
echo "mode=$MODE flags: $FLAGS replica_dsn_set=$([ "$MODE" = replica ] && echo yes || echo no)" > "$D/server-flags.txt"
docker logs "$API" 2>&1 | head -5 > "$D/server-start.txt" || true
docker ps -q -f "name=^${API}$" | grep -q . || { echo "API не стартовал" >&2; cat "$D/server-start.txt" >&2; exit 1; }

# --- снимок счётчиков узлов до нагрузки (для проверки маршрутизации)
SNAP="select datname, xact_commit, tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted, blks_read, blks_hit from pg_stat_database where datname='catalog'"
HDR="datname,xact_commit,tup_returned,tup_fetched,tup_inserted,tup_updated,tup_deleted,blks_read,blks_hit"
{ echo "$HDR"; psqlc -d postgres -tA -F, -c "$SNAP"; } > "$D/dbstats-primary-before.csv"
{ echo "$HDR"; psqlr -d postgres -tA -F, -c "$SNAP"; } > "$D/dbstats-replica-before.csv"

# --- сэмплеры (по одному долгоживущему процессу на сэмплер)
TCP_SH=$(cat bench/sis3/tcp-sampler.sh)
docker exec "$API" sh -c "$TCP_SH" > "$D/tcp-api.csv" 2>/dev/null & SAMPLERS+=($!)
docker exec "$PG_CONTAINER" sh -c "$TCP_SH" > "$D/tcp-db.csv" 2>/dev/null & SAMPLERS+=($!)
watch_sql() {   # $1=контейнер, $2=application_name сэмплера, $3=SQL; печатает строки, начинающиеся с epoch
  printf '%s\n' '\pset format unaligned' '\pset tuples_only on' '\pset fieldsep ,' "$3" '\watch 1' |
    docker exec -i -e PGAPPNAME="$2" "$1" psql -U catalog -d postgres -q 2>/dev/null | grep --line-buffered -E '^[0-9]{10},'
}
# лаг с точки зрения primary (pg_stat_replication): отставание в байтах WAL и write/flush/replay lag, секунды (пусто, если интервал NULL)
{ echo "ts_epoch,state,bytes_behind,write_lag_s,flush_lag_s,replay_lag_s"; watch_sql "$PG_CONTAINER" s4sampler \
  "select extract(epoch from clock_timestamp())::bigint, state, pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint, round(extract(epoch from write_lag)::numeric,4), round(extract(epoch from flush_lag)::numeric,4), round(extract(epoch from replay_lag)::numeric,4) from pg_stat_replication;"; } > "$D/lag-primary.csv" & SAMPLERS+=($!)
# лаг с точки зрения replica: возраст последней применённой транзакции и байты, принятые, но не применённые
{ echo "ts_epoch,replay_delay_s,receive_replay_bytes"; watch_sql "$REPLICA_CONTAINER" s4sampler \
  "select extract(epoch from clock_timestamp())::bigint, round(extract(epoch from now()-pg_last_xact_replay_timestamp())::numeric,4), pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn())::bigint;"; } > "$D/lag-replica.csv" & SAMPLERS+=($!)
# соединения к catalog на каждом узле по application_name (доказывает, куда ходит API)
for n in primary replica; do
  c=$PG_CONTAINER; [ $n = replica ] && c=$REPLICA_CONTAINER
  { echo "ts_epoch,application_name,conns,active"; watch_sql "$c" s4sampler \
    "select extract(epoch from clock_timestamp())::bigint, application_name, count(*), count(*) filter (where state='active') from pg_stat_activity where datname='catalog' and application_name like 'catalog-sis3%' group by application_name;"; } > "$D/conns-$n.csv" & SAMPLERS+=($!)
done
# CPU/память контейнеров (потоково, ~1 раз в 2 с)
( docker stats --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' "$PG_CONTAINER" "$REPLICA_CONTAINER" "$API" 2>/dev/null |
    awk -F, 'BEGIN{print "ts_epoch,container,cpu_pct,mem"} {gsub(/\x1b\[[0-9;]*[A-Za-z]/,""); gsub(/\r/,""); sub(/ \/.*/,"",$3); gsub(/%/,"",$2); if (NF>=3) {cmd="date +%s"; cmd | getline t; close(cmd); print t","$1","$2","$3; fflush()}}' ) > "$D/resources.csv" & SAMPLERS+=($!)
sleep 3

echo "== loadgen ($MODE r$R)"
docker run --rm --network "$NET" -v "$ROOT/bin/linux/loadgen:/loadgen:ro" -v "$ROOT/$D:/out" "$IMG" \
  /loadgen -http-addr "$API:8080" -concurrency "$CONC" -warmup "$WARMUP" -duration "$DURATION" -write-rate "$WRITE_RATE" -max-id "$MAX_ID" -repeat "$R" -out /out | tee "$D/loadgen.log"
sleep 2

echo "== остановка сэмплеров и API"
docker exec "$API" touch /tmp/tcp-sampler.stop; docker exec "$PG_CONTAINER" touch /tmp/tcp-sampler.stop
{ echo "$HDR"; psqlc -d postgres -tA -F, -c "$SNAP"; } > "$D/dbstats-primary-after.csv"
{ echo "$HDR"; psqlr -d postgres -tA -F, -c "$SNAP"; } > "$D/dbstats-replica-after.csv"
psqlc -d postgres -qc "select pg_terminate_backend(pid) from pg_stat_activity where application_name='s4sampler'" >/dev/null
psqlr -d postgres -qc "select pg_terminate_backend(pid) from pg_stat_activity where application_name='s4sampler'" >/dev/null
sleep 2
docker stop -t 5 "$API" >/dev/null
docker logs "$API" > "$D/server.log" 2>&1
for p in "${SAMPLERS[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true
pkill -f "docker stats --format {{.Name}},{{.CPUPerc}}" 2>/dev/null || true

echo "== сверка данных после нагрузки: replica должна совпасть с primary"
t0=$(date +%s); wait_catchup; echo "catchup_after_load_seconds=$(( $(date +%s) - t0 ))" >> "$D/restore.txt"
psqlc -d catalog -tA < bench/results/sis3/checksum.sql > "$D/checksum-after-primary.txt"
psqlr -d catalog -tA < bench/results/sis3/checksum.sql > "$D/checksum-after-replica.txt"
if cmp -s "$D/checksum-after-primary.txt" "$D/checksum-after-replica.txt"; then echo "after_load_primary_equals_replica=1" >> "$D/restore.txt"; else echo "after_load_primary_equals_replica=0" >> "$D/restore.txt"; echo "ДАННЫЕ ПОСЛЕ НАГРУЗКИ РАЗОШЛИСЬ" >&2; fi
psqlc -d catalog -c "select count(*) products, count(*) filter (where status='hidden') hidden, max(id) max_id, max(id)-$MAX_ID created_by_load from products" > "$D/rows-after.txt"
python3 -I bench/sis3/s4-stats.py repeat "$D"
cleanup
