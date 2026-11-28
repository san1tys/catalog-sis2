#!/usr/bin/env bash
# SIS #3, S2: один повтор замера в одном из режимов; стенд, индексы S1, seed, профиль нагрузки, таймауты и loadgen — как в run-s1-internal.sh.
# Меняется только способ подключения API к PostgreSQL:
#   MODE=diag  — S1 без пула (сессия на операцию) + диагностика причин 503 (-pg-diag), порт 5432 напрямую;
#   MODE=s2a   — pgxpool напрямую в PostgreSQL (postgres:5432);
#   MODE=s2b   — pgxpool через PgBouncer (pgbouncer:6432, pool_mode=transaction), pgx в simple protocol.
# Нужны: PG_CONTAINER (контейнер БД в сети NET с алиасом postgres), PG_PASSWORD (не печатается и не пишется), R (номер повтора),
# собранные bin/linux/server и bin/linux/loadgen. В каждом режиме одинаково: рестарт контейнера БД, остывание, восстановление catalog из catalog_seed,
# сверка checksum, индексы S1, замеры TCP/подключений/CPU сэмплерами раз в секунду.
set -euo pipefail
: "${PG_CONTAINER:?}" "${PG_PASSWORD:?}" "${MODE:?diag|s2a|s2b}" "${R:?номер повтора}"
NET=${NET:-catalog-sis3-internal}
DURATION=${DURATION:-120s}; WARMUP=${WARMUP:-15s}; CONC=${CONC:-16}; WRITE_RATE=${WRITE_RATE:-10}
MAX_ID=${MAX_ID:-1030927}
IMG=${IMG:-alpine:3.20}
BOUNCER_IMG=${BOUNCER_IMG:-edoburu/pgbouncer:v1.23.1-p3}
MAX_CONNS=${MAX_CONNS:-20}          # клиентский MaxConns pgxpool: 16 читателей + писатель с запасом (при max_connections=100)
BOUNCER_POOL=${BOUNCER_POOL:-16}    # default_pool_size PgBouncer (серверных соединений к PostgreSQL)
COOLDOWN=${COOLDOWN:-30}
EXPECT_CHECKSUM=${EXPECT_CHECKSUM:-1030927|30927|1|1030927|41922479563f07fd787371520ff5e955}
API=catalog-sis3-api; BOUNCER=catalog-sis3-pgbouncer; ROOT=$(pwd)
case "$MODE" in
  diag) SUB=diag-s1; DBHOST=postgres; DBPORT=5432; FLAGS="-pg-diag" ;;
  s2a)  SUB=s2a;     DBHOST=postgres; DBPORT=5432; FLAGS="-pg-pool -pg-max-conns $MAX_CONNS -pg-diag" ;;
  s2b)  SUB=s2b;     DBHOST=pgbouncer; DBPORT=6432; FLAGS="-pg-pool -pg-max-conns $MAX_CONNS -pg-simple-protocol -pg-diag" ;;
  *) echo "MODE?" >&2; exit 2 ;;
esac
OUT=${OUT:-bench/results/sis3/s2/$SUB}; D="$OUT/repeat-$R"
psqlc() { docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
rm -rf "$D"; mkdir -p "$D"
export PGPASSWORD="$PG_PASSWORD"          # для docker exec -e PGPASSWORD (без значения в аргументах)
export CATALOG_PG_DSN="postgres://catalog:${PG_PASSWORD}@${DBHOST}:${DBPORT}/catalog?sslmode=disable"   # для docker run -e CATALOG_PG_DSN
export DB_PASSWORD="$PG_PASSWORD"         # для PgBouncer-контейнера (userlist генерируется им в рантайме)
SAMPLERS=()
cleanup() { docker rm -f "$API" "$BOUNCER" >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

echo "== [$MODE r$R] рестарт контейнера БД и остывание ${COOLDOWN}s"
docker restart "$PG_CONTAINER" >/dev/null
until docker exec "$PG_CONTAINER" pg_isready -U catalog -d postgres -q; do sleep 1; done
sleep "$COOLDOWN"

echo "== восстановление catalog из catalog_seed"
t0=$(date +%s)
psqlc -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
echo "restore_seconds=$(( $(date +%s) - t0 ))" > "$D/restore.txt"
psqlc -d catalog -tA < bench/results/sis3/checksum.sql > "$D/checksum-before.txt"
cat "$D/checksum-before.txt"
if [ "$(tr -d '\n' < "$D/checksum-before.txt")" != "$EXPECT_CHECKSUM" ]; then echo "CHECKSUM НЕ СОВПАЛ" >&2; exit 1; fi
echo "checksum_ok=1" >> "$D/restore.txt"
echo "== индексы S1"
psqlc -d catalog < bench/sis3/s1-indexes.sql > "$D/indexes.txt" 2>&1
psqlc -d catalog -qc 'CHECKPOINT'
docker exec "$PG_CONTAINER" psql -U catalog -d catalog -tA -c "select name||'='||setting||coalesce(' (ед. '||unit||')','') from pg_settings where name in ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit','fsync') order by 1" > "$D/pg-settings.txt"
{ echo '#### прогон 1 (сразу после восстановления, кэш холодный)'; psqlc -d catalog < bench/sis3/explain.sql; echo; echo '#### прогон 2 (тёплый)'; psqlc -d catalog < bench/sis3/explain.sql; } > "$D/explain.txt" 2>&1

if [ "$MODE" = s2b ]; then
  echo "== PgBouncer ($BOUNCER_IMG), pool_mode=transaction, default_pool_size=$BOUNCER_POOL"
  docker run -d --name "$BOUNCER" --network "$NET" --network-alias pgbouncer \
    -e DB_HOST=postgres -e DB_PORT=5432 -e DB_USER=catalog -e DB_PASSWORD -e DB_NAME=catalog \
    -e AUTH_TYPE=scram-sha-256 -e POOL_MODE=transaction -e DEFAULT_POOL_SIZE="$BOUNCER_POOL" -e RESERVE_POOL_SIZE=0 \
    -e MAX_CLIENT_CONN=200 -e SERVER_IDLE_TIMEOUT=600 -e LISTEN_PORT=6432 -e UNIX_SOCKET_DIR=/tmp -e ADMIN_USERS=catalog \
    -e IGNORE_STARTUP_PARAMETERS=extra_float_digits "$BOUNCER_IMG" >/dev/null
  until docker exec -e PGPASSWORD "$BOUNCER" psql -h 127.0.0.1 -p 6432 -U catalog -d catalog -tAc 'select 1' >/dev/null 2>&1; do sleep 1; done
  docker logs "$BOUNCER" 2>&1 | sed -n '/^\[databases\]/,/end file/p' > "$D/pgbouncer.ini.txt"   # конфиг без секретов (пароль только в userlist внутри контейнера)
fi

docker run -d --name "$API" --network "$NET" -e CATALOG_PG_DSN \
  -v "$ROOT/bin/linux/server:/server:ro" "$IMG" /server -store postgres -http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051 $FLAGS >/dev/null
sleep 3
echo "flags: $FLAGS" > "$D/server-flags.txt"
docker logs "$API" 2>&1 | head -5 > "$D/server-start.txt" || true

# --- сэмплеры (по одному долгоживущему процессу, без новых соединений в цикле)
docker exec -i "$API" sh -c 'for f in net/ipv4/ip_local_port_range net/ipv4/tcp_fin_timeout net/ipv4/tcp_tw_reuse net/ipv4/tcp_max_tw_buckets net/core/somaxconn net/ipv4/tcp_max_syn_backlog net/netfilter/nf_conntrack_max net/netfilter/nf_conntrack_count; do echo "$f=$(cat /proc/sys/$f 2>&1 | tr "\t" " ")"; done' > "$D/sysctl-api.txt" 2>&1 || true
docker exec "$PG_CONTAINER" sh -c 'for f in net/ipv4/ip_local_port_range net/ipv4/tcp_fin_timeout; do echo "$f=$(cat /proc/sys/$f 2>&1 | tr "\t" " ")"; done' > "$D/sysctl-db.txt" 2>&1 || true
TCP_SH=$(cat bench/sis3/tcp-sampler.sh)
docker exec "$API" sh -c "$TCP_SH" > "$D/tcp-api.csv" 2>/dev/null & SAMPLERS+=($!)
docker exec "$PG_CONTAINER" sh -c "$TCP_SH" > "$D/tcp-db.csv" 2>/dev/null & SAMPLERS+=($!)
if [ "$MODE" = s2b ]; then
  docker exec "$BOUNCER" sh -c "$TCP_SH" > "$D/tcp-pgbouncer.csv" 2>/dev/null & SAMPLERS+=($!)
  docker exec -i -e PGPASSWORD "$BOUNCER" sh -c "$(cat bench/sis3/bouncer-sampler.sh)" > "$D/pgbouncer-pools.csv" 2>/dev/null & SAMPLERS+=($!)
fi
printf '%s\n' '\pset format unaligned' '\pset tuples_only on' '\pset fieldsep ,' \
  "select extract(epoch from clock_timestamp())::bigint, count(*), count(*) filter (where state='active'), count(*) filter (where state='idle'), count(*) filter (where state like 'idle in transaction%'), count(*) filter (where state is null or state not in ('active','idle') and state not like 'idle in transaction%') from pg_stat_activity where datname='catalog';" '\watch 1' |
  docker exec -i -e PGAPPNAME=s2sampler "$PG_CONTAINER" psql -U catalog -d postgres -q 2>/dev/null | grep --line-buffered -E '^[0-9]{10},' | { echo "ts_epoch,pg_conns,active,idle,idle_in_transaction,other"; cat; } > "$D/pgconn.csv" & SAMPLERS+=($!)
sleep 3

echo "== loadgen ($MODE r$R)"
docker run --rm --network "$NET" -v "$ROOT/bin/linux/loadgen:/loadgen:ro" -v "$ROOT/$D:/out" "$IMG" \
  /loadgen -http-addr "$API:8080" -concurrency "$CONC" -warmup "$WARMUP" -duration "$DURATION" -write-rate "$WRITE_RATE" -max-id "$MAX_ID" -repeat "$R" -out /out | tee "$D/loadgen.log"
sleep 2

echo "== остановка сэмплеров и API"
docker exec "$API" touch /tmp/tcp-sampler.stop; docker exec "$PG_CONTAINER" touch /tmp/tcp-sampler.stop
[ "$MODE" = s2b ] && { docker exec "$BOUNCER" touch /tmp/tcp-sampler.stop; docker exec "$BOUNCER" pkill psql || true; }
psqlc -d postgres -qc "select pg_terminate_backend(pid) from pg_stat_activity where application_name='s2sampler'" >/dev/null
sleep 2
docker stop -t 5 "$API" >/dev/null
docker logs "$API" > "$D/server.log" 2>&1
if [ "$MODE" = s2b ]; then
  docker exec -e PGPASSWORD "$BOUNCER" sh -c 'for q in "SHOW STATS" "SHOW POOLS" "SHOW CONFIG"; do echo "## $q"; echo "$q;" | psql -h /tmp -p 6432 -U catalog -d pgbouncer -A; done' > "$D/pgbouncer-show.txt" 2>&1 || true
  docker logs "$BOUNCER" 2>&1 | grep -v -i password > "$D/pgbouncer.log" || true
fi
for p in "${SAMPLERS[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true

psqlc -d catalog -c "select count(*) products, count(*) filter (where status='hidden') hidden, max(id) max_id, max(id)-$MAX_ID created_by_load from products" > "$D/rows-after.txt"
psqlc -d postgres -tA -c "select 'sessions_now', count(*) from pg_stat_activity" >> "$D/rows-after.txt"
python3 -I bench/sis3/s2-stats.py repeat "$D"
cleanup
