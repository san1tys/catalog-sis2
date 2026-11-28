#!/usr/bin/env bash
# SIS #3, S4: проверка маршрутизации и read-your-writes на живой реплике (не замер). Результат: bench/results/sis3/s4/verify/.
# OUT (каталог результатов), NET, API, N переопределяются окружением. Нужны: PG_CONTAINER, REPLICA_CONTAINER, PG_PASSWORD, bin/linux/server. Пишет в рабочую базу catalog (N товаров), перед замерами она восстанавливается.
set -euo pipefail
: "${PG_CONTAINER:?}" "${REPLICA_CONTAINER:?}" "${PG_PASSWORD:?}"
NET=${NET:-catalog-sis3-internal}; N=${N:-40}; API=${API:-catalog-sis3-api}; OUT=${OUT:-bench/results/sis3/s4/verify}; ROOT=$(pwd)
mkdir -p "$OUT"
export CATALOG_PG_DSN="postgres://catalog:${PG_PASSWORD}@postgres:5432/catalog?sslmode=disable"
export CATALOG_PG_REPLICA_DSN="postgres://catalog:${PG_PASSWORD}@postgres-replica:5432/catalog?sslmode=disable"
export PGPASSWORD="$PG_PASSWORD"
SNAP="select xact_commit, tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted from pg_stat_database where datname='catalog'"
snap() { docker exec -i "$1" psql -U catalog -d postgres -tA -F, -c "$SNAP"; }
docker rm -f "$API" >/dev/null 2>&1 || true
trap 'docker rm -f "$API" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$API" --network "$NET" -p 127.0.0.1:18080:8080 -e CATALOG_PG_DSN -e CATALOG_PG_REPLICA_DSN \
  -v "$ROOT/bin/linux/server:/server:ro" alpine:3.20 /server -store postgres -http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051 -pg-pool -pg-max-conns 20 -pg-diag >/dev/null
sleep 3
snap "$PG_CONTAINER" > "$OUT/primary-before.csv"; snap "$REPLICA_CONTAINER" > "$OUT/replica-before.csv"
python3 -I bench/sis3/s4-verify.py http://127.0.0.1:18080 "$N" "$OUT/read-your-writes.json" > "$OUT/read-your-writes.log"
# публичные чтения серией: должны уйти только на replica
for i in $(seq 1 50); do curl -s -o /dev/null "http://127.0.0.1:18080/v1/products/$((i+10))"; curl -s -o /dev/null "http://127.0.0.1:18080/v1/search?category=3&limit=24"; curl -s -o /dev/null http://127.0.0.1:18080/v1/categories; done
snap "$PG_CONTAINER" > "$OUT/primary-after.csv"; snap "$REPLICA_CONTAINER" > "$OUT/replica-after.csv"
docker exec "$REPLICA_CONTAINER" psql -U catalog -d postgres -tA -c "select 'replica_in_recovery='||pg_is_in_recovery()" > "$OUT/replica-state.txt"
# запись на replica невозможна (read-only standby)
docker exec "$REPLICA_CONTAINER" psql -U catalog -d catalog -c "insert into categories(slug,name) values ('x','x')" >> "$OUT/replica-state.txt" 2>&1 || true
docker stop -t 5 "$API" >/dev/null; docker logs "$API" > "$OUT/server.log" 2>&1
grep route-stats "$OUT/server.log" > "$OUT/route-stats.txt" || true
cat "$OUT/route-stats.txt" "$OUT/replica-state.txt"
