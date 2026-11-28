#!/usr/bin/env bash
# SIS #3, S4: поднять primary и standby с нуля (новый Compose-проект, новые тома) и дождаться streaming/async.
# Использование: bench/sis3/s4-replica-up.sh [up|down]; переменные: S4_PROJECT, PG_PASSWORD, S4_REPL_PASSWORD, S4_PRIMARY_PORT, S4_REPLICA_PORT.
# down удаляет контейнеры и тома ТОЛЬКО проекта S4_PROJECT.
set -euo pipefail
cd "$(dirname "$0")/../.."
export S4_PROJECT=${S4_PROJECT:-catalog-sis3-s4f}
export PG_PASSWORD=${PG_PASSWORD:-catalog}
dc() { docker compose -f compose.s4.yaml -p "$S4_PROJECT" "$@"; }
case "${1:-up}" in
  down) dc down --volumes; exit 0 ;;
  up) ;;
  *) echo "использование: $0 [up|down]" >&2; exit 2 ;;
esac
dc up -d --wait
P=$S4_PROJECT-primary
for i in $(seq 1 60); do
  [ "$(docker exec "$P" psql -U catalog -d postgres -tA -c "select count(*) from pg_stat_replication where state='streaming' and sync_state='async'")" = 1 ] && break
  [ "$i" = 60 ] && { echo "реплика не перешла в streaming/async" >&2; exit 1; }
  sleep 1
done
docker exec "$P" psql -U catalog -d postgres -c "select application_name, client_addr, state, sync_state from pg_stat_replication"
echo "s4 стенд готов: primary=$P replica=$S4_PROJECT-replica сеть=${S4_PROJECT}_default"
