#!/usr/bin/env bash
# Точка входа реплики. Пустой том → pg_basebackup с primary (-R пишет standby.signal и primary_conninfo,
# -C -S создаёт слот s4_replica); непустой (рестарт) → просто запуск postgres как standby.
set -euo pipefail
PGDATA=${PGDATA:-/var/lib/postgresql/data}
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "s4-replica: пустой том, pg_basebackup с ${PRIMARY_HOST}"
  mkdir -p "$PGDATA"; chown postgres:postgres "$PGDATA"; chmod 700 "$PGDATA"
  PGPASSWORD="$REPL_PASSWORD" gosu postgres pg_basebackup \
    -h "$PRIMARY_HOST" -U replicator -D "$PGDATA" -X stream -R -C -S s4_replica -c fast
fi
exec gosu postgres postgres
