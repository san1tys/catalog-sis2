#!/usr/bin/env bash
# Выполняется один раз при первой инициализации тома primary (docker-entrypoint-initdb.d):
# роль репликации и правило pg_hba для replication-соединений из сети Compose-проекта.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres -v rp="$REPL_PASSWORD" <<'SQL'
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD :'rp';
SQL
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
