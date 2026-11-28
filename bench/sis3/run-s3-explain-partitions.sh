#!/usr/bin/env bash
# SIS #3, S3 (outbox): план одной и той же выборки с фильтром по дате и без него + список реально читаемых партиций.
# Работает на outbox_s3 (variant=part, восстановить из outbox_s3_seed_part). Результат: $OUT/explain-partitions.{txt,md}.
set -euo pipefail
: "${PG_CONTAINER:?}"
OUT=${OUT:-bench/results/sis3/s3}; case "$OUT" in /*) echo "OUT должен быть относительным путём" >&2; exit 2;; esac
psqlc() { docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
mkdir -p "$OUT"
psqlc -d postgres -qc 'DROP DATABASE IF EXISTS outbox_s3 WITH (FORCE)' -c 'CREATE DATABASE outbox_s3 TEMPLATE outbox_s3_seed_part'
psqlc -d outbox_s3 -qc 'ANALYZE'
psqlc -d outbox_s3 < bench/sis3/explain-s3-partitions.sql > "$OUT/explain-partitions.txt"
TOTAL=$(psqlc -d outbox_s3 -tA -c "select count(*) from pg_inherits where inhparent='public.outbox_events'::regclass")
python3 -I bench/sis3/s3-explain-partitions.py "$OUT/explain-partitions.txt" "$TOTAL" > "$OUT/explain-partitions.md"
echo "готово: $OUT/explain-partitions.md"
