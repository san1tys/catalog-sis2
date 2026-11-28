#!/usr/bin/env bash
# SIS #3, S3 (outbox): эталонные базы outbox_s3_seed_plain и outbox_s3_seed_part с ОДИНАКОВЫМИ данными (общий anchor и seed ГПСЧ).
# Сверка md5 между вариантами; результат — bench/results/sis3/s3/seed-checksum.txt. Пароль не печатается и не пишется.
# Нужны: PG_PASSWORD, PG_PORT (по умолчанию 5433, контейнер БД запущен). Клиент — на хосте (seed не замеряется).
set -euo pipefail
: "${PG_PASSWORD:?}"
PG_PORT=${PG_PORT:-5433}; EVENTS=${EVENTS:-1400000}; SEED=${SEED:-1}
OUT=${OUT:-bench/results/sis3/s3}; mkdir -p "$OUT"
export OUTBOX_ADMIN_DSN="postgres://catalog:${PG_PASSWORD}@127.0.0.1:${PG_PORT}/postgres?sslmode=disable"
ANCHOR=${ANCHOR:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}
go build -o bin/outboxbench ./cmd/outboxbench
: > "$OUT/seed.log"
for v in plain part; do
  ./bin/outboxbench seed -variant "$v" -db "outbox_s3_seed_$v" -events "$EVENTS" -anchor "$ANCHOR" -seed "$SEED" | tee -a "$OUT/seed.log"
done
for v in plain part; do
  OUTBOX_PG_DSN="$OUTBOX_ADMIN_DSN" ./bin/outboxbench checksum -db "outbox_s3_seed_$v" > "$OUT/seed-checksum-$v.txt"
done
if ! cmp -s "$OUT/seed-checksum-plain.txt" "$OUT/seed-checksum-part.txt"; then echo "CHECKSUM plain != part" >&2; exit 1; fi
{ echo "# count|pending|pending_old|processed_old|processed_not_old|md5_all|md5_pending|md5_pending_old"; cat "$OUT/seed-checksum-plain.txt"; } > "$OUT/seed-checksum.txt"
rm "$OUT/seed-checksum-plain.txt" "$OUT/seed-checksum-part.txt"
echo "anchor=$ANCHOR events=$EVENTS seed=$SEED" >> "$OUT/seed.log"
docker exec "$PG_CONTAINER" psql -U catalog -d postgres -tA -c "select datname||' '||pg_size_pretty(pg_database_size(datname)) from pg_database where datname like 'outbox_s3%' order by 1" 2>/dev/null >> "$OUT/seed.log" || true
echo "seed ok, checksum plain == part"; cat "$OUT/seed-checksum.txt"
