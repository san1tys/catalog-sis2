#!/usr/bin/env bash
# SIS #3, S3 (outbox): futurecheck — вставка за пределом готовых партиций (падение до maintain, успех после, идемпотентность,
# одна партиция в EXPLAIN, данные не изменились). Работает на копии outbox_s3 из outbox_s3_seed_part. Рестарта контейнера нет.
# Результат: $OUT/futurecheck.txt. Пароль не печатается.
set -euo pipefail
: "${PG_CONTAINER:?}" "${PG_PASSWORD:?}"
NET=${NET:-catalog-sis3-internal}; IMG=${IMG:-alpine:3.20}; ROOT=$(pwd)
OUT=${OUT:-bench/results/sis3/s3}; case "$OUT" in /*) echo "OUT должен быть относительным путём" >&2; exit 2;; esac
mkdir -p "$OUT"
docker exec -i "$PG_CONTAINER" psql -U catalog -v ON_ERROR_STOP=1 -d postgres -qc 'DROP DATABASE IF EXISTS outbox_s3 WITH (FORCE)' -c 'CREATE DATABASE outbox_s3 TEMPLATE outbox_s3_seed_part'
export OUTBOX_PG_DSN="postgres://catalog:${PG_PASSWORD}@postgres:5432/outbox_s3?sslmode=disable"
set +e
docker run --rm --network "$NET" -e OUTBOX_PG_DSN -v "$ROOT/bin/linux/outboxbench:/outboxbench:ro" "$IMG" /outboxbench futurecheck | tee "$OUT/futurecheck.txt"
rc=${PIPESTATUS[0]}
exit "$rc"
