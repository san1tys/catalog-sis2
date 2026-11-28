#!/usr/bin/env bash
# SIS #3, S3 (outbox): полный цикл. Порядок вариантов чередуется: r1 plain,part; r2 part,plain; r3 plain,part. Ничего параллельно не запускается.
# Предусловие: bench/sis3/run-s3-seed.sh (эталонные базы и seed-checksum.txt), собранный bin/linux/outboxbench.
set -uo pipefail
: "${PG_CONTAINER:?}" "${PG_PASSWORD:?}"
export PG_CONTAINER PG_PASSWORD
OUT=${OUT:-bench/results/sis3/s3}
fail=0
run() { VARIANT=$1 R=$2 bench/sis3/run-s3.sh || { echo "ПОВТОР $1 r$2 ЗАВЕРШИЛСЯ С ОШИБКОЙ" >&2; fail=1; }; }
run plain 1; run part 1
run part 2;  run plain 2
run plain 3; run part 3
python3 -I bench/sis3/s3-stats.py "$OUT" || fail=1
exit $fail
