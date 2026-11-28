#!/usr/bin/env bash
# SIS #3, S2: полный цикл. Порядок: diag-s1 (3 повтора), затем честное чередование S2a r1, S2b r1, S2a r2, S2b r2, S2a r3, S2b r3.
# Между запусками run-s2.sh одинаково перезапускает контейнер БД и выдерживает остывание. Ничего параллельно не запускается.
set -euo pipefail
: "${PG_CONTAINER:?}" "${PG_PASSWORD:?}"
export PG_CONTAINER PG_PASSWORD
ROOT_OUT=${ROOT_OUT:-bench/results/sis3/s2}
for r in 1 2 3; do MODE=diag R=$r bench/sis3/run-s2.sh; done
for r in 1 2 3; do
  MODE=s2a R=$r bench/sis3/run-s2.sh
  MODE=s2b R=$r bench/sis3/run-s2.sh
done
for sub in diag-s1 s2a s2b; do ./bin/loadgen -aggregate "$ROOT_OUT/$sub" >/dev/null; done
python3 -I bench/sis3/s2-stats.py summary "$ROOT_OUT"
