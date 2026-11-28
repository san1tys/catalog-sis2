#!/usr/bin/env bash
# SIS #3, S4: полный цикл. Чередование primary r1, replica r1, primary r2, replica r2, primary r3, replica r3; затем сводка.
set -euo pipefail
: "${PG_CONTAINER:?}" "${REPLICA_CONTAINER:?}" "${PG_PASSWORD:?}"
export PG_CONTAINER REPLICA_CONTAINER PG_PASSWORD
ROOT_OUT=${ROOT_OUT:-bench/results/sis3/s4}
for r in 1 2 3; do
  MODE=primary R=$r bench/sis3/run-s4.sh
  MODE=replica R=$r bench/sis3/run-s4.sh
done
for m in primary replica; do ./bin/loadgen -aggregate "$ROOT_OUT/$m" >/dev/null; done
python3 -I bench/sis3/s4-stats.py summary "$ROOT_OUT"
