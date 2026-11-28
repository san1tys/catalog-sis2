#!/usr/bin/env bash
# SIS #3, итоговый бенчмарк: полный цикл на стенде compose.final.yaml (make final-up final-seed final-run).
# A: замкнутый цикл, 16 читателей (пропускная способность);  B, C: фиксированный темп чтения 100 и 200 запросов/с (p95/p99 при равной нагрузке);
# D: проба профиля SIS #1 (штатная конфигурация): 1000/5000/10000 чтений/с + 20 записей/с.
# Порядок режимов чередуется по повторам (s0,std / std,s0 / s0,std). Результаты — $ROOT_OUT/{closed16,fixed100,fixed200,sis1-probe}/.
set -euo pipefail
: "${PG_PASSWORD:?}"
ROOT_OUT=${ROOT_OUT:-bench/results/sis3/final}
export PG_PASSWORD
run() { MODE=$1 R=$2 OUT=$3 "${@:4}" bash bench/sis3/run-final.sh; }
series() { # name, env...
  local name=$1; shift
  for r in 1 2 3; do
    if [ $((r % 2)) = 1 ]; then order="s0 std"; else order="std s0"; fi
    for m in $order; do env "$@" MODE=$m R=$r OUT=$ROOT_OUT/$name/$m bash bench/sis3/run-final.sh; done
  done
  for m in s0 std; do ./bin/loadgen -aggregate "$ROOT_OUT/$name/$m"; done
}
mkdir -p "$ROOT_OUT"
series closed16 READ_RATE=0
series fixed100 READ_RATE=100
series fixed200 READ_RATE=200
for rate in 1000 5000 10000; do
  reps="1"; [ "$rate" = 10000 ] && reps="1 2 3"
  for r in $reps; do
    env READ_RATE=$rate WRITE_RATE=20 DURATION=60s MODE=std R=$r OUT=$ROOT_OUT/sis1-probe/rate-$rate bash bench/sis3/run-final.sh
  done
  ./bin/loadgen -aggregate "$ROOT_OUT/sis1-probe/rate-$rate"
done
echo ALL_DONE
