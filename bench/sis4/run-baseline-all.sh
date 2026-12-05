#!/usr/bin/env bash
# SIS #4, базовый замер: три повтора bench/sis4/run-baseline.sh на 1 pod API (без Redis, Kafka и HPA),
# затем loadgen -aggregate (summary.csv, summary.md) и сводка ресурсов (stats.md). В конце Deployment
# возвращается к штатным 2 репликам (RESTORE_REPLICAS, 0 = оставить 1).
# Профиль (тот же — для сравнения после Redis): READ_RATE=500 WRITE_RATE=10 MAX_INFLIGHT=2000 WARMUP=15s DURATION=120s
# TIMEOUT=2.5s SEED=1 MAX_ID=1030927 HIDDEN=3.
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT=${OUT:-bench/results/sis4/baseline}
REPEATS=${REPEATS:-3}; RESTORE_REPLICAS=${RESTORE_REPLICAS:-2}
[ -x bin/loadgen ] || { echo "нет bin/loadgen (make sis4-build-tools)" >&2; exit 1; }
mkdir -p "$OUT"
for r in $(seq 1 "$REPEATS"); do R=$r OUT=$OUT bash bench/sis4/run-baseline.sh; done
./bin/loadgen -aggregate "$OUT"
python3 -I bench/sis4/baseline-stats.py series "$OUT" > /dev/null
echo "сводка: $OUT/summary.md, $OUT/stats.md"
if [ "$RESTORE_REPLICAS" != 0 ]; then
  . bench/sis4/k8s-lib.sh
  k scale deployment/catalog-api --replicas="$RESTORE_REPLICAS" >/dev/null
  k rollout status deployment/catalog-api --timeout=300s
fi
echo ALL_DONE
