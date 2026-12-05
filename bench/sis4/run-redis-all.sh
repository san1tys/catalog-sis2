#!/usr/bin/env bash
# SIS #4, Redis cache-aside: серии замеров на том же kind-стенде и профиле, что базовый замер (1 pod API,
# READ_RATE=500 WRITE_RATE=10, WARMUP=15s DURATION=120s, SEED=1), через bench/sis4/run-baseline.sh с CACHE=on|off.
#   run-redis-all.sh uniform — $ROOT/uniform/repeat-{1,2,3}: профиль базового замера (GET равномерно по ~1 млн id), кэш включён;
#   run-redis-all.sh hot     — $ROOT/hot/{off,on}/repeat-{1,2,3}: парные прогоны на одинаковом горячем наборе
#                              (HOT_IDS id, HOT_PERCENT% GET), порядок off,on,off,on,off,on — дрейф стенда делится поровну;
#   run-redis-all.sh all     — обе серии.
# Каждый повтор: свежая копия catalog из catalog_seed, рестарт PostgreSQL, остывание, FLUSHALL Redis (холодный кэш).
# Затем loadgen -aggregate и baseline-stats.py series по каждой серии и сравнение bench/sis4/redis-compare.py
# ($ROOT/compare.md). В конце (и при ошибке/прерывании) Deployment возвращается в исходное состояние:
# без CATALOG_REDIS_ADDR/CATALOG_CACHE_TTL и RESTORE_REPLICAS (2) реплик; Redis остаётся.
# Базовый каталог bench/results/sis4/baseline/ не изменяется (только читается сравнением).
set -euo pipefail
cd "$(dirname "$0")/../.."
SERIES=${1:-all}
ROOT=${ROOT:-bench/results/sis4/redis}
REPEATS=${REPEATS:-3}; RESTORE_REPLICAS=${RESTORE_REPLICAS:-2}
export CACHE_TTL=${CACHE_TTL:-60s} REDIS_ADDR=${REDIS_ADDR:-redis:6379}
HOT_IDS=${HOT_IDS:-1000}; HOT_PERCENT=${HOT_PERCENT:-90}; HOT_SEED=${HOT_SEED:-42}
case "$SERIES" in uniform|hot|all) ;; *) echo "usage: $0 uniform|hot|all" >&2; exit 2;; esac
case "$ROOT" in *sis4/baseline*) echo "ROOT=$ROOT указывает в базовый каталог — отказ" >&2; exit 2;; esac
[ -x bin/loadgen ] || { echo "нет bin/loadgen (make sis4-build-tools)" >&2; exit 1; }
. bench/sis4/k8s-lib.sh
need_cluster
k rollout status deployment/redis --timeout=60s >/dev/null || { echo "нет Redis на стенде (make sis4-redis-up)" >&2; exit 1; }
restore() {
  local rc=$?
  echo "== восстановление Deployment: без Redis env, replicas=$RESTORE_REPLICAS"
  k set env deployment/catalog-api CATALOG_REDIS_ADDR- CATALOG_CACHE_TTL- >/dev/null || true
  if [ "$RESTORE_REPLICAS" != 0 ]; then
    k scale deployment/catalog-api --replicas="$RESTORE_REPLICAS" >/dev/null || true
    k rollout status deployment/catalog-api --timeout=300s || true
  fi
  exit "$rc"
}
trap restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -p "$ROOT"
t0=$(date +%s)

if [ "$SERIES" = uniform ] || [ "$SERIES" = all ]; then
  for r in $(seq 1 "$REPEATS"); do
    echo "######## uniform, кэш on, повтор $r/$REPEATS"
    CACHE=on HOT_IDS=0 R=$r OUT="$ROOT/uniform" bash bench/sis4/run-baseline.sh
  done
  ./bin/loadgen -aggregate "$ROOT/uniform" > /dev/null
  python3 -I bench/sis4/baseline-stats.py series "$ROOT/uniform" > /dev/null
fi

if [ "$SERIES" = hot ] || [ "$SERIES" = all ]; then
  for r in $(seq 1 "$REPEATS"); do
    for m in off on; do
      echo "######## hot (HOT_IDS=$HOT_IDS HOT_PERCENT=$HOT_PERCENT HOT_SEED=$HOT_SEED), кэш $m, повтор $r/$REPEATS"
      CACHE=$m HOT_IDS=$HOT_IDS HOT_PERCENT=$HOT_PERCENT HOT_SEED=$HOT_SEED R=$r OUT="$ROOT/hot/$m" bash bench/sis4/run-baseline.sh
    done
  done
  for m in off on; do
    ./bin/loadgen -aggregate "$ROOT/hot/$m" > /dev/null
    python3 -I bench/sis4/baseline-stats.py series "$ROOT/hot/$m" > /dev/null
  done
fi

python3 -I bench/sis4/redis-compare.py --root "$ROOT" > /dev/null
echo "сводки: $ROOT/*/summary.md, $ROOT/*/stats.md; сравнение: $ROOT/compare.md; длительность $(( ($(date +%s) - t0) / 60 )) мин"
echo ALL_DONE
