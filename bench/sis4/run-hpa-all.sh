#!/usr/bin/env bash
# SIS #4, HPA: серия — одинаковый ступенчатый прогон в трёх режимах подряд (bench/sis4/run-hpa.sh):
# MODES (по умолчанию "one-pod fixed hpa"), REPEATS повторов (1 — каталоги $ROOT/<режим>/, больше — $ROOT/<режим>/repeat-<r>/;
# при нескольких повторах режимы чередуются внутри повтора, дрейф стенда распределяется поровну).
# Расписание и профиль — переменные run-hpa.sh (STAGES, WARMUP, HOT_*, SEED ...), одинаковые для всех режимов.
# После каждого прогона raw.csv сжимается в raw.csv.gz (hpa-stats.py читает оба). В конце — hpa-compare.py → $ROOT/compare.md.
set -euo pipefail
cd "$(dirname "$0")/../.."
ROOT=${ROOT:-bench/results/sis4/hpa}
MODES=${MODES:-one-pod fixed hpa}
REPEATS=${REPEATS:-1}
MAXR=$(awk '/^ *maxReplicas:/{print $2; exit}' "${HPA_MANIFEST:-deploy/k8s/hpa/hpa.yaml}")
for r in $(seq 1 "$REPEATS"); do
  for m in $MODES; do
    label=$m; [ "$m" != fixed ] || label="fixed-$MAXR"
    out="$ROOT/$label"; [ "$REPEATS" = 1 ] || out="$ROOT/$label/repeat-$r"
    echo "######## $(date -u +%H:%M:%S) повтор $r, режим $label → $out"
    MODE=$m OUT=$out bash bench/sis4/run-hpa.sh
    [ ! -f "$out/raw.csv" ] || gzip -f -9 "$out/raw.csv"
  done
done
python3 -I bench/sis4/hpa-compare.py --root "$ROOT"
