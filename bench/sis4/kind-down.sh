#!/usr/bin/env bash
# SIS #4: удалить ТОЛЬКО kind-кластер catalog-sis4 (узел, его PVC и контекст kind-catalog-sis4).
# Docker-тома и контейнеры SIS #3 и других проектов не затрагиваются.
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
if cluster_exists; then "$KIND" delete cluster --name "$CLUSTER"; else echo "кластера $CLUSTER нет"; fi
