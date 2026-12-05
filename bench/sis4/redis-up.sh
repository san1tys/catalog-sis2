#!/usr/bin/env bash
# SIS #4: Redis для cache-aside на kind-стенде catalog-sis4 (идемпотентно).
#  1) образы API и инструментов пересобираются и загружаются, Deployment обновляется — через bench/sis4/kind-up.sh
#     (seed пропускается по checksum; логи migrate — в $STAND_OUT, по умолчанию bench/results/sis4/redis/stand;
#     SKIP_API=1 — пропустить этот шаг);
#  2) образ redis:7-alpine (docker pull, если его нет локально) загружается на узел kind, если его там нет;
#  3) kubectl apply -f deploy/k8s/local/redis.yaml (Deployment + Service redis:6379), rollout status, PING.
# Кэш у API этот скрипт НЕ включает: его включают run-скрипты (CACHE=on) или вручную
#   kubectl --context kind-catalog-sis4 -n catalog-sis4 set env deployment/catalog-api CATALOG_REDIS_ADDR=redis:6379 CATALOG_CACHE_TTL=60s
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
REDIS_IMAGE=${REDIS_IMAGE:-redis:7-alpine}
SKIP_API=${SKIP_API:-0}
need_cluster

if [ "$SKIP_API" != 1 ]; then
  echo "== 1. образы API/инструментов и Deployment (bench/sis4/kind-up.sh)"
  # Логи seed/migrate — в каталог Redis-серий, чтобы не перезаписывать bench/results/sis4/k8s/.
  OUT=${STAND_OUT:-bench/results/sis4/redis/stand} bash bench/sis4/kind-up.sh
fi

echo "== 2. образ $REDIS_IMAGE"
if docker exec "$NODE" crictl inspecti "docker.io/library/$REDIS_IMAGE" >/dev/null 2>&1; then
  echo "$REDIS_IMAGE уже на узле"
else
  docker image inspect "$REDIS_IMAGE" >/dev/null 2>&1 || docker pull "$REDIS_IMAGE"
  if ! "$KIND" load docker-image "$REDIS_IMAGE" --name "$CLUSTER" >/dev/null 2>&1; then
    # Мультиплатформенный образ из containerd-хранилища Docker Desktop: архив одной платформы (как в kind-up.sh).
    TMP=$(mktemp -d -t catalog-sis4-redis.XXXXXX)
    trap 'rm -f -- "${TMP:?}/image.tar"; rmdir -- "$TMP" 2>/dev/null || true' EXIT
    docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" "$REDIS_IMAGE" -o "$TMP/image.tar"
    "$KIND" load image-archive "$TMP/image.tar" --name "$CLUSTER" >/dev/null
  fi
  echo "загружен $REDIS_IMAGE"
fi

echo "== 3. Redis (deploy/k8s/local/redis.yaml)"
k apply -f "$LOCAL/redis.yaml" >/dev/null
k rollout status deployment/redis --timeout=180s
echo "PING: $(k exec deploy/redis -c redis -- redis-cli ping | tr -d '\r')"
echo "Redis: $(k exec deploy/redis -c redis -- redis-cli INFO server | tr -d '\r' | awk -F: '/^redis_version/{print "redis_version=" $2}')," \
     "maxmemory=$(k exec deploy/redis -c redis -- redis-cli CONFIG GET maxmemory | tail -1 | tr -d '\r')," \
     "policy=$(k exec deploy/redis -c redis -- redis-cli CONFIG GET maxmemory-policy | tail -1 | tr -d '\r')"
echo "API: CATALOG_REDIS_ADDR=$(k get deployment catalog-api -o json | jq -r '[.spec.template.spec.containers[0].env[]? | select(.name=="CATALOG_REDIS_ADDR") | .value] | first // "не задан (кэш выключен)"')"
echo "REDIS ГОТОВ"
