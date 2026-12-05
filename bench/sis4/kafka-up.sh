#!/usr/bin/env bash
# SIS #4: Kafka (KRaft, 1 узел), outbox-relay и cache-invalidator на kind-стенде catalog-sis4 (идемпотентно).
#  1) образы API (+ /catalog-events) и инструментов пересобираются и загружаются, Job migrate накатывает индексы S1
#     и таблицу product_outbox, Deployment API обновляется — через bench/sis4/kind-up.sh (логи в $STAND_OUT;
#     SKIP_API=1 — пропустить);
#  2) Redis — bench/sis4/redis-up.sh (SKIP_API=1), если его ещё нет;
#  3) образ apache/kafka загружается на узел kind, если его там нет; kubectl apply deploy/k8s/local/kafka.yaml,
#     ожидание брокера; топик catalog.product-events (3 партиции, RF 1) — kafka-topics.sh --if-not-exists;
#  4) kubectl apply deploy/k8s/events/ (outbox-relay, cache-invalidator); при новом образе API — rollout restart.
# Кэш у API этот скрипт НЕ включает (run-скрипты делают kubectl set env CATALOG_REDIS_ADDR=...).
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.3.1}
TOPIC=${TOPIC:-catalog.product-events}
PARTITIONS=${PARTITIONS:-3}
SKIP_API=${SKIP_API:-0}
need_cluster

if [ "$SKIP_API" != 1 ]; then
  echo "== 1. образы API/инструментов, migrate (индексы S1 + product_outbox), Deployment API (bench/sis4/kind-up.sh)"
  OUT=${STAND_OUT:-bench/results/sis4/kafka/stand} bash bench/sis4/kind-up.sh
fi

echo "== 2. Redis"
if k get deployment redis >/dev/null 2>&1; then k rollout status deployment/redis --timeout=120s; else SKIP_API=1 bash bench/sis4/redis-up.sh; fi

echo "== 3. Kafka ($KAFKA_IMAGE)"
if docker exec "$NODE" crictl inspecti "docker.io/$KAFKA_IMAGE" >/dev/null 2>&1; then
  echo "$KAFKA_IMAGE уже на узле"
else
  docker image inspect "$KAFKA_IMAGE" >/dev/null 2>&1 || docker pull "$KAFKA_IMAGE"
  if ! "$KIND" load docker-image "$KAFKA_IMAGE" --name "$CLUSTER" >/dev/null 2>&1; then
    TMP=$(mktemp -d -t catalog-sis4-kafka.XXXXXX)
    trap 'rm -f -- "${TMP:?}/image.tar"; rmdir -- "$TMP" 2>/dev/null || true' EXIT
    docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" "$KAFKA_IMAGE" -o "$TMP/image.tar"
    "$KIND" load image-archive "$TMP/image.tar" --name "$CLUSTER" >/dev/null
    rm -f -- "${TMP:?}/image.tar"
  fi
  echo "загружен $KAFKA_IMAGE"
fi
k apply -f "$LOCAL/kafka.yaml" >/dev/null
k rollout status statefulset/kafka --timeout=300s
kt() { k exec kafka-0 -c kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }
for _ in $(seq 1 60); do kt --list >/dev/null 2>&1 && break; sleep 2; done
kt --create --if-not-exists --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor 1
kt --describe --topic "$TOPIC"

echo "== 4. outbox-relay и cache-invalidator (deploy/k8s/events/)"
IMG_ID=$(docker image inspect -f '{{.Id}}' "$API_IMAGE")
k apply -f deploy/k8s/events/ >/dev/null
for d in outbox-relay cache-invalidator; do
  OLD_ID=$(k get deployment "$d" -o jsonpath='{.metadata.annotations.catalog-sis4/image-id}' 2>/dev/null || true)
  if [ -n "$OLD_ID" ] && [ "$OLD_ID" != "$IMG_ID" ]; then echo "$d: образ изменился — rollout restart"; k rollout restart "deployment/$d" >/dev/null; fi
  k annotate deployment "$d" --overwrite "catalog-sis4/image-id=$IMG_ID" >/dev/null
done
for d in outbox-relay cache-invalidator; do k rollout status "deployment/$d" --timeout=180s; done
k get pods -o wide
echo "KAFKA ГОТОВ: kubectl --context $KCTX -n $NS logs deploy/outbox-relay | deploy/cache-invalidator"
