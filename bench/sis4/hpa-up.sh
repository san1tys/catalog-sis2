#!/usr/bin/env bash
# SIS #4, HPA: подготовка kind-стенда catalog-sis4 к серии HPA (идемпотентно). Нужен стенд make sis4-kafka-up.
#  1) образ инструментов catalog-tools:sis4 пересобирается из bin/linux (loadgen с -stages) и загружается на узел;
#     образ API catalog-api:sis4 НЕ пересобирается: во всех режимах серии — один и тот же образ (ID пишется в stand.txt);
#  2) metrics-server v0.7.2 (deploy/k8s/local/metrics-server.yaml, --kubelet-insecure-tls для kind) в kube-system
#     кластера catalog-sis4: образ загружается на узел, kubectl apply, rollout status;
#  3) проверка доступности CPU-метрик: APIService Available, kubectl top nodes/pods, сырой ответ
#     /apis/metrics.k8s.io/v1beta1 (узел и pod namespace) → $OUT/metrics-check.txt.
# Все kubectl — только с --context kind-catalog-sis4 (namespace catalog-sis4 или kube-system для metrics-server).
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
OUT=${OUT:-bench/results/sis4/hpa}
MS_IMAGE=${MS_IMAGE:-registry.k8s.io/metrics-server/metrics-server:v0.7.2}
SKIP_TOOLS=${SKIP_TOOLS:-0}
need_cluster
for d in redis outbox-relay cache-invalidator; do k rollout status "deployment/$d" --timeout=60s >/dev/null || { echo "нет $d (make sis4-kafka-up)" >&2; exit 1; }; done
k rollout status statefulset/kafka --timeout=60s >/dev/null || { echo "нет Kafka (make sis4-kafka-up)" >&2; exit 1; }
mkdir -p "$OUT"
kc() { kubectl --context "$KCTX" "$@"; }
TMP=$(mktemp -d -t catalog-sis4-hpa.XXXXXX)
trap 'rm -f -- "${TMP:?}/image.tar"; rmdir -- "$TMP" 2>/dev/null || true' EXIT
# Как в kind-up.sh: kind load docker-image не справляется с мультиплатформенными образами Docker Desktop.
load_image() {
  if "$KIND" load docker-image "$1" --name "$CLUSTER" >/dev/null 2>&1; then echo "загружен $1"; return; fi
  docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" "$1" -o "$TMP/image.tar"
  "$KIND" load image-archive "$TMP/image.tar" --name "$CLUSTER" >/dev/null
  rm -f -- "${TMP:?}/image.tar"
  echo "загружен $1 (архив одной платформы)"
}

if [ "$SKIP_TOOLS" != 1 ]; then
  echo "== 1. образ инструментов $TOOLS_IMAGE (образ API не пересобирается)"
  for b in seed migrate loadgen catalog-events; do [ -x "bin/linux/$b" ] || { echo "нет bin/linux/$b (make sis4-build-tools)" >&2; exit 1; }; done
  docker build -q --provenance=false -t "$TOOLS_IMAGE" -f "$LOCAL/tools.Dockerfile" bin/linux >/dev/null
  load_image "$TOOLS_IMAGE"
fi
echo "образ API: $API_IMAGE $(docker image inspect -f '{{.Id}}' "$API_IMAGE"), на узле: $(docker exec "$NODE" crictl inspecti -o go-template --template '{{.status.id}}' "docker.io/library/$API_IMAGE" 2>/dev/null || echo '?')"

echo "== 2. metrics-server ($MS_IMAGE)"
if docker exec "$NODE" crictl inspecti "$MS_IMAGE" >/dev/null 2>&1; then echo "$MS_IMAGE уже на узле"; else
  docker image inspect "$MS_IMAGE" >/dev/null 2>&1 || docker pull "$MS_IMAGE"
  load_image "$MS_IMAGE"
fi
kc apply -f "$LOCAL/metrics-server.yaml" >/dev/null
kc -n kube-system rollout status deployment/metrics-server --timeout=180s
kc wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=120s >/dev/null

echo "== 3. проверка CPU-метрик → $OUT/metrics-check.txt"
for _ in $(seq 1 60); do kc top nodes >/dev/null 2>&1 && k top pods >/dev/null 2>&1 && break; sleep 2; done
{ echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ) проверка Metrics API (metrics-server) на kind-кластере $CLUSTER"
  echo "## kubectl get apiservice v1beta1.metrics.k8s.io"; kc get apiservice v1beta1.metrics.k8s.io
  echo "## metrics-server: образ и аргументы"
  kc -n kube-system get deploy metrics-server -o jsonpath='{.spec.template.spec.containers[0].image} {.spec.template.spec.containers[0].args}{"\n"}'
  echo "## kubectl top nodes"; kc top nodes
  echo "## kubectl -n $NS top pods"; k top pods
  echo "## kubectl get --raw /apis/metrics.k8s.io/v1beta1/nodes (usage, timestamp, window)"
  kc get --raw /apis/metrics.k8s.io/v1beta1/nodes | jq -c '.items[] | {name: .metadata.name, timestamp, window, usage}'
  echo "## kubectl get --raw /apis/metrics.k8s.io/v1beta1/namespaces/$NS/pods"
  kc get --raw "/apis/metrics.k8s.io/v1beta1/namespaces/$NS/pods" | jq -c '.items[] | {name: .metadata.name, timestamp, window, cpu: [.containers[].usage.cpu]}'
} > "$OUT/metrics-check.txt" 2>&1
cat "$OUT/metrics-check.txt"
echo "HPA-СТЕНД ГОТОВ"
