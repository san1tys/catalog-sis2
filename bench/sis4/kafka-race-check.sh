#!/usr/bin/env bash
# SIS #4, Kafka: проверка гонки «параллельный GET кладёт в кэш старую версию после инвалидации» на ДВУХ pod API.
# Нужен стенд make sis4-kafka-up (Kafka, outbox-relay, cache-invalidator, Redis).
#  1) API: 2 реплики с кэшем (CATALOG_REDIS_ADDR), инвалидация в запросе записи ВЫКЛЮЧЕНА
#     (CATALOG_CACHE_WRITE_INVALIDATE=false) — карточки инвалидирует только consumer событий outbox → Kafka;
#     CATALOG_CACHE_FILL_DELAY=$FILL_DELAY (пауза между чтением PostgreSQL и SET; >0 расширяет окно гонки);
#  2) Redis FLUSHALL; в pod catalog-toolbox: catalog-events race — READERS читателей на КАЖДЫЙ pod (по IP pod,
#     мимо Service) и по писателю на товар (COUNT товаров × ROUNDS PATCH, поочерёдно через оба pod), аудитор ключей
#     Redis каждые 2 мс. Нарушения: GET, начатый после того, как инвалидация версии V видна в Redis, вернул < V;
#     карточка < V в Redis после этого; финальное расхождение pod/Redis с PostgreSQL;
#  3) счётчики: cache-stats обоих pod (set_skipped_stale — отклонённые условные SET старых версий), /stats
#     relay и consumer, kafka-consumer-groups --describe. Результат — $OUT/.
# В конце (и при ошибке) у Deployment API снимаются переменные кэша, replicas=$RESTORE_REPLICAS.
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
FILL_DELAY=${FILL_DELAY:-0s}
OUT=${OUT:-bench/results/sis4/kafka/race/fill-delay-$FILL_DELAY}
READERS=${READERS:-8}; COUNT=${COUNT:-8}; ROUNDS=${ROUNDS:-25}; IDS=${IDS:-300001-300200}
CACHE_TTL=${CACHE_TTL:-60s}; RESTORE_REPLICAS=${RESTORE_REPLICAS:-2}
need_cluster
for d in redis outbox-relay cache-invalidator; do k rollout status "deployment/$d" --timeout=60s >/dev/null || { echo "нет $d (make sis4-kafka-up)" >&2; exit 1; }; done
k rollout status statefulset/kafka --timeout=60s >/dev/null || { echo "нет Kafka (make sis4-kafka-up)" >&2; exit 1; }
mkdir -p "$OUT"
rm -f -- "$OUT"/{console.txt,summary.json,updates.csv,violations.csv,api-*.log,relay-stats.json,consumer-stats.json,consumer-group.txt,stand.txt}
exec > >(tee "$OUT/console.txt") 2>&1
restore() {
  local rc=$?
  toolbox_down
  echo "== восстановление: API без переменных кэша, replicas=$RESTORE_REPLICAS"
  k set env deployment/catalog-api CATALOG_REDIS_ADDR- CATALOG_CACHE_TTL- CATALOG_CACHE_WRITE_INVALIDATE- CATALOG_CACHE_FILL_DELAY- >/dev/null || true
  k scale deployment/catalog-api --replicas="$RESTORE_REPLICAS" >/dev/null || true
  k rollout status deployment/catalog-api --timeout=300s >/dev/null || true
  exit "$rc"
}
trap restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "== $(date -u +%Y-%m-%dT%H:%M:%SZ) race-check на $KCTX/$NS: FILL_DELAY=$FILL_DELAY READERS=$READERS/pod COUNT=$COUNT ROUNDS=$ROUNDS"
echo "== 1. API: 2 pod, кэш включён, инвалидация только через Kafka"
k set env deployment/catalog-api CATALOG_REDIS_ADDR=redis:6379 CATALOG_CACHE_TTL="$CACHE_TTL" CATALOG_CACHE_WRITE_INVALIDATE=false CATALOG_CACHE_FILL_DELAY="$FILL_DELAY" >/dev/null
k scale deployment/catalog-api --replicas=2 >/dev/null
k rollout status deployment/catalog-api --timeout=300s >/dev/null
for _ in $(seq 1 60); do [ "$(api_pods | wc -l | tr -d ' ')" = 2 ] && break; sleep 1; done
mapfile -t PODS < <(api_pods)
[ "${#PODS[@]}" = 2 ] || { echo "ожидалось 2 готовых pod API, есть: ${PODS[*]}"; exit 1; }
TARGETS=""
for p in "${PODS[@]}"; do
  ip=$(k get pod "$p" -o jsonpath='{.status.podIP}'); TARGETS="${TARGETS:+$TARGETS,}$ip:8080"
  line=$(k logs "$p" | grep -m1 'cache: включён' || true)
  grep -q 'только consumer событий' <<<"$line" || { echo "pod $p: инвалидация в запросе записи не выключена: $line"; exit 1; }
  echo "pod $p ($ip): $line"
done
k exec deploy/redis -c redis -- redis-cli FLUSHALL >/dev/null
toolbox_up
{ echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ) fill_delay=$FILL_DELAY readers_per_pod=$READERS count=$COUNT rounds=$ROUNDS ids=$IDS cache_ttl=$CACHE_TTL"
  echo "api_pods=${PODS[*]} targets=$TARGETS"
  for d in outbox-relay cache-invalidator; do echo "$d=$(k get deploy "$d" -o jsonpath='{.spec.template.spec.containers[0].args}')"; done
  echo "kafka=$(k get pod kafka-0 -o jsonpath='{.status.containerStatuses[0].image}') api_image=$(k get pod "${PODS[0]}" -o jsonpath='{.status.containerStatuses[0].imageID}')"
} > "$OUT/stand.txt"

echo "== 2. race: ${READERS} читателей на pod, ${COUNT} писателей × ${ROUNDS} PATCH"
set +e
k exec catalog-toolbox -- catalog-events race -targets "$TARGETS" -ids "$IDS" -count "$COUNT" -readers "$READERS" -rounds "$ROUNDS" -out /tmp/race
RC=$?
set -e
for f in summary.json updates.csv violations.csv; do k exec catalog-toolbox -- cat "/tmp/race/$f" > "$OUT/$f" 2>/dev/null || true; done

echo "== 3. счётчики (cache-stats печатается раз в 10 с — ждём свежую строку)"
sleep 11
for p in "${PODS[@]}"; do k logs "$p" > "$OUT/api-$p.log" 2>&1; echo "$p: $(grep '^cache-stats' "$OUT/api-$p.log" | tail -1)"; done
for d in outbox-relay cache-invalidator; do
  ip=$(k get pods -l "app.kubernetes.io/name=$d" -o jsonpath='{.items[0].status.podIP}')
  f=relay-stats.json; [ "$d" = cache-invalidator ] && f=consumer-stats.json
  k exec catalog-toolbox -- wget -qO- "http://$ip:8081/stats" > "$OUT/$f"; echo "$d: $(cat "$OUT/$f")"
done
k exec kafka-0 -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group catalog-cache-invalidator > "$OUT/consumer-group.txt" 2>&1 || true
cat "$OUT/consumer-group.txt"
jq -c '{result, updates, reads_total, read_errors, violations, stale_before_invalidation_total, invalidation_delay_ms}' "$OUT/summary.json" 2>/dev/null || true
if [ "$RC" = 0 ]; then echo "РЕЗУЛЬТАТ: PASS"; else echo "РЕЗУЛЬТАТ: FAIL (код $RC)"; exit 1; fi
