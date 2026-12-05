#!/usr/bin/env bash
# SIS #4, Kafka: отказ Kafka или Redis под смешанной нагрузкой (чтение + запись) на kind-стенде catalog-sis4.
#   FAULT=kafka — StatefulSet kafka scale 0 на FAULT_FOR секунд, затем scale 1 (данные на PVC сохраняются);
#   FAULT=redis — Deployment redis scale 0 на FAULT_FOR секунд, затем scale 1 (кэш пуст: без персистентности).
# Нужен стенд make sis4-kafka-up. Последовательность:
#   1) API scale 0, outbox-relay scale 0; catalog = свежая копия catalog_seed (как в базовом замере), Job migrate
#      (индексы S1 + product_outbox); Redis FLUSHALL; API: 2 pod с кэшем (CATALOG_REDIS_ADDR, TTL $CACHE_TTL;
#      инвалидация в запросе записи включена — штатная настройка); relay scale 1;
#   2) сэмплеры раз в 1 с: outbox.csv (неопубликованные строки и возраст старейшей — psql в pod PostgreSQL),
#      lag.csv (lag consumer group — catalog-events lag в pod toolbox), stats.jsonl (/stats relay и consumer раз в 2 с),
#      events.csv (моменты отказа и восстановления, UnixMs);
#   3) loadgen (pod toolbox, Service catalog-api:8080): READ_RATE чтений/с open-loop + WRITE_RATE записей/с,
#      горячий набор HOT_IDS/HOT_PERCENT (как серия Redis hot — кэш реально участвует); через FAULT_AT с от начала
#      окна измерения — отказ, через FAULT_FOR с — восстановление;
#   4) после окончания нагрузки сэмплеры работают, пока очередь outbox и lag не опустеют (не дольше DRAIN_MAX с);
#   5) логи pod API/relay/consumer, kafka-consumer-groups, сводка outbox; bench/sis4/kafka-faults-stats.py —
#      фазы до/во время/после, ошибки по типам, латентность, пик outbox и lag, время разбора очереди.
# Результат — $OUT/. В конце (и при ошибке) Kafka/Redis возвращаются к 1 реплике, API — без переменных кэша,
# RESTORE_REPLICAS (2) реплик, relay — 1 реплика.
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
FAULT=${FAULT:?FAULT=kafka|redis}
case "$FAULT" in kafka|redis) ;; *) echo "FAULT должен быть kafka или redis" >&2; exit 2;; esac
OUT=${OUT:-bench/results/sis4/kafka/faults/$FAULT}
READ_RATE=${READ_RATE:-400}; WRITE_RATE=${WRITE_RATE:-50}; MAX_INFLIGHT=${MAX_INFLIGHT:-2000}
WARMUP=${WARMUP:-15}; DURATION=${DURATION:-240}; TIMEOUT=${TIMEOUT:-2.5s}; SEED=${SEED:-1}
FAULT_AT=${FAULT_AT:-60}; FAULT_FOR=${FAULT_FOR:-90}; DRAIN_MAX=${DRAIN_MAX:-300}
HOT_IDS=${HOT_IDS:-1000}; HOT_PERCENT=${HOT_PERCENT:-90}; HOT_SEED=${HOT_SEED:-42}
MAX_ID=${MAX_ID:-1030927}; HIDDEN=${HIDDEN:-3}; CACHE_TTL=${CACHE_TTL:-60s}; RESTORE_REPLICAS=${RESTORE_REPLICAS:-2}
TOPIC=catalog.product-events; GROUP=catalog-cache-invalidator
need_cluster
for d in redis outbox-relay cache-invalidator; do k rollout status "deployment/$d" --timeout=60s >/dev/null || { echo "нет $d (make sis4-kafka-up)" >&2; exit 1; }; done
k rollout status statefulset/kafka --timeout=60s >/dev/null || { echo "нет Kafka (make sis4-kafka-up)" >&2; exit 1; }
mkdir -p "$OUT"
for f in console.txt params.json raw.csv summary.json error-samples.json loadgen.log events.csv outbox.csv lag.csv stats.jsonl \
         run-params.txt stand.txt checksum-before.txt migrate.log outbox-final.txt consumer-group-before.txt consumer-group-after.txt \
         relay.log consumer.log redis-info-after.txt phases.md phases.json timeline.csv; do rm -f -- "$OUT/$f"; done
rm -f -- "$OUT"/api-*.log
exec > >(tee "$OUT/console.txt") 2>&1

SAMPLERS=()
stop_samplers() { local p; [ -n "${SAMPLERS[*]:-}" ] || return 0
  for p in "${SAMPLERS[@]}"; do kill_tree "$p"; wait "$p" 2>/dev/null || true; done; SAMPLERS=()
  # psql сэмплера переживает обрыв kubectl exec — завершаем его backend; процессы в toolbox уйдут вместе с pod.
  kp -d postgres -qc "select pg_terminate_backend(pid) from pg_stat_activity where application_name='sis4outbox'" >/dev/null 2>&1 || true; }
LG_PID=""
restore() {
  local rc=$?
  stop_samplers
  [ -z "$LG_PID" ] || { kill_tree "$LG_PID"; wait "$LG_PID" 2>/dev/null || true; }
  echo "== восстановление: Kafka и Redis — 1 реплика, relay — 1, API без переменных кэша, replicas=$RESTORE_REPLICAS"
  k scale statefulset/kafka --replicas=1 >/dev/null || true
  k scale deployment/redis --replicas=1 >/dev/null || true
  k scale deployment/outbox-relay --replicas=1 >/dev/null || true
  k set env deployment/catalog-api CATALOG_REDIS_ADDR- CATALOG_CACHE_TTL- >/dev/null || true
  k scale deployment/catalog-api --replicas="$RESTORE_REPLICAS" >/dev/null || true
  k rollout status statefulset/kafka --timeout=300s >/dev/null || true
  k rollout status deployment/redis --timeout=120s >/dev/null || true
  k rollout status deployment/catalog-api --timeout=300s >/dev/null || true
  toolbox_down
  exit "$rc"
}
trap restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
now_ms() { perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'; }   # BSD date на macOS не знает %N
ev() { echo "$(now_ms),$1" >> "$OUT/events.csv"; echo "   [$(date -u +%H:%M:%S)] $1"; }
echo "ts_ms,event" > "$OUT/events.csv"

echo "== $(date -u +%Y-%m-%dT%H:%M:%SZ) отказ $FAULT под нагрузкой: read_rate=$READ_RATE write_rate=$WRITE_RATE warmup=${WARMUP}s duration=${DURATION}s, отказ на ${FAULT_AT}..$((FAULT_AT + FAULT_FOR)) с окна измерения"
echo "== 1. свежая копия catalog, migrate, API 2 pod с кэшем"
k scale deployment/catalog-api --replicas=0 >/dev/null
k scale deployment/outbox-relay --replicas=0 >/dev/null
k wait --for=delete pod -l app.kubernetes.io/name=catalog-api --timeout=120s >/dev/null 2>&1 || true
k wait --for=delete pod -l app.kubernetes.io/name=outbox-relay --timeout=60s >/dev/null 2>&1 || true
k set env deployment/catalog-api CATALOG_REDIS_ADDR=redis:6379 CATALOG_CACHE_TTL="$CACHE_TTL" CATALOG_CACHE_WRITE_INVALIDATE- CATALOG_CACHE_FILL_DELAY- >/dev/null
kp -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
kp -d catalog -tA -F'|' < bench/results/sis3/checksum.sql > "$OUT/checksum-before.txt"
[ "$(tr -d '\n' < "$OUT/checksum-before.txt")" = "$EXPECT_CHECKSUM" ] || { echo "CHECKSUM НЕ СОВПАЛ" >&2; exit 1; }
run_job "$LOCAL/migrate-job.yaml" catalog-migrate 10m "$OUT/migrate.log"
cat "$OUT/migrate.log"
kp -d catalog -qc 'CHECKPOINT'
k exec deploy/redis -c redis -- redis-cli FLUSHALL >/dev/null
k scale deployment/catalog-api --replicas=2 >/dev/null
k scale deployment/outbox-relay --replicas=1 >/dev/null
k rollout status deployment/catalog-api --timeout=300s >/dev/null
k rollout status deployment/outbox-relay --timeout=120s >/dev/null
for _ in $(seq 1 60); do [ "$(api_pods | wc -l | tr -d ' ')" = 2 ] && break; sleep 1; done
mapfile -t PODS < <(api_pods)
for p in "${PODS[@]}"; do echo "pod $p: $(k logs "$p" | grep -m1 'cache:' | cut -c1-200)"; done
toolbox_up
RELAY_IP=$(k get pods -l app.kubernetes.io/name=outbox-relay -o jsonpath='{.items[0].status.podIP}')
CONS_IP=$(k get pods -l app.kubernetes.io/name=cache-invalidator -o jsonpath='{.items[0].status.podIP}')
k exec kafka-0 -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$GROUP" > "$OUT/consumer-group-before.txt" 2>&1 || true
{ echo "fault=$FAULT fault_at=${FAULT_AT}s fault_for=${FAULT_FOR}s read_rate=$READ_RATE write_rate=$WRITE_RATE max_inflight=$MAX_INFLIGHT warmup=${WARMUP}s duration=${DURATION}s timeout=$TIMEOUT seed=$SEED"
  echo "hot_ids=$HOT_IDS hot_percent=$HOT_PERCENT hot_seed=$HOT_SEED max_id=$MAX_ID hidden_percent=$HIDDEN cache_ttl=$CACHE_TTL drain_max=${DRAIN_MAX}s"
  echo "target=Service catalog-api:8080 (loadgen в pod catalog-toolbox), replicas=2, Redis cache-aside on (инвалидация в запросе записи + consumer), Kafka 1 узел KRaft, relay 1, consumer 1, без HPA"
} > "$OUT/run-params.txt"
{ echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kind=$("$KIND" version)"
  echo "node_cpu=$(kubectl --context "$KCTX" get nodes -o jsonpath='{.items[0].status.capacity.cpu}') node_mem=$(kubectl --context "$KCTX" get nodes -o jsonpath='{.items[0].status.capacity.memory}')"
  for p in "${PODS[@]}" postgres-0 kafka-0 $(k get pods -o name -l 'app.kubernetes.io/name in (redis,outbox-relay,cache-invalidator)' | sed 's|pod/||'); do
    echo "pod=$p image=$(k get pod "$p" -o jsonpath='{.status.containerStatuses[0].image} {.status.containerStatuses[0].imageID}') resources=$(k get pod "$p" -o jsonpath='{.spec.containers[0].resources}')"
  done
  echo "api_args=$(k get pod "${PODS[0]}" -o jsonpath='{.spec.containers[0].args}')"
  echo "api_env=$(k get pod "${PODS[0]}" -o json | jq -c '[.spec.containers[0].env[] | {name, value: (.value // "<secretKeyRef>")}]')"
  for d in outbox-relay cache-invalidator; do echo "$d=$(k get deploy "$d" -o jsonpath='{.spec.template.spec.containers[0].args}')"; done
} > "$OUT/stand.txt"

echo "== 2. сэмплеры"
( printf '%s\n' '\pset format unaligned' '\pset tuples_only on' '\pset fieldsep ,' \
  "select (extract(epoch from clock_timestamp())*1000)::bigint, count(*) filter (where published_at is null), coalesce(round(extract(epoch from clock_timestamp() - min(created_at) filter (where published_at is null))::numeric, 3), 0), count(*), coalesce(max(attempts), 0) from product_outbox;" '\watch 1' |
  k exec -i postgres-0 -c postgres -- env PGAPPNAME=sis4outbox psql -U catalog -d catalog -q 2>/dev/null | grep --line-buffered -E '^[0-9]{13},' |
  { echo "ts_ms,pending,oldest_pending_s,total_rows,max_attempts"; cat; } > "$OUT/outbox.csv" ) & SAMPLERS+=($!)
( k exec catalog-toolbox -- catalog-events lag -brokers kafka:9092 -topic "$TOPIC" -group "$GROUP" -every 1s -kafka-timeout 900ms > "$OUT/lag.csv" 2>/dev/null ) & SAMPLERS+=($!)
( k exec -i catalog-toolbox -- sh -s > "$OUT/stats.jsonl" 2>/dev/null <<EOS
while :; do
  t=\$(date +%s)
  r=\$(wget -T 1 -qO- http://$RELAY_IP:8081/stats 2>/dev/null | tr -d '\n')
  c=\$(wget -T 1 -qO- http://$CONS_IP:8081/stats 2>/dev/null | tr -d '\n')
  echo "{\"ts\":\$t,\"relay\":\${r:-null},\"consumer\":\${c:-null}}"
  sleep 2
done
EOS
) & SAMPLERS+=($!)
sleep 3

echo "== 3. нагрузка и отказ $FAULT"
LG=(-http-addr catalog-api:8080 -read-rate "$READ_RATE" -max-inflight "$MAX_INFLIGHT" -write-rate "$WRITE_RATE" -warmup "${WARMUP}s" -duration "${DURATION}s"
    -timeout "$TIMEOUT" -seed "$SEED" -max-id "$MAX_ID" -hidden-percent "$HIDDEN" -repeat 1 -out /tmp/out -hot-ids "$HOT_IDS" -hot-percent "$HOT_PERCENT" -hot-seed "$HOT_SEED")
echo "loadgen ${LG[*]}"
( k exec catalog-toolbox -- loadgen "${LG[@]}" > "$OUT/loadgen.log" 2>&1 ) & LG_PID=$!
ev load_start
sleep $((WARMUP + FAULT_AT))
case "$FAULT" in
  kafka) ev fault_start; k scale statefulset/kafka --replicas=0 >/dev/null
         k wait --for=delete pod/kafka-0 --timeout=120s >/dev/null 2>&1 || true; ev fault_down ;;
  redis) ev fault_start; k scale deployment/redis --replicas=0 >/dev/null
         k wait --for=delete pod -l app.kubernetes.io/name=redis --timeout=120s >/dev/null 2>&1 || true; ev fault_down ;;
esac
sleep "$FAULT_FOR"
ev recover_start
case "$FAULT" in
  kafka) k scale statefulset/kafka --replicas=1 >/dev/null; k rollout status statefulset/kafka --timeout=300s >/dev/null
         k wait --for=condition=Ready pod/kafka-0 --timeout=300s >/dev/null ;;
  redis) k scale deployment/redis --replicas=1 >/dev/null; k rollout status deployment/redis --timeout=300s >/dev/null ;;
esac
ev recovered_ready
wait "$LG_PID"; LG_PID=""
ev load_end
for f in params.json raw.csv summary.json error-samples.json; do k exec catalog-toolbox -- cat "/tmp/out/$f" > "$OUT/$f"; done

echo "== 4. ожидание разбора очереди outbox и lag (не дольше ${DRAIN_MAX}s)"
t0=$(date +%s)
while :; do
  last_ob=$(tail -1 "$OUT/outbox.csv"); last_lag=$(tail -1 "$OUT/lag.csv")
  pend=$(cut -d, -f2 <<<"$last_ob"); lag=$(cut -d, -f2 <<<"$last_lag")
  if [ "$pend" = 0 ] && [ "$lag" = 0 ]; then ev drained_idle; break; fi
  if [ $(( $(date +%s) - t0 )) -ge "$DRAIN_MAX" ]; then ev drain_timeout; echo "очередь не разобрана за ${DRAIN_MAX}s: pending=$pend lag=$lag"; break; fi
  sleep 1
done
sleep 2
stop_samplers

echo "== 5. логи и сводки"
for p in "${PODS[@]}"; do k logs "$p" > "$OUT/api-$p.log" 2>&1 || true; echo "$p: $(grep '^cache-stats' "$OUT/api-$p.log" | tail -1 | cut -c1-300)"; done
k logs deploy/outbox-relay > "$OUT/relay.log" 2>&1 || true
k logs deploy/cache-invalidator > "$OUT/consumer.log" 2>&1 || true
k exec kafka-0 -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$GROUP" > "$OUT/consumer-group-after.txt" 2>&1 || true
cat "$OUT/consumer-group-after.txt"
kp -d catalog -c "select count(*) total, count(*) filter (where published_at is null) pending, max(attempts) max_attempts,
  count(*) filter (where attempts > 1) retried_rows, round(avg(extract(epoch from published_at - created_at))::numeric, 3) avg_publish_delay_s,
  round(max(extract(epoch from published_at - created_at))::numeric, 3) max_publish_delay_s from product_outbox" > "$OUT/outbox-final.txt"
kp -d catalog -c "select event_type, count(*) from product_outbox group by 1 order by 1" >> "$OUT/outbox-final.txt"
kp -d catalog -c "select left(last_error, 160) last_error_sample, count(*) from product_outbox where last_error is not null group by 1 order by 2 desc limit 5" >> "$OUT/outbox-final.txt" 2>&1 || true
cat "$OUT/outbox-final.txt"
k exec deploy/redis -c redis -- redis-cli INFO stats 2>/dev/null | tr -d '\r' > "$OUT/redis-info-after.txt" || true
cat "$OUT/loadgen.log"
python3 -I bench/sis4/kafka-faults-stats.py "$OUT"
echo ALL_DONE
