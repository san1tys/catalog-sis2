#!/usr/bin/env bash
# SIS #4, HPA: ОДИН прогон ступенчатой нагрузки в одном режиме на kind-стенде catalog-sis4
# (нужны make sis4-kafka-up и make sis4-hpa-up). Режимы отличаются ТОЛЬКО числом pod и наличием HPA:
#   MODE=one-pod — 1 pod API, HPA нет;
#   MODE=fixed   — N pod (N = maxReplicas из $HPA_MANIFEST), HPA нет;
#   MODE=hpa     — HPA autoscaling/v2 из $HPA_MANIFEST (min 1 … max N), старт с 1 pod.
# Во всех режимах одинаково: образ catalog-api:sis4 (ID пишется в stand.txt), ресурсы pod API из $RES_PATCH,
# аргументы Deployment, Redis cache-aside (CATALOG_REDIS_ADDR=redis:6379, CATALOG_CACHE_TTL), outbox → relay → Kafka →
# cache-invalidator, расписание loadgen (-stages), seed, профиль hot, подготовка:
#   HPA удаляется, API и relay scale 0 → catalog = свежая копия catalog_seed + checksum → Job migrate (индексы S1 +
#   product_outbox) → CHECKPOINT → рестарт PostgreSQL + COOLDOWN → Redis FLUSHALL + CONFIG RESETSTAT → проверка:
#   outbox пуст, lag consumer group = 0 → API scale (1 или N) [+ HPA, ожидание ScalingActive и текущего CPU] → relay 1 →
#   пауза IDLE_BEFORE с работающими сэмплерами → loadgen → TAIL_AFTER секунд наблюдения после нагрузки.
# Сэмплеры (метки времени — Unix ms):
#   pods.jsonl  — раз в ~2 с: Deployment (spec/status/ready/available), HPA (current/desired, текущий CPU %, условия),
#                 pod API (имя, uid, Ready, imageID), uid всех pod namespace (для cgroup.csv);
#   cgroup.csv  — раз в 2 с на узле kind: cpu.stat (usage_usec, nr_throttled, throttled_usec) корня cgroup узла и
#                 cgroup каждого pod (по uid) — CPU pod API, PostgreSQL, Redis, Kafka, relay, consumer, loadgen, узла;
#   pg.csv      — раз в 2 с: pg_stat_database (xact, blks), pg_stat_activity по catalog (active/idle/idle in tx,
#                 ожидания по wait_event), неопубликованные строки outbox;
#   lag.csv     — раз в 2 с: lag consumer group catalog-cache-invalidator (catalog-events lag в pod toolbox);
#   host.csv    — раз в 2 с: load average хоста (macOS) и суммарный %CPU процессов хоста;
#   metrics.jsonl — раз в 15 с: Metrics API по pod namespace (то, что видит HPA);
# в конце — события HPA и Deployment, describe hpa, логи pod API, consumer group, outbox, Redis INFO;
# bench/sis4/hpa-stats.py — сводки по ступеням (stages.csv/json, timeline.csv, stages.md).
# В конце (и при ошибке): HPA удалён, ресурсы pod API — как в deploy/k8s/deployment.yaml, без env кэша,
# RESTORE_REPLICAS (2) pod, relay 1 реплика, toolbox удалён.
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
MODE=${MODE:?MODE=one-pod|fixed|hpa}
HPA_MANIFEST=${HPA_MANIFEST:-deploy/k8s/hpa/hpa.yaml}
RES_PATCH=${RES_PATCH:-deploy/k8s/hpa/api-resources-patch.yaml}
MAXR=$(awk '/^ *maxReplicas:/{print $2; exit}' "$HPA_MANIFEST")
case "$MODE" in one-pod) REPLICAS=1;; fixed) REPLICAS=$MAXR;; hpa) REPLICAS=1;; *) echo "MODE: one-pod|fixed|hpa" >&2; exit 2;; esac
LABEL=$MODE; [ "$MODE" != fixed ] || LABEL="fixed-$MAXR"
OUT=${OUT:-bench/results/sis4/hpa/$LABEL}
STAGES=${STAGES:?STAGES=READ/WRITE@DUR,...}
WARMUP=${WARMUP:-15s}; TIMEOUT=${TIMEOUT:-2.5s}; SEED=${SEED:-1}; MAX_INFLIGHT=${MAX_INFLIGHT:-2000}; CLOSE_IDLE=${CLOSE_IDLE:-10s}
HOT_IDS=${HOT_IDS:-1000}; HOT_PERCENT=${HOT_PERCENT:-90}; HOT_SEED=${HOT_SEED:-42}
MAX_ID=${MAX_ID:-1030927}; HIDDEN=${HIDDEN:-3}; CACHE_TTL=${CACHE_TTL:-60s}
COOLDOWN=${COOLDOWN:-20}; IDLE_BEFORE=${IDLE_BEFORE:-30}; TAIL_AFTER=${TAIL_AFTER:-120}; RESTORE_REPLICAS=${RESTORE_REPLICAS:-2}
TOPIC=catalog.product-events; GROUP=catalog-cache-invalidator
# Ресурсы pod API из deploy/k8s/deployment.yaml — к ним Deployment возвращается в конце.
ORIG_RESOURCES='{"requests":{"cpu":"100m","memory":"64Mi"},"limits":{"memory":"256Mi"}}'
need_cluster
for d in redis outbox-relay cache-invalidator; do k rollout status "deployment/$d" --timeout=60s >/dev/null || { echo "нет $d (make sis4-kafka-up)" >&2; exit 1; }; done
k rollout status statefulset/kafka --timeout=60s >/dev/null || { echo "нет Kafka (make sis4-kafka-up)" >&2; exit 1; }
kubectl --context "$KCTX" get apiservice v1beta1.metrics.k8s.io >/dev/null 2>&1 || { echo "нет metrics-server (make sis4-hpa-up)" >&2; exit 1; }
[ "$(awk '/^ *minReplicas:/{print $2; exit}' "$HPA_MANIFEST")" = 1 ] || { echo "minReplicas в $HPA_MANIFEST должен быть 1" >&2; exit 1; }
mkdir -p "$OUT"
for f in console.txt params.json raw.csv summary.json error-samples.json loadgen.log events.csv pods.jsonl cgroup.csv pg.csv lag.csv \
         host.csv metrics.jsonl run-params.txt stand.txt checksum-before.txt migrate.log hpa-ready.txt hpa-describe.txt k8s-events.txt \
         consumer-group-before.txt consumer-group-after.txt outbox-final.txt dbstat-before.csv dbstat-after.csv redis-info-after.txt \
         relay.log consumer.log pods-final.json stages.csv stages.json stages.md timeline.csv scale-events.csv raw.csv.gz; do rm -f -- "$OUT/$f"; done
rm -f -- "$OUT"/api-*.log
exec > >(tee "$OUT/console.txt") 2>&1

SAMPLERS=()
stop_samplers() { local p; [ -n "${SAMPLERS[*]:-}" ] || return 0
  for p in "${SAMPLERS[@]}"; do kill_tree "$p"; wait "$p" 2>/dev/null || true; done; SAMPLERS=()
  kp -d postgres -qc "select pg_terminate_backend(pid) from pg_stat_activity where application_name='sis4hpa'" >/dev/null 2>&1 || true
  docker exec "$NODE" sh -c 'pkill -f sis4hpa-cg' >/dev/null 2>&1 || true; }
LG_PID=""
restore() {
  local rc=$?
  stop_samplers
  [ -z "$LG_PID" ] || { kill_tree "$LG_PID"; wait "$LG_PID" 2>/dev/null || true; }
  echo "== восстановление: HPA удалён, ресурсы API как в deploy/k8s/deployment.yaml, без env кэша, replicas=$RESTORE_REPLICAS, relay 1"
  k delete hpa catalog-api --ignore-not-found >/dev/null || true
  k patch deployment catalog-api --type=json -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/resources\",\"value\":$ORIG_RESOURCES}]" >/dev/null || true
  k set env deployment/catalog-api CATALOG_REDIS_ADDR- CATALOG_CACHE_TTL- >/dev/null || true
  k scale deployment/catalog-api --replicas="$RESTORE_REPLICAS" >/dev/null || true
  k scale deployment/outbox-relay --replicas=1 >/dev/null || true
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
lag_once() { k exec catalog-toolbox -- catalog-events lag -brokers kafka:9092 -topic "$TOPIC" -group "$GROUP" -count 1 -header=false -kafka-timeout 2s 2>/dev/null | tail -1; }

echo "== $(date -u +%Y-%m-%dT%H:%M:%SZ) HPA-серия, режим $LABEL: replicas=$REPLICAS, stages=$STAGES, warmup=$WARMUP"
echo "== 1. подготовка: HPA удалён, API и relay scale 0, ресурсы ($RES_PATCH) и кэш, свежая catalog"
k delete hpa catalog-api --ignore-not-found --wait=true >/dev/null
k scale deployment/catalog-api --replicas=0 >/dev/null
k scale deployment/outbox-relay --replicas=0 >/dev/null
k wait --for=delete pod -l app.kubernetes.io/name=catalog-api --timeout=120s >/dev/null 2>&1 || true
k wait --for=delete pod -l app.kubernetes.io/name=outbox-relay --timeout=60s >/dev/null 2>&1 || true
# При 0 репликах правки шаблона только меняют spec: pod поднимутся уже с нужными ресурсами и env.
k patch deployment catalog-api --type=json -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/resources\",\"value\":$ORIG_RESOURCES}]" >/dev/null
k patch deployment catalog-api --patch-file "$RES_PATCH" >/dev/null
k set env deployment/catalog-api CATALOG_REDIS_ADDR=redis:6379 CATALOG_CACHE_TTL="$CACHE_TTL" CATALOG_CACHE_WRITE_INVALIDATE- CATALOG_CACHE_FILL_DELAY- >/dev/null
kp -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
kp -d catalog -tA -F'|' < bench/results/sis3/checksum.sql > "$OUT/checksum-before.txt"
[ "$(tr -d '\n' < "$OUT/checksum-before.txt")" = "$EXPECT_CHECKSUM" ] || { echo "CHECKSUM НЕ СОВПАЛ" >&2; exit 1; }
run_job "$LOCAL/migrate-job.yaml" catalog-migrate 10m "$OUT/migrate.log"
kp -d catalog -qc 'CHECKPOINT'
echo "== 2. рестарт PostgreSQL и остывание ${COOLDOWN}s"
k delete pod postgres-0 --wait=true >/dev/null
wait_pg
sleep "$COOLDOWN"
k exec deploy/redis -c redis -- redis-cli FLUSHALL >/dev/null
k exec deploy/redis -c redis -- redis-cli CONFIG RESETSTAT >/dev/null
[ "$(k exec deploy/redis -c redis -- redis-cli DBSIZE | tr -d '\r')" = 0 ] || { echo "Redis не пуст после FLUSHALL" >&2; exit 1; }
[ "$(kp -d catalog -tAc 'select count(*) from product_outbox')" = 0 ] || { echo "outbox не пуст в свежей catalog" >&2; exit 1; }
toolbox_up
lag=""; for _ in $(seq 1 30); do lag=$(lag_once | cut -d, -f2); [ "$lag" = 0 ] && break; sleep 2; done
[ "$lag" = 0 ] || { echo "lag consumer group не 0 перед прогоном: '$lag'" >&2; exit 1; }
k exec kafka-0 -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$GROUP" > "$OUT/consumer-group-before.txt" 2>&1 || true

echo "== 3. API: $REPLICAS pod$( [ "$MODE" = hpa ] && echo " + HPA ($HPA_MANIFEST)"), relay 1"
k scale deployment/catalog-api --replicas="$REPLICAS" >/dev/null
k rollout status deployment/catalog-api --timeout=300s >/dev/null
for _ in $(seq 1 120); do [ "$(api_pods | wc -l | tr -d ' ')" = "$REPLICAS" ] && break; sleep 1; done
[ "$(api_pods | wc -l | tr -d ' ')" = "$REPLICAS" ] || { echo "готовых pod API не $REPLICAS" >&2; exit 1; }
k scale deployment/outbox-relay --replicas=1 >/dev/null
k rollout status deployment/outbox-relay --timeout=120s >/dev/null
mapfile -t PODS < <(api_pods)
for p in "${PODS[@]}"; do
  log=$(k logs "$p" 2>&1 || true)
  grep -q 'cache: включён' <<<"$log" || { echo "pod $p: в логе нет «cache: включён»" >&2; tail -5 <<<"$log" >&2; exit 1; }
done
ev api_ready
if [ "$MODE" = hpa ]; then
  k apply -f "$HPA_MANIFEST" >/dev/null
  ev hpa_applied
fi
RELAY_IP=$(k get pods -l app.kubernetes.io/name=outbox-relay -o jsonpath='{.items[0].status.podIP}')
{ echo "mode=$LABEL replicas_start=$REPLICAS hpa=$( [ "$MODE" = hpa ] && echo "$HPA_MANIFEST (min 1, max $MAXR)" || echo нет) resources_patch=$RES_PATCH"
  echo "stages=$STAGES warmup=$WARMUP timeout=$TIMEOUT seed=$SEED max_inflight=$MAX_INFLIGHT close_idle_every=$CLOSE_IDLE"
  echo "hot_ids=$HOT_IDS hot_percent=$HOT_PERCENT hot_seed=$HOT_SEED max_id=$MAX_ID hidden_percent=$HIDDEN cache_ttl=$CACHE_TTL"
  echo "cooldown=${COOLDOWN}s idle_before=${IDLE_BEFORE}s tail_after=${TAIL_AFTER}s sample_every=2s"
  echo "target=Service catalog-api:8080 (loadgen в pod catalog-toolbox), Redis cache-aside on (инвалидация в запросе записи + consumer), outbox → relay (1) → Kafka KRaft (1 узел) → cache-invalidator (1)"
} > "$OUT/run-params.txt"
{ echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kind=$("$KIND" version)"
  kubectl version --context "$KCTX" -o json | jq -r '"kubectl_client=" + .clientVersion.gitVersion, "k8s_server=" + .serverVersion.gitVersion'
  echo "node_cpu=$(kubectl --context "$KCTX" get nodes -o jsonpath='{.items[0].status.capacity.cpu}') node_mem=$(kubectl --context "$KCTX" get nodes -o jsonpath='{.items[0].status.capacity.memory}')"
  echo "api_image_local=$API_IMAGE $(docker image inspect -f '{{.Id}}' "$API_IMAGE")"
  for p in "${PODS[@]}" postgres-0 kafka-0 catalog-toolbox $(k get pods -o name -l 'app.kubernetes.io/name in (redis,outbox-relay,cache-invalidator)' | sed 's|pod/||'); do
    echo "pod=$p image=$(k get pod "$p" -o jsonpath='{.status.containerStatuses[0].image} {.status.containerStatuses[0].imageID}') qos=$(k get pod "$p" -o jsonpath='{.status.qosClass}') resources=$(k get pod "$p" -o jsonpath='{.spec.containers[0].resources}')"
  done
  echo "api_template_resources=$(k get deploy catalog-api -o jsonpath='{.spec.template.spec.containers[0].resources}')"
  echo "api_args=$(k get deploy catalog-api -o jsonpath='{.spec.template.spec.containers[0].args}')"
  echo "api_env=$(k get deploy catalog-api -o json | jq -c '[.spec.template.spec.containers[0].env[] | {name, value: (.value // "<secretKeyRef>")}]')"
  for d in outbox-relay cache-invalidator; do echo "$d=$(k get deploy "$d" -o jsonpath='{.spec.template.spec.containers[0].args}')"; done
  echo "pg_settings=$(kp -d postgres -tA -c "select string_agg(name||'='||setting, ' ' order by name) from pg_settings where name in ('max_connections','shared_buffers','synchronous_commit','fsync')")"
  echo "metrics_server=$(kubectl --context "$KCTX" -n kube-system get deploy metrics-server -o jsonpath='{.spec.template.spec.containers[0].image} {.spec.template.spec.containers[0].args}')"
  echo "clock host_ms=$(now_ms) node_ms=$(docker exec "$NODE" date +%s%3N)"
  [ "$MODE" != hpa ] || { echo "hpa_spec=$(k get hpa catalog-api -o json | jq -c .spec)"; }
} > "$OUT/stand.txt"
kp -d postgres -tA -F, -c "select (extract(epoch from now())*1000)::bigint, xact_commit, xact_rollback, blks_read, blks_hit, tup_inserted, tup_updated from pg_stat_database where datname='catalog'" > "$OUT/dbstat-before.csv"

echo "== 4. сэмплеры"
# pods.jsonl: один kubectl get на Deployment, HPA и pod namespace.
( while :; do
    t=$(now_ms)
    k get deploy,hpa,pods -o json 2>/dev/null | jq -c --argjson t "$t" '
      (.items | map(select(.kind=="Deployment" and .metadata.name=="catalog-api")) | first) as $d
      | (.items | map(select(.kind=="HorizontalPodAutoscaler")) | first) as $h
      | {ts_ms: $t,
         deploy: (if $d then {spec: $d.spec.replicas, replicas: ($d.status.replicas // 0), ready: ($d.status.readyReplicas // 0),
                  available: ($d.status.availableReplicas // 0), updated: ($d.status.updatedReplicas // 0)} else null end),
         hpa: (if $h then {current: $h.status.currentReplicas, desired: $h.status.desiredReplicas,
                cpu_util: ([$h.status.currentMetrics[]? | .resource.current.averageUtilization] | first),
                cpu_avg: ([$h.status.currentMetrics[]? | .resource.current.averageValue] | first),
                last_scale: $h.status.lastScaleTime,
                conditions: [$h.status.conditions[]? | {type, status, reason}]} else null end),
         api: [.items[] | select(.kind=="Pod" and .metadata.labels["app.kubernetes.io/name"]=="catalog-api")
               | {name: .metadata.name, uid: .metadata.uid, phase: .status.phase, deleting: (.metadata.deletionTimestamp != null),
                  ready: any(.status.conditions[]?; .type=="Ready" and .status=="True"), image_id: .status.containerStatuses[0]?.imageID}],
         uids: [.items[] | select(.kind=="Pod") | {(.metadata.uid): (.metadata.labels["app.kubernetes.io/name"] // .metadata.name)}] | add}' || true
    sleep 2
  done > "$OUT/pods.jsonl" ) & SAMPLERS+=($!)
# cgroup.csv: один долгоживущий docker exec — цикл внутри узла kind (метка sis4hpa-cg для pkill).
( docker exec "$NODE" sh -c '
B=/sys/fs/cgroup/kubelet.slice/kubelet-kubepods.slice
echo "ts_ms,key,usage_usec,nr_throttled,throttled_usec"
while :; do
  set -- /sys/fs/cgroup/cpu.stat
  for f in $B/kubelet-kubepods-pod*.slice/cpu.stat $B/*/kubelet-kubepods-*-pod*.slice/cpu.stat; do [ -f "$f" ] && set -- "$@" "$f"; done
  awk -v t="$(date +%s%3N)" "
    function out() { if (key != \"\") printf \"%s,%s,%s,%s,%s\n\", t, key, u, n, th }
    FNR == 1 { out(); key = FILENAME; sub(/\/cpu.stat\$/, \"\", key)
               if (key == \"/sys/fs/cgroup\") key = \"node\"; else { sub(/.*pod/, \"\", key); sub(/\.slice\$/, \"\", key); gsub(/_/, \"-\", key) }
               u = 0; n = 0; th = 0 }
    \$1 == \"usage_usec\" { u = \$2 } \$1 == \"nr_throttled\" { n = \$2 } \$1 == \"throttled_usec\" { th = \$2 }
    END { out() }" "$@"
  sleep 2
done' sis4hpa-cg > "$OUT/cgroup.csv" 2>/dev/null ) & SAMPLERS+=($!)
# pg.csv: одна сессия psql (\watch 2) в pod PostgreSQL.
PGQ="select (extract(epoch from clock_timestamp())*1000)::bigint, d.xact_commit, d.xact_rollback, d.blks_read, d.blks_hit, d.tup_inserted, d.tup_updated,
  a.total, a.active, a.idle, a.idle_tx, a.active_nowait, a.waiting,
  (select coalesce(string_agg(w||'='||c, ';' order by c desc, w), '') from (select wait_event_type||':'||wait_event w, count(*) c from pg_stat_activity
     where datname='catalog' and state='active' and wait_event is not null and application_name<>'sis4hpa' group by 1) x),
  (select count(*) from product_outbox where published_at is null), (select coalesce(max(id), 0) from product_outbox)
from pg_stat_database d, lateral (select count(*) total, count(*) filter (where state='active') active, count(*) filter (where state='idle') idle,
  count(*) filter (where state like 'idle in transaction%') idle_tx, count(*) filter (where state='active' and wait_event is null) active_nowait,
  count(*) filter (where state='active' and wait_event is not null) waiting
  from pg_stat_activity where datname='catalog' and application_name<>'sis4hpa') a where d.datname='catalog';"
( printf '%s\n' '\pset format unaligned' '\pset tuples_only on' '\pset fieldsep ,' "$PGQ" '\watch 2' |
  k exec -i postgres-0 -c postgres -- env PGAPPNAME=sis4hpa psql -U catalog -d catalog -q 2>/dev/null | grep --line-buffered -E '^[0-9]{13},' |
  { echo "ts_ms,xact_commit,xact_rollback,blks_read,blks_hit,tup_inserted,tup_updated,conns,active,idle,idle_tx,active_nowait,active_waiting,waits,outbox_pending,outbox_max_id"; cat; } > "$OUT/pg.csv" ) & SAMPLERS+=($!)
( k exec catalog-toolbox -- catalog-events lag -brokers kafka:9092 -topic "$TOPIC" -group "$GROUP" -every 2s -kafka-timeout 1500ms > "$OUT/lag.csv" 2>/dev/null ) & SAMPLERS+=($!)
( echo "ts_ms,load1,load5,load15,host_cpu_pct_sum"
  while :; do
    la=$(sysctl -n vm.loadavg | tr -d '{}' | awk '{print $1","$2","$3}')
    cpu=$(ps -A -o %cpu= | awk '{s+=$1} END{printf "%.1f", s}')
    echo "$(now_ms),$la,$cpu"; sleep 2
  done ) > "$OUT/host.csv" & SAMPLERS+=($!)
( while :; do
    kubectl --context "$KCTX" get --raw "/apis/metrics.k8s.io/v1beta1/namespaces/$NS/pods" 2>/dev/null |
      jq -c --argjson t "$(now_ms)" '{ts_ms: $t, pods: [.items[] | {name: .metadata.name, timestamp, window, cpu: .containers[0].usage.cpu}]}' || true
    sleep 15
  done > "$OUT/metrics.jsonl" ) & SAMPLERS+=($!)

if [ "$MODE" = hpa ]; then
  # До нагрузки HPA должен видеть реальный CPU (ScalingActive=True и currentMetrics), иначе первые ступени без автоскейла.
  ok=0
  for _ in $(seq 1 90); do
    if k get hpa catalog-api -o json | jq -e '(.status.conditions // [] | any(.type=="ScalingActive" and .status=="True")) and ((.status.currentMetrics // []) | length > 0) and ([.status.currentMetrics[]?.resource.current.averageUtilization] | first != null)' >/dev/null; then ok=1; break; fi
    sleep 2
  done
  { echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ) HPA перед нагрузкой"; k get hpa catalog-api -o wide; k describe hpa catalog-api
    echo "## status"; k get hpa catalog-api -o json | jq .status; } > "$OUT/hpa-ready.txt" 2>&1
  [ "$ok" = 1 ] || { cat "$OUT/hpa-ready.txt"; echo "HPA не получил метрики CPU за 180 с" >&2; exit 1; }
  ev hpa_metrics_active
fi
sleep "$IDLE_BEFORE"

echo "== 5. нагрузка: $STAGES"
LG=(-http-addr catalog-api:8080 -stages "$STAGES" -max-inflight "$MAX_INFLIGHT" -warmup "$WARMUP" -timeout "$TIMEOUT" -seed "$SEED"
    -max-id "$MAX_ID" -hidden-percent "$HIDDEN" -repeat 1 -out /tmp/out -hot-ids "$HOT_IDS" -hot-percent "$HOT_PERCENT" -hot-seed "$HOT_SEED"
    -close-idle-every "$CLOSE_IDLE")
echo "loadgen ${LG[*]}"
ev load_start
( k exec catalog-toolbox -- loadgen "${LG[@]}" > "$OUT/loadgen.log" 2>&1 ) & LG_PID=$!
wait "$LG_PID"; LG_PID=""
ev load_end
for f in params.json raw.csv summary.json error-samples.json; do k exec catalog-toolbox -- cat "/tmp/out/$f" > "$OUT/$f"; done
grep '^stage' "$OUT/loadgen.log" || true

echo "== 6. наблюдение после нагрузки ${TAIL_AFTER}s"
sleep "$TAIL_AFTER"
ev tail_end
stop_samplers

echo "== 7. итоговые снимки"
kp -d postgres -tA -F, -c "select (extract(epoch from now())*1000)::bigint, xact_commit, xact_rollback, blks_read, blks_hit, tup_inserted, tup_updated from pg_stat_database where datname='catalog'" > "$OUT/dbstat-after.csv"
k get pods -l app.kubernetes.io/name=catalog-api -o json | jq '[.items[] | {name: .metadata.name, created: .metadata.creationTimestamp, start: .status.startTime,
  ready_since: ([.status.conditions[]? | select(.type=="Ready" and .status=="True") | .lastTransitionTime] | first),
  image: .status.containerStatuses[0].image, image_id: .status.containerStatuses[0].imageID, restarts: .status.containerStatuses[0].restartCount,
  resources: .spec.containers[0].resources}]' > "$OUT/pods-final.json"
for p in $(k get pods -l app.kubernetes.io/name=catalog-api -o jsonpath='{.items[*].metadata.name}'); do k logs "$p" > "$OUT/api-$p.log" 2>&1 || true; done
if [ "$MODE" = hpa ]; then k describe hpa catalog-api > "$OUT/hpa-describe.txt" 2>&1 || true; fi
k get events --sort-by=.lastTimestamp -o custom-columns='LAST:.lastTimestamp,FIRST:.firstTimestamp,COUNT:.count,KIND:.involvedObject.kind,NAME:.involvedObject.name,REASON:.reason,MESSAGE:.message' \
  | awk 'NR==1 || /HorizontalPodAutoscaler|Deployment|ReplicaSet|catalog-api/' > "$OUT/k8s-events.txt" 2>&1 || true
k logs deploy/outbox-relay > "$OUT/relay.log" 2>&1 || true
k logs deploy/cache-invalidator > "$OUT/consumer.log" 2>&1 || true
k exec kafka-0 -c kafka -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$GROUP" > "$OUT/consumer-group-after.txt" 2>&1 || true
kp -d catalog -c "select count(*) total, count(*) filter (where published_at is null) pending, max(attempts) max_attempts,
  round(avg(extract(epoch from published_at - created_at))::numeric, 3) avg_publish_delay_s,
  round(max(extract(epoch from published_at - created_at))::numeric, 3) max_publish_delay_s from product_outbox" > "$OUT/outbox-final.txt"
k exec deploy/redis -c redis -- redis-cli INFO stats 2>/dev/null | tr -d '\r' > "$OUT/redis-info-after.txt" || true
cat "$OUT/outbox-final.txt"
python3 -I bench/sis4/hpa-stats.py "$OUT"
echo ALL_DONE
