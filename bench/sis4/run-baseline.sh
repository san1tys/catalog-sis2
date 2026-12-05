#!/usr/bin/env bash
# SIS #4, базовый замер: ОДИН повтор на kind-стенде catalog-sis4 (make sis4-kind-up): 1 pod API без Redis, Kafka и HPA,
# Deployment из deploy/k8s/ (индексы S1 + pgxpool, -pg-max-conns=16), PostgreSQL 16 в том же кластере.
# Методика как в итоговом бенчмарке SIS #3 (bench/sis3/run-final.sh), адаптированная под Kubernetes:
#   API scale 0 → catalog = свежая копия catalog_seed (DROP ... WITH (FORCE); CREATE ... TEMPLATE) → checksum → индексы S1
#   (Job migrate) → CHECKPOINT → рестарт pod PostgreSQL + остывание COOLDOWN → API scale 1 + rollout status → замер.
# Нагрузка: loadgen в pod catalog-toolbox внутри кластера, адрес — Service catalog-api:8080; фиксированный темп чтения
# READ_RATE (open-loop) + писатель WRITE_RATE. Во время замера: pgconn.csv (pg_stat_activity раз в 1 с), cpu.csv (cgroup v2
# pod API, pod PostgreSQL, pod loadgen и узла kind раз в ~2 с). Результат — $OUT/repeat-$R/.
#
# Redis (cache-aside публичных карточек), для bench/sis4/run-redis-all.sh. По умолчанию CACHE пуст — базовый замер
# без изменений (скрипт проверяет, что у Deployment нет CATALOG_REDIS_ADDR). CACHE=on|off (нужен Redis: make sis4-redis-up):
#   on  — при API scale 0 Deployment получает CATALOG_REDIS_ADDR=$REDIS_ADDR и CATALOG_CACHE_TTL=$CACHE_TTL (kubectl set env);
#   off — эти переменные снимаются (кэш выключен, Redis работает вхолостую — стенд тот же).
#   Перед каждым повтором — FLUSHALL и CONFIG RESETSTAT (холодный кэш), INFO до/после (redis-info-*.txt),
#   CPU/память pod Redis — столбцы redis_* в конце cpu.csv.
# Профиль популярных товаров loadgen: HOT_IDS (0 — выкл), HOT_PERCENT, HOT_SEED (флаги передаются, только если HOT_IDS > 0).
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
: "${R:?номер повтора}" "${OUT:?каталог результатов серии}"
READ_RATE=${READ_RATE:-500}; WRITE_RATE=${WRITE_RATE:-10}; MAX_INFLIGHT=${MAX_INFLIGHT:-2000}
WARMUP=${WARMUP:-15s}; DURATION=${DURATION:-120s}; TIMEOUT=${TIMEOUT:-2.5s}; SEED=${SEED:-1}
MAX_ID=${MAX_ID:-1030927}; HIDDEN=${HIDDEN:-3}; COOLDOWN=${COOLDOWN:-20}; CPU_EVERY=${CPU_EVERY:-2}
CACHE=${CACHE:-}; REDIS_ADDR=${REDIS_ADDR:-redis:6379}; CACHE_TTL=${CACHE_TTL:-60s}
HOT_IDS=${HOT_IDS:-0}; HOT_PERCENT=${HOT_PERCENT:-90}; HOT_SEED=${HOT_SEED:-42}
case "$CACHE" in ""|on|off) ;; *) echo "CACHE должен быть пуст, on или off" >&2; exit 2;; esac
D="$OUT/repeat-$R"
need_cluster
api_redis_env() { k get deployment catalog-api -o json | jq -r '[.spec.template.spec.containers[0].env[]? | select(.name=="CATALOG_REDIS_ADDR") | .value] | first // ""'; }
rcli() { k exec deploy/redis -c redis -- redis-cli "$@"; }
if [ -z "$CACHE" ] && [ -n "$(api_redis_env)" ]; then
  echo "у Deployment catalog-api задан CATALOG_REDIS_ADDR — базовый замер был бы с кэшем; снимите: kubectl set env deployment/catalog-api CATALOG_REDIS_ADDR- CATALOG_CACHE_TTL-" >&2; exit 1
fi
if [ -n "$CACHE" ]; then
  k rollout status deployment/redis --timeout=120s >/dev/null || { echo "нет Redis (make sis4-redis-up)" >&2; exit 1; }
fi
SAMPLERS=()
# Сэмплеры — фоновые подоболочки ( ... ) &: останавливаются вместе с потомками (kubectl exec, docker exec, sleep).
# psql сэмплера внутри pod PostgreSQL переживает обрыв kubectl exec, поэтому его backend завершается явно.
stop_samplers() { local p; [ -n "${SAMPLERS[*]:-}" ] || return 0
  for p in "${SAMPLERS[@]}"; do kill_tree "$p"; wait "$p" 2>/dev/null || true; done; SAMPLERS=()
  kp -d postgres -qc "select pg_terminate_backend(pid) from pg_stat_activity where application_name='sis4sampler'" >/dev/null 2>&1 || true; }
cleanup() { stop_samplers; toolbox_down; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
# Каталог повтора пересоздаётся: удаляются только известные файлы этого скрипта и loadgen.
mkdir -p "$D"
for f in params.json raw.csv summary.json error-samples.json loadgen.log run-params.txt restore.txt checksum-before.txt indexes.txt \
         products-indexes.txt pg-settings.txt explain.txt dbstat-before.csv dbstat-after.csv pgconn.csv cpu.csv server.log \
         rows-after.txt stand.txt redis-info-before.txt redis-info-after.txt; do rm -f -- "$D/$f"; done

echo "== [r$R] API scale 0, свежая копия catalog из catalog_seed"
k scale deployment/catalog-api --replicas=0 >/dev/null
k wait --for=delete pod -l app.kubernetes.io/name=catalog-api --timeout=120s >/dev/null 2>&1 || true
# При 0 репликах смена env только меняет шаблон pod: новый pod поднимется уже с нужной настройкой кэша.
case "$CACHE" in
  on)  k set env deployment/catalog-api CATALOG_REDIS_ADDR="$REDIS_ADDR" CATALOG_CACHE_TTL="$CACHE_TTL" >/dev/null ;;
  off) k set env deployment/catalog-api CATALOG_REDIS_ADDR- CATALOG_CACHE_TTL- >/dev/null ;;
esac
t0=$(date +%s)
kp -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
echo "restore_seconds=$(( $(date +%s) - t0 ))" > "$D/restore.txt"
kp -d catalog -tA -F'|' < bench/results/sis3/checksum.sql > "$D/checksum-before.txt"
if [ "$(tr -d '\n' < "$D/checksum-before.txt")" != "$EXPECT_CHECKSUM" ]; then echo "CHECKSUM НЕ СОВПАЛ" >&2; cat "$D/checksum-before.txt" >&2; exit 1; fi
echo "checksum_ok=1" >> "$D/restore.txt"
run_job "$LOCAL/migrate-job.yaml" catalog-migrate 10m "$D/indexes.txt"
kp -d catalog -qc 'CHECKPOINT'
kp -d catalog -tA -c "select indexname||' '||pg_size_pretty(pg_relation_size(indexname::regclass)) from pg_indexes where tablename='products' order by 1" > "$D/products-indexes.txt"
kp -d catalog -tA -c "select name||'='||setting||coalesce(' (ед. '||unit||')','') from pg_settings where name in ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit','fsync') order by 1" > "$D/pg-settings.txt"
kp -d catalog < bench/sis3/explain.sql > "$D/explain.txt" 2>&1

echo "== [r$R] рестарт pod PostgreSQL и остывание ${COOLDOWN}s"
k delete pod postgres-0 --wait=true >/dev/null
wait_pg
sleep "$COOLDOWN"
if [ -n "$CACHE" ]; then
  echo "== [r$R] Redis: FLUSHALL + CONFIG RESETSTAT (холодный кэш)"
  rcli FLUSHALL >/dev/null; rcli CONFIG RESETSTAT >/dev/null
  [ "$(rcli DBSIZE | tr -d '\r')" = 0 ] || { echo "Redis не пуст после FLUSHALL" >&2; exit 1; }
fi

echo "== [r$R] API scale 1"
k scale deployment/catalog-api --replicas=1 >/dev/null
k rollout status deployment/catalog-api --timeout=300s >/dev/null
API_POD=$(api_pods | head -1); [ -n "$API_POD" ] || { echo "нет готового pod API" >&2; exit 1; }
if [ -n "$CACHE" ]; then
  # Проверка, что pod поднялся с нужной настройкой кэша (строка лога cmd/server при старте).
  want="cache: выключен"; [ "$CACHE" = on ] && want="cache: включён"
  api_log=$(k logs "$API_POD" 2>&1 || true)   # в переменную: grep -q в конвейере при pipefail мог бы дать SIGPIPE
  grep -q "$want" <<<"$api_log" || { echo "pod $API_POD: в логе нет «$want»" >&2; tail -5 <<<"$api_log" >&2; exit 1; }
  REDIS_POD=$(k get pods -l app.kubernetes.io/name=redis -o jsonpath='{.items[0].metadata.name}')
fi
toolbox_up
{ echo "read_rate=$READ_RATE write_rate=$WRITE_RATE max_inflight=$MAX_INFLIGHT warmup=$WARMUP duration=$DURATION timeout=$TIMEOUT seed=$SEED max_id=$MAX_ID hidden_percent=$HIDDEN"
  STACK="без Redis/Kafka/HPA"; [ -z "$CACHE" ] || STACK="Redis cache=$CACHE ($REDIS_ADDR), без Kafka/HPA"
  echo "target=Service catalog-api:8080 (loadgen в pod catalog-toolbox), replicas=1, $STACK"
  echo "cooldown=${COOLDOWN}s cpu_sample_every=${CPU_EVERY}s"
  if [ -n "$CACHE" ]; then
    echo "cache=$CACHE redis_addr=$REDIS_ADDR cache_ttl=$( [ "$CACHE" = on ] && echo "$CACHE_TTL" || echo -) redis_flushall_before=1"
    echo "hot_ids=$HOT_IDS hot_percent=$( [ "$HOT_IDS" -gt 0 ] && echo "$HOT_PERCENT" || echo -) hot_seed=$( [ "$HOT_IDS" -gt 0 ] && echo "$HOT_SEED" || echo -)"
  fi; } > "$D/run-params.txt"
{ echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kind=$("$KIND" version)"
  kubectl version --context "$KCTX" -o json | jq -r '"kubectl_client=" + .clientVersion.gitVersion, "k8s_server=" + .serverVersion.gitVersion'
  echo "node=$(k get pod "$API_POD" -o jsonpath='{.spec.nodeName}') node_cpu=$(kubectl --context "$KCTX" get nodes -o jsonpath='{.items[0].status.capacity.cpu}') node_mem=$(kubectl --context "$KCTX" get nodes -o jsonpath='{.items[0].status.capacity.memory}')"
  for p in "$API_POD" postgres-0 catalog-toolbox ${REDIS_POD:-}; do
    echo "pod=$p image=$(k get pod "$p" -o jsonpath='{.status.containerStatuses[0].image} {.status.containerStatuses[0].imageID}') qos=$(k get pod "$p" -o jsonpath='{.status.qosClass}') resources=$(k get pod "$p" -o jsonpath='{.spec.containers[0].resources}')"
  done
  echo "api_args=$(k get pod "$API_POD" -o jsonpath='{.spec.containers[0].args}')"
  # Имена переменных и не секретные значения (секреты — только ссылки secretKeyRef, значения не печатаются).
  [ -z "$CACHE" ] || echo "api_env=$(k get pod "$API_POD" -o json | jq -c '[.spec.containers[0].env[] | {name, value: (.value // "<secretKeyRef>")}]')"
  [ -z "$CACHE" ] || echo "redis_args=$(k get pod "$REDIS_POD" -o jsonpath='{.spec.containers[0].args}') redis_version=$(rcli INFO server | tr -d '\r' | awk -F: '/^redis_version/{print $2}')"
} > "$D/stand.txt"

DBSTAT="select now(), tup_returned, tup_fetched, xact_commit, blks_read, blks_hit from pg_stat_database where datname='catalog'"
kp -d postgres -tA -F, -c "$DBSTAT" > "$D/dbstat-before.csv"
REDIS_INFO() { { echo "# ts_epoch:$(date +%s)"; rcli INFO stats; rcli INFO memory; rcli INFO keyspace; rcli INFO commandstats; } | tr -d '\r'; }
[ -z "$CACHE" ] || REDIS_INFO > "$D/redis-info-before.txt"

# CPU и память по cgroup v2 на узле kind: usage_usec (накопительно) и memory.current/anon; узел — корень cgroup контейнера узла.
CG_API=$(pod_cgroup "$API_POD"); CG_PG=$(pod_cgroup postgres-0); CG_LG=$(pod_cgroup catalog-toolbox)
for c in "$CG_API" "$CG_PG" "$CG_LG"; do [ -n "$c" ] || { echo "cgroup pod не найдена" >&2; exit 1; }; done
CPU_HDR="ts_ns,api_usage_usec,api_mem_bytes,api_anon_bytes,pg_usage_usec,pg_mem_bytes,pg_anon_bytes,lg_usage_usec,lg_mem_bytes,lg_anon_bytes,node_usage_usec"
CPU_TAIL=""
if [ -n "$CACHE" ]; then
  # Pod Redis — столбцы в конце строки (после node_usage_usec): старый формат cpu.csv остаётся префиксом.
  CG_REDIS=$(pod_cgroup "$REDIS_POD"); [ -n "$CG_REDIS" ] || { echo "cgroup pod Redis не найдена" >&2; exit 1; }
  CPU_HDR="$CPU_HDR,redis_usage_usec,redis_mem_bytes,redis_anon_bytes"
  CPU_TAIL='; printf ,; s '"$CG_REDIS"
fi
SNAP='s() { awk "/^usage_usec/{u=\$2} END{printf \"%s\", u}" "$1/cpu.stat"; printf ,; cat "$1/memory.current" | tr -d "\n"; printf ,; awk "/^anon /{printf \"%s\", \$2}" "$1/memory.stat"; }
printf "%s," "$(date +%s%N)"; s '"$CG_API"'; printf ,; s '"$CG_PG"'; printf ,; s '"$CG_LG"'; printf ,; awk "/^usage_usec/{printf \"%s\", \$2}" /sys/fs/cgroup/cpu.stat'"$CPU_TAIL"'; echo'
( set +e; echo "$CPU_HDR"
  while :; do docker exec "$NODE" sh -c "$SNAP" 2>/dev/null; sleep "$CPU_EVERY"; done ) > "$D/cpu.csv" & SAMPLERS+=($!)
( printf '%s\n' '\pset format unaligned' '\pset tuples_only on' '\pset fieldsep ,' \
  "select extract(epoch from clock_timestamp())::bigint, count(*), count(*) filter (where state='active') from pg_stat_activity where datname='catalog';" '\watch 1' |
  k exec -i postgres-0 -c postgres -- env PGAPPNAME=sis4sampler psql -U catalog -d postgres -q 2>/dev/null | grep --line-buffered -E '^[0-9]{10},' | { echo "ts_epoch,pg_conns,active"; cat; } > "$D/pgconn.csv" ) & SAMPLERS+=($!)
sleep 2

LG=(-http-addr catalog-api:8080 -read-rate "$READ_RATE" -max-inflight "$MAX_INFLIGHT" -write-rate "$WRITE_RATE" -warmup "$WARMUP" -duration "$DURATION"
    -timeout "$TIMEOUT" -seed "$SEED" -max-id "$MAX_ID" -hidden-percent "$HIDDEN" -repeat "$R" -out /tmp/out)
if [ "$HOT_IDS" -gt 0 ]; then LG+=(-hot-ids "$HOT_IDS" -hot-percent "$HOT_PERCENT" -hot-seed "$HOT_SEED"); fi
echo "== [r$R] loadgen: ${LG[*]}"
k exec catalog-toolbox -- loadgen "${LG[@]}" | tee "$D/loadgen.log"
for f in params.json raw.csv summary.json error-samples.json; do k exec catalog-toolbox -- cat "/tmp/out/$f" > "$D/$f"; done
sleep 2
kp -d postgres -tA -F, -c "$DBSTAT" > "$D/dbstat-after.csv"
[ -z "$CACHE" ] || REDIS_INFO > "$D/redis-info-after.txt"
stop_samplers
k logs "$API_POD" > "$D/server.log" 2>&1
echo "api_restarts=$(k get pod "$API_POD" -o jsonpath='{.status.containerStatuses[0].restartCount}') api_ready=$(k get pod "$API_POD" -o jsonpath='{.status.containerStatuses[0].ready}')" >> "$D/stand.txt"
kp -d catalog -c "select count(*) products, count(*) filter (where status='hidden') hidden, max(id) max_id, max(id)-$MAX_ID created_by_load from products" > "$D/rows-after.txt"
python3 -I bench/sis4/baseline-stats.py repeat "$D" | tee "$D/resources-summary.txt"
