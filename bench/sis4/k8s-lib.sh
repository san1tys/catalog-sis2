# SIS #4, локальный стенд kind: общие переменные и функции для bench/sis4/*.sh (source, не запускать).
# Все команды kubectl идут с явным --context kind-catalog-sis4 и -n catalog-sis4: чужие кластеры и
# контексты, а также контейнеры/тома SIS #3 не затрагиваются.
# Нужен bash >= 4 (mapfile и др.); системный /bin/bash на macOS — 3.2, нужен bash из Homebrew в PATH.
[ "${BASH_VERSINFO[0]:-0}" -ge 4 ] || { echo "нужен bash >= 4, сейчас ${BASH_VERSION:-не bash} (macOS: brew install bash)" >&2; exit 1; }
CLUSTER=${CLUSTER:-catalog-sis4}
NS=${NS:-catalog-sis4}
KCTX=${KCTX:-kind-$CLUSTER}
NODE=${NODE:-$CLUSTER-control-plane}   # docker-контейнер узла kind
KIND=${KIND:-$(command -v kind || echo "$HOME/go/bin/kind")}
API_IMAGE=${API_IMAGE:-catalog-api:sis4}
TOOLS_IMAGE=${TOOLS_IMAGE:-catalog-tools:sis4}
PG_IMAGE=${PG_IMAGE:-postgres:16}
EXPECT_CHECKSUM=${EXPECT_CHECKSUM:-1030927|30927|1|1030927|41922479563f07fd787371520ff5e955}
LOCAL=deploy/k8s/local

k() { kubectl --context "$KCTX" -n "$NS" "$@"; }
# psql внутри pod PostgreSQL по локальному сокету (пароль не нужен и не передаётся).
kp() { k exec -i postgres-0 -c postgres -- psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
cluster_exists() { "$KIND" get clusters 2>/dev/null | grep -qx "$CLUSTER"; }
need_cluster() { cluster_exists || { echo "нет кластера $CLUSTER: make sis4-kind-up" >&2; exit 1; }; }
wait_pg() { k rollout status statefulset/postgres --timeout=300s >/dev/null; k wait --for=condition=Ready pod/postgres-0 --timeout=300s >/dev/null
  until kp -d postgres -qtAc 'select 1' >/dev/null 2>&1; do sleep 1; done; }
# run_job MANIFEST NAME TIMEOUT LOG — пересоздаёт Job, ждёт завершения, сохраняет лог.
run_job() {
  k delete job "$2" --ignore-not-found --wait=true >/dev/null
  k apply -f "$1" >/dev/null
  if ! k wait --for=condition=complete "job/$2" --timeout="$3" >/dev/null; then
    k logs "job/$2" > "$4" 2>&1 || true; cat "$4" >&2; echo "Job $2 не завершился успешно" >&2; return 1
  fi
  k logs "job/$2" > "$4" 2>&1
  k delete job "$2" --wait=false >/dev/null
}
# Готовые (Ready) и не удаляемые pod API, по одному имени на строку.
api_pods() { k get pods -l app.kubernetes.io/name=catalog-api -o json | jq -r '.items[]
  | select(.metadata.deletionTimestamp == null)
  | select(any(.status.conditions[]?; .type == "Ready" and .status == "True")) | .metadata.name' | sort; }
# cgroup pod на узле kind (cgroup v2) по UID pod.
pod_cgroup() { local uid; uid=$(k get pod "$1" -o jsonpath='{.metadata.uid}' | tr - _)
  docker exec "$NODE" sh -c "find /sys/fs/cgroup -maxdepth 5 -type d -name '*pod${uid}.slice' | head -1"; }
checksum_ok() { [ "$(kp -d "$1" -tA -F'|' < bench/results/sis3/checksum.sql 2>/dev/null | tr -d '\n')" = "$EXPECT_CHECKSUM" ]; }
toolbox_up() { k delete pod catalog-toolbox --ignore-not-found --wait=true >/dev/null; k apply -f "$LOCAL/toolbox-pod.yaml" >/dev/null
  k wait --for=condition=Ready pod/catalog-toolbox --timeout=120s >/dev/null; }
toolbox_down() { k delete pod catalog-toolbox --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
# kill_tree PID — SIGTERM процессу и всем его потомкам. Нужна для фоновых подоболочек и конвейеров ( ... ) &: $! —
# PID подоболочки, а kubectl/docker внутри — её потомки, которые после смерти родителя остались бы сиротами.
# Список потомков собирается ДО kill: после смерти родителя pgrep -P их уже не найдёт.
kill_tree() { local all=$1 next=$1 kids p
  while [ -n "$next" ]; do kids=""; for p in $next; do kids="$kids $(pgrep -P "$p" 2>/dev/null || true)"; done
    next=$(echo $kids); [ -z "$next" ] || all="$all $next"; done
  kill $all 2>/dev/null || true; }
