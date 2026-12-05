#!/usr/bin/env bash
# SIS #4: проверка Deployment catalog-api в kind-кластере catalog-sis4 (стенд: make sis4-kind-up).
#  1) rollout status: 2 реплики готовы; имена pod;
#  2) индексы S1 в базе catalog;
#  3) /livez и /readyz каждого pod (через port-forward к pod и изнутри кластера по IP pod), запрос через Service;
#  4) перенос курсора между pod (логика bench/sis4/check-two-instances.sh): стр.2 по курсору pod A на A и B совпадают,
#     нет дублей, порядок цен на стыке; цепочка 5 страниц A,B,A,B,A == выдача одного A;
#  5) kubectl rollout restart → rollout status, оба новых pod Ready, имена до/после; пункты 3–4 на новых pod;
#     курсор, выданный старым pod до restart, принимается новым pod (общий ключ из Secret, TTL курсора 1 мин);
#  6) значения Secret не попали в сохранённые файлы.
# Результат: $OUT (по умолчанию bench/results/sis4/k8s/): console.txt и json страниц.
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
OUT=${OUT:-bench/results/sis4/k8s}
PA=${PA:-18281} PB=${PB:-18282}
mkdir -p "$OUT"
LOG="$OUT/console.txt"; : > "$LOG"
say() { echo "$*" | tee -a "$LOG"; }
fail() { say "ПРОВЕРКА НЕ ПРОЙДЕНА: $*"; exit 1; }
PFS=() PF_DIR=""
# kill + wait: порт освобождается до следующего pf_start на нём же.
pf_stop() { local p; for p in "${PFS[@]:-}"; do [ -n "$p" ] || continue; kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done; PFS=(); }
cleanup() { pf_stop; [ -z "$PF_DIR" ] || rm -rf -- "$PF_DIR"; toolbox_down; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
need_cluster
PF_DIR=$(mktemp -d "${TMPDIR:-/tmp}/sis4-pf.XXXXXX")

port_busy() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
alive() { local s; s=$(ps -o stat= -p "$1" 2>/dev/null) || return 1; case $s in *Z*) return 1;; esac; }
# pf_start POD PORT — port-forward к конкретному pod. kubectl запускается напрямую (не через функцию k), поэтому $! —
# PID самого kubectl, и pf_stop/cleanup завершают именно его. Готовность засчитывается, только если порт до запуска
# был свободен, этот процесс жив, сам сообщил о прослушивании 127.0.0.1:PORT и /livez отвечает.
pf_start() {
  local pod=$1 port=$2 log="$PF_DIR/pf-$2.log" pid
  port_busy "$port" && fail "порт 127.0.0.1:$port уже занят (старый kubectl port-forward? pgrep -fl port-forward); освободите его или задайте PA/PB"
  kubectl --context "$KCTX" -n "$NS" port-forward "pod/$pod" "$port:8080" >"$log" 2>&1 &
  pid=$!; PFS+=("$pid")
  for _ in $(seq 1 50); do
    alive "$pid" || fail "kubectl port-forward к $pod на :$port завершился: $(tr '\n' ' ' < "$log")"
    grep -qF "Forwarding from 127.0.0.1:$port -> 8080" "$log" && curl -fsS "http://127.0.0.1:$port/livez" >/dev/null 2>&1 && return
    sleep 0.2
  done
  fail "port-forward к $pod на :$port не заработал за 10 с: $(tr '\n' ' ' < "$log")"
}
code() { curl -s -o /dev/null -w '%{http_code}' "$1"; }
# Код ответа изнутри кластера (busybox wget в pod catalog-toolbox).
incluster() { k exec catalog-toolbox -- sh -c "wget -S -T 3 -O /dev/null '$1' 2>&1 | awk '/HTTP\\//{c=\$2} END{print c+0}'"; }

say "# SIS #4: проверка Deployment catalog-api в kind ($(date -u +%Y-%m-%dT%H:%M:%SZ))"
say "kind: $("$KIND" version)"
say "kubectl: $(kubectl version --context "$KCTX" -o json | jq -r '"client " + .clientVersion.gitVersion + ", server " + .serverVersion.gitVersion')"
say "контекст $KCTX, namespace $NS, узел $(k get nodes -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || kubectl --context "$KCTX" get nodes -o jsonpath='{.items[0].metadata.name}')"

say "== 1. rollout status (deploy/k8s/deployment.yaml, replicas 2)"
k rollout status deployment/catalog-api --timeout=300s | tee -a "$LOG"
say "replicas: $(k get deployment catalog-api -o jsonpath='spec={.spec.replicas} ready={.status.readyReplicas} updated={.status.updatedReplicas} available={.status.availableReplicas}')"
mapfile -t BEFORE < <(api_pods)
[ "${#BEFORE[@]}" = 2 ] || fail "готовых pod API ${#BEFORE[@]}, ожидалось 2"
k get pods -l app.kubernetes.io/name=catalog-api -o wide | tee -a "$LOG"
say "образ: $(k get pods "${BEFORE[0]}" -o jsonpath='{.status.containerStatuses[0].image} {.status.containerStatuses[0].imageID}')"

say "== 2. индексы S1 (база catalog)"
kp -d catalog -tA -c "select indexname from pg_indexes where tablename='products' and indexname in ('products_cat_price_idx','products_brand_price_idx') order by 1" | tee -a "$LOG"
[ "$(kp -d catalog -tAc "select count(*) from pg_indexes where tablename='products' and indexname in ('products_cat_price_idx','products_brand_price_idx')")" = 2 ] || fail "нет индексов S1"
say "products: $(kp -d catalog -tAc 'select count(*) from products')"

toolbox_up
Q="category=2&sort=price_asc&limit=20"
# check_pair TAG A B — здоровье и перенос курсора между pod A и B; курсор стр.1 A сохраняется в FIRST_CURSOR.
check_pair() {
  local tag=$1 A=$2 B=$3 d="$OUT/$1"; mkdir -p "$d"
  say "== [$tag] здоровье pod"
  pf_start "$A" "$PA"; pf_start "$B" "$PB"
  for pp in "$A:$PA" "$B:$PB"; do
    local pod=${pp%%:*} port=${pp##*:} ip lz rz ilz irz
    ip=$(k get pod "$pod" -o jsonpath='{.status.podIP}')
    lz=$(code "http://127.0.0.1:$port/livez"); rz=$(code "http://127.0.0.1:$port/readyz")
    ilz=$(incluster "http://$ip:8080/livez"); irz=$(incluster "http://$ip:8080/readyz")
    say "  $pod ($ip): port-forward livez=$lz readyz=$rz; изнутри кластера livez=$ilz readyz=$irz"
    [ "$lz$rz$ilz$irz" = 200200200200 ] || fail "$pod: health не 200"
  done
  local sc sr
  sc=$(incluster "http://catalog-api:8080/v1/categories"); sr=$(incluster "http://catalog-api:8080/readyz")
  say "  через Service catalog-api:8080 (из pod catalog-toolbox): /v1/categories=$sc /readyz=$sr"
  [ "$sc$sr" = 200200 ] || fail "Service не отвечает 200"

  say "== [$tag] перенос курсора A=$A → B=$B ($Q)"
  curl -fsS "http://127.0.0.1:$PA/v1/search?$Q" > "$d/page1-A.json"
  local cur enc codeA codeB idsA idsB p1last p2first
  cur=$(jq -r .next_cursor "$d/page1-A.json")
  [ -n "$cur" ] && [ "$cur" != null ] || fail "нет next_cursor на первой странице"
  FIRST_CURSOR=$cur
  say "  A стр.1: $(jq -c '[.items[].id] | {n: length, first: .[0], last: .[-1]}' "$d/page1-A.json")"
  enc=$(jq -rn --arg c "$cur" '$c|@uri')
  codeA=$(curl -s -o "$d/page2-A.json" -w '%{http_code}' "http://127.0.0.1:$PA/v1/search?$Q&cursor=$enc")
  codeB=$(curl -s -o "$d/page2-B.json" -w '%{http_code}' "http://127.0.0.1:$PB/v1/search?$Q&cursor=$enc")
  say "  стр.2 по курсору A: на A=$codeA, на B=$codeB"
  [ "$codeA" = 200 ] && [ "$codeB" = 200 ] || fail "курсор A не принят"
  idsA=$(jq -c '[.items[].id]' "$d/page2-A.json"); idsB=$(jq -c '[.items[].id]' "$d/page2-B.json")
  [ "$idsA" = "$idsB" ] || fail "страница 2 на B отличается от A"
  say "  стр.2 B == стр.2 A: $(jq -c '{n: length, first: .[0], last: .[-1]}' <<<"$idsB")"
  p1last=$(jq '.items[-1].price_minor' "$d/page1-A.json"); p2first=$(jq '.items[0].price_minor' "$d/page2-B.json")
  [ "$p2first" -ge "$p1last" ] || fail "порядок цен нарушен на стыке страниц"
  [ "$(jq -c '[.items[].id]' "$d/page1-A.json" | jq --argjson b "$idsB" '[.[] | select(. as $x | $b | index($x))] | length')" = 0 ] || fail "дубли между страницами"
  say "  стык страниц: цена последнего стр.1 = $p1last <= цена первого стр.2 = $p2first; дублей нет"
  local single alt
  single=$(chain single); alt=$(chain alt)
  printf '%s\n' "$single" > "$d/chain-A.txt"; printf '%s\n' "$alt" > "$d/chain-ABABA.txt"
  [ "$single" = "$alt" ] || fail "цепочка A,B,A,B,A отличается от A"
  [ "$(tr -s '[],' '\n\n\n' <<<"$single" | grep -c .)" = 100 ] || fail "в цепочке не 100 товаров"
  [ "$(tr -s '[],' '\n\n\n' <<<"$single" | grep . | sort | uniq -d | wc -l | tr -d ' ')" = 0 ] || fail "дубли в цепочке"
  say "  цепочка 5 страниц A,B,A,B,A совпадает с выдачей одного A: да (100 товаров, без дублей)"
  pf_stop
}
# chain single|alt — 5 страниц подряд; alt: чётные шаги на A, нечётные на B.
chain() { local c="" ids="" port r; for i in 0 1 2 3 4; do port=$PA; [ "$1" = alt ] && [ $((i%2)) = 1 ] && port=$PB
  r=$(curl -fsS "http://127.0.0.1:$port/v1/search?$Q${c:+&cursor=$(jq -rn --arg c "$c" '$c|@uri')}")
  ids="$ids$(jq -c '[.items[].id]' <<<"$r")"; c=$(jq -r .next_cursor <<<"$r"); done; echo "$ids"; }

check_pair before "${BEFORE[0]}" "${BEFORE[1]}"
OLD_CURSOR=$FIRST_CURSOR; T_OLD=$(date +%s)

say "== 5. kubectl rollout restart"
say "pod до: ${BEFORE[*]}"
k rollout restart deployment/catalog-api | tee -a "$LOG"
k rollout status deployment/catalog-api --timeout=300s | tee -a "$LOG"
for _ in $(seq 1 60); do mapfile -t AFTER < <(api_pods)
  [ "${#AFTER[@]}" = 2 ] && [ "$(k get pods -l app.kubernetes.io/name=catalog-api --no-headers | wc -l | tr -d ' ')" = 2 ] && break; sleep 1; done
[ "${#AFTER[@]}" = 2 ] || fail "после restart готовых pod ${#AFTER[@]}"
say "pod после: ${AFTER[*]}"
for p in "${AFTER[@]}"; do for b in "${BEFORE[@]}"; do [ "$p" != "$b" ] || fail "pod $p не пересоздан"; done; done
k get pods -l app.kubernetes.io/name=catalog-api -o wide | tee -a "$LOG"
say "replicas: $(k get deployment catalog-api -o jsonpath='spec={.spec.replicas} ready={.status.readyReplicas} updated={.status.updatedReplicas} available={.status.availableReplicas}')"

AGE=$(( $(date +%s) - T_OLD ))
pf_start "${AFTER[1]}" "$PB"
ENC=$(jq -rn --arg c "$OLD_CURSOR" '$c|@uri')
C=$(curl -s -o "$OUT/before/page2-old-cursor-on-new-pod.json" -w '%{http_code}' "http://127.0.0.1:$PB/v1/search?$Q&cursor=$ENC")
pf_stop
if [ "$AGE" -lt 55 ]; then
  [ "$C" = 200 ] || fail "курсор старого pod не принят новым ($C)"
  [ "$(jq -c '[.items[].id]' "$OUT/before/page2-old-cursor-on-new-pod.json")" = "$(jq -c '[.items[].id]' "$OUT/before/page2-A.json")" ] || fail "стр.2 по старому курсору на новом pod отличается"
  say "курсор, выданный ${BEFORE[0]} до restart (возраст ${AGE} с), на новом pod ${AFTER[1]}: $C, страница совпадает со стр.2 до restart"
else
  say "курсор, выданный до restart, старше 55 с (${AGE} с, TTL 1 мин) — проверка старый→новый пропущена (ответ $C)"
fi
check_pair after "${AFTER[0]}" "${AFTER[1]}"

say "== 6. секреты в сохранённых файлах"
leak=0
for key in password admin-dsn; do v=$(k get secret postgres -o jsonpath="{.data.$key}" | base64 -d)
  grep -rqF -- "$v" "$OUT" && { leak=1; say "  значение postgres/$key найдено в $OUT"; }; done
for key in pg-dsn cursor-key; do v=$(k get secret catalog-api -o jsonpath="{.data.$key}" | base64 -d)
  grep -rqF -- "$v" "$OUT" && { leak=1; say "  значение catalog-api/$key найдено в $OUT"; }; done
unset v
[ "$leak" = 0 ] || fail "секрет в файлах результатов"
say "значения Secret (пароль, DSN, cursor-key) в $OUT не найдены"
say "ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ"
