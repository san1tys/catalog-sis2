#!/usr/bin/env bash
# SIS #4: короткая проверка cache-aside на kind-стенде (не замер). Нужен Redis: make sis4-redis-up.
#  1) API: 1 реплика с CATALOG_REDIS_ADDR=redis:6379 (kubectl set env), Redis FLUSHALL;
#  2) через Service catalog-api (kubectl port-forward): GET дважды → X-Cache miss, затем hit; админский GET без X-Cache;
#     PATCH (If-Match) → следующий GET miss с новой версией, затем hit; DELETE (скрытие) → публичный GET 404,
#     админский GET 200 со status=hidden;
#  3) Redis scale 0 → публичные GET успешны (X-Cache: bypass), время каждого ≤ таймаут Redis + запас;
#     Redis scale 1 → после bypass-окна снова miss → hit;
#  4) cache-stats из лога pod API. Результат — $OUT/console.txt.
# Меняет строки товаров в рабочей базе catalog (цена одного id, скрытие одного id) — run-скрипты замеров
# всё равно пересоздают catalog из catalog_seed. В конце (и при ошибке) Deployment возвращается к RESTORE_REPLICAS
# (2) репликам без Redis env, Redis — к 1 реплике.
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
OUT=${OUT:-bench/results/sis4/redis/check}
RESTORE_REPLICAS=${RESTORE_REPLICAS:-2}
REDIS_ADDR=${REDIS_ADDR:-redis:6379}; CACHE_TTL=${CACHE_TTL:-60s}
REDIS_TIMEOUT_MS=${REDIS_TIMEOUT_MS:-50}   # таймаут API по умолчанию (-redis-timeout 50ms)
SLACK_MS=${SLACK_MS:-150}                  # запас на port-forward и планировщик
PORT=${PORT:-18080}
START_ID=${START_ID:-120001}               # вне горячего набора loadgen ([max_id/4, 3*max_id/4]) и вне id писателя
need_cluster
mkdir -p "$OUT"
exec > >(tee "$OUT/console.txt") 2>&1
PF=""
FAILS=0
restore() {
  local rc=$?
  [ -z "$PF" ] || { kill_tree "$PF"; wait "$PF" 2>/dev/null || true; }
  echo "== восстановление: Redis replicas=1, API без Redis env, replicas=$RESTORE_REPLICAS"
  k scale deployment/redis --replicas=1 >/dev/null || true
  k set env deployment/catalog-api CATALOG_REDIS_ADDR- CATALOG_CACHE_TTL- >/dev/null || true
  k scale deployment/catalog-api --replicas="$RESTORE_REPLICAS" >/dev/null || true
  k rollout status deployment/redis --timeout=120s >/dev/null || true
  k rollout status deployment/catalog-api --timeout=300s || true
  exit "$rc"
}
trap restore EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

ok()   { echo "  OK   $*"; }
bad()  { echo "  FAIL $*"; FAILS=$((FAILS + 1)); }
# req METHOD PATH [curl-args...] → глобальные ST (код), XC (X-Cache или "-"), ET (ETag), MS (время, мс), BODY.
req() { local m=$1 p=$2; shift 2; local h b w
  h=$(mktemp); b=$(mktemp)
  w=$(curl -s -o "$b" -D "$h" -X "$m" -w '%{http_code} %{time_total}' "$@" "http://127.0.0.1:$PORT$p")
  ST=${w%% *}; MS=$(awk -v t="${w##* }" 'BEGIN{printf "%.1f", t*1000}')
  XC=$(awk -F': ' 'tolower($1)=="x-cache"{gsub("\r","",$2); print $2}' "$h"); XC=${XC:--}
  ET=$(awk -F': ' 'tolower($1)=="etag"{gsub("\r","",$2); print $2}' "$h")
  BODY=$(cat "$b"); rm -f "$h" "$b"
  printf '  %-6s %-28s → %s X-Cache=%-6s ETag=%-5s %6s мс\n' "$m" "$p" "$ST" "$XC" "${ET:--}" "$MS"; }
expect() { local what=$1 st=$2 xc=$3
  if [ "$ST" = "$st" ] && [ "$XC" = "$xc" ]; then ok "$what"; else bad "$what: ожидалось $st X-Cache=$xc, получено $ST X-Cache=$XC"; fi; }
rcli() { k exec deploy/redis -c redis -- redis-cli "$@" | tr -d '\r'; }
# visible_id FROM — первый id ≥ FROM, который виден публично (активен) по админскому GET.
visible_id() { local id=$1
  for _ in $(seq 1 200); do req GET "/v1/admin/products/$id" >/dev/null
    [ "$ST" = 200 ] && [ "$(jq -r .status <<<"$BODY")" = active ] && { echo "$id"; return; }; id=$((id + 1)); done
  return 1; }

echo "== $(date -u +%Y-%m-%dT%H:%M:%SZ) проверка cache-aside на $KCTX/$NS"
k rollout status deployment/redis --timeout=60s >/dev/null || { echo "нет Redis (make sis4-redis-up)"; exit 1; }
echo "== 1. API: 1 реплика с CATALOG_REDIS_ADDR=$REDIS_ADDR CATALOG_CACHE_TTL=$CACHE_TTL; Redis FLUSHALL"
k scale deployment/catalog-api --replicas=1 >/dev/null
k set env deployment/catalog-api CATALOG_REDIS_ADDR="$REDIS_ADDR" CATALOG_CACHE_TTL="$CACHE_TTL" >/dev/null
k rollout status deployment/catalog-api --timeout=300s >/dev/null
API_POD=$(api_pods | head -1)
[ "$(api_pods | wc -l | tr -d ' ')" = 1 ] || { echo "ожидался один готовый pod API: $(api_pods | tr '\n' ' ')"; }
echo "pod API: $API_POD; $(k logs "$API_POD" | grep -m1 'cache:')"
rcli FLUSHALL >/dev/null; rcli CONFIG RESETSTAT >/dev/null
k port-forward svc/catalog-api "$PORT:8080" >/dev/null 2>&1 & PF=$!
for _ in $(seq 1 50); do curl -s -o /dev/null "http://127.0.0.1:$PORT/livez" && break; sleep 0.2; done

ID=$(visible_id "$START_ID" | tail -1)
echo "== 2. hit/miss, обновление, скрытие (id=$ID)"
req GET "/v1/products/$ID"; expect "первый GET — miss" 200 miss
req GET "/v1/products/$ID"; expect "второй GET — hit" 200 hit
V=$(tr -d '"' <<<"$ET")
# Значение версионировано: "c<версия>:<json>" — карточка, "t<версия>" — tombstone (internal/cache).
KEY="catalog:v2:product:$ID"
[ "$(rcli GET "$KEY" | cut -c1-$(( ${#V} + 2 )))" = "c$V:" ] && ok "ключ $KEY в Redis — карточка версии $V, TTL $(rcli TTL "$KEY") с" || bad "в Redis нет карточки версии $V"
req GET "/v1/admin/products/$ID"; expect "админский GET без X-Cache" 200 -
NEWPRICE=$(( 4200000 + RANDOM ))
req PATCH "/v1/admin/products/$ID" -H "If-Match: \"$((V + 10))\"" -H 'Content-Type: application/json' --data "{\"price_minor\":$NEWPRICE}"
[ "$ST" = 412 ] && ok "PATCH с неверной версией — 412" || bad "PATCH с неверной версией: $ST"
req GET "/v1/products/$ID"; expect "после неуспешного PATCH кэш не тронут — hit" 200 hit
req PATCH "/v1/admin/products/$ID" -H "If-Match: \"$V\"" -H 'Content-Type: application/json' --data "{\"price_minor\":$NEWPRICE}"
[ "$ST" = 200 ] && ok "PATCH If-Match \"$V\" — 200, ETag $ET" || bad "PATCH: $ST $BODY"
V2=$(tr -d '"' <<<"$ET")
req GET "/v1/products/$ID"; expect "GET после PATCH — miss" 200 miss
[ "$(tr -d '"' <<<"$ET")" = "$V2" ] && [ "$(jq -r .price_minor <<<"$BODY")" = "$NEWPRICE" ] && ok "видна новая версия $V2 и цена $NEWPRICE" || bad "после PATCH: ETag $ET, цена $(jq -r .price_minor <<<"$BODY")"
req GET "/v1/products/$ID"; expect "повторный GET — hit новой версии" 200 hit
[ "$(tr -d '"' <<<"$ET")" = "$V2" ] || bad "hit отдал версию $ET вместо $V2"
req DELETE "/v1/admin/products/$ID" -H "If-Match: \"$V2\""
[ "$ST" = 204 ] && ok "DELETE (скрытие) — 204" || bad "DELETE: $ST $BODY"
req GET "/v1/products/$ID"; expect "публичный GET скрытого — 404 (из PostgreSQL)" 404 miss
req GET "/v1/products/$ID"; expect "повторный публичный GET скрытого — 404, не кэшируется" 404 miss
req GET "/v1/admin/products/$ID"; expect "админский GET скрытого — 200" 200 -
[ "$(jq -r .status <<<"$BODY")" = hidden ] && ok "админский GET видит status=hidden" || bad "админский GET: status $(jq -r .status <<<"$BODY")"

ID2=$(visible_id $((ID + 1)) | tail -1); ID3=$(visible_id $((ID2 + 1)) | tail -1)
echo "== 3. fallback: Redis scale 0 (id=$ID2, $ID3; потолок ${REDIS_TIMEOUT_MS}+${SLACK_MS} мс)"
req GET "/v1/products/$ID2"; req GET "/v1/products/$ID2"; expect "до отключения Redis — hit" 200 hit
k scale deployment/redis --replicas=0 >/dev/null
k wait --for=delete pod -l app.kubernetes.io/name=redis --timeout=60s >/dev/null 2>&1 || true
MAXMS=0; NBYP=0; N=0
for i in $(seq 1 20); do
  for id in "$ID2" "$ID3"; do req GET "/v1/products/$id"; N=$((N + 1))
    [ "$ST" = 200 ] && [ "$XC" = bypass ] && NBYP=$((NBYP + 1))
    MAXMS=$(awk -v a="$MAXMS" -v b="$MS" 'BEGIN{print (b > a) ? b : a}'); done
done
[ "$NBYP" = "$N" ] && ok "все $N публичных GET успешны с X-Cache: bypass" || bad "bypass: $NBYP из $N"
awk -v m="$MAXMS" -v lim=$((REDIS_TIMEOUT_MS + SLACK_MS)) 'BEGIN{exit !(m <= lim)}' && ok "max время ответа $MAXMS мс ≤ $((REDIS_TIMEOUT_MS + SLACK_MS)) мс" || bad "max время ответа $MAXMS мс > $((REDIS_TIMEOUT_MS + SLACK_MS)) мс"
req GET "/v1/admin/products/$ID2"; expect "админский GET при недоступном Redis" 200 -

echo "== 4. Redis scale 1: восстановление после bypass-окна"
k scale deployment/redis --replicas=1 >/dev/null
k rollout status deployment/redis --timeout=120s >/dev/null
sleep 2
got=""
for _ in $(seq 1 10); do req GET "/v1/products/$ID2"; [ "$XC" = miss ] && { got=miss; break; }; sleep 0.5; done
[ "$got" = miss ] && ok "после восстановления Redis — miss (кэш пуст: без персистентности)" || bad "после восстановления нет miss"
req GET "/v1/products/$ID2"; expect "затем hit" 200 hit

echo "== 5. счётчики API (последняя строка cache-stats в логе; печатается раз в 10 с)"
sleep 11
API_LOG=$(k logs "$API_POD" 2>&1 || true)
grep 'cache' <<<"$API_LOG" | grep -v '^cache-stats' | tail -5 || true
grep '^cache-stats' <<<"$API_LOG" | tail -1 || true
echo "Redis INFO stats: $(rcli INFO stats | grep -E '^keyspace_(hits|misses)' | tr '\n' ' ')"

if [ "$FAILS" = 0 ]; then echo "РЕЗУЛЬТАТ: PASS"; else echo "РЕЗУЛЬТАТ: FAIL ($FAILS)"; exit 1; fi
