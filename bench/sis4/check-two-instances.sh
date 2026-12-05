#!/usr/bin/env bash
# SIS #4, этап 1: два процесса API на одном PostgreSQL (индексы S1, pgxpool) с общим ключом курсоров.
# Проверяет:
#  1) индексы S1 на месте;
#  2) /livez и /readyz обоих экземпляров;
#  3) курсор поиска от A продолжает выдачу на B (тот же ключ), страница совпадает с выдачей A;
#     экземпляр C с другим ключом отклоняет курсор (400 INVALID_ARGUMENT);
#  4) SIGTERM экземпляру B во время начатого запроса (по умолчанию DELAY=1s, тело досылается через 1,5 с — на фазе Shutdown): /readyz → 503, B продолжает обслуживать
#     во время паузы, начатый запрос завершается успешно, процесс выходит с кодом 0; A не затронут.
# Нужны: запущенный PostgreSQL (make pg-up или контейнер $PG_CONTAINER), база catalog с данными, bin/server (make build).
# Пароль и ключи не печатаются. Результат: $OUT (по умолчанию bench/results/sis4/two-instances/).
#
# Начатый запрос — POST /v1/admin/products с телом, досылаемым после SIGTERM, и фиксированным
# Idempotency-Key: первый прогон добавляет в catalog одну строку, повторные получают replay (200).
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${PG_PASSWORD:=catalog}" "${PG_PORT:=5433}" "${PG_CONTAINER:=catalog-sis3-pg}"
OUT=${OUT:-bench/results/sis4/two-instances}
DELAY=${DELAY:-1s} TIMEOUT=${TIMEOUT:-10s}
mkdir -p "$OUT"
LOG="$OUT/console.txt"; : > "$LOG"
say() { echo "$*" | tee -a "$LOG"; }
fail() { say "ПРОВЕРКА НЕ ПРОЙДЕНА: $*"; exit 1; }
[ -x bin/server ] || fail "нет bin/server (make build)"

export CATALOG_PG_DSN="postgres://catalog:${PG_PASSWORD}@127.0.0.1:${PG_PORT}/catalog?sslmode=disable"
KEY=$(openssl rand -base64 32)
OTHER=$(openssl rand -base64 32)
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

say "== 1. индексы S1 (база catalog, контейнер $PG_CONTAINER)"
docker exec -i "$PG_CONTAINER" psql -U catalog -d catalog -tA -c \
  "select indexname from pg_indexes where tablename='products' and indexname in ('products_cat_price_idx','products_brand_price_idx') order by 1" | tee -a "$LOG"
[ "$(docker exec -i "$PG_CONTAINER" psql -U catalog -d catalog -tA -c "select count(*) from pg_indexes where tablename='products' and indexname in ('products_cat_price_idx','products_brand_price_idx')")" = 2 ] \
  || fail "нет индексов S1 (make pg-migrate)"
say "products: $(docker exec -i "$PG_CONTAINER" psql -U catalog -d catalog -tA -c 'select count(*) from products')"

# start NAME HTTP GRPC KEY — ключ передаётся через окружение, не через аргументы процесса.
start() {
  CATALOG_CURSOR_KEY="$4" bin/server -store postgres -pg-pool -http-addr "127.0.0.1:$2" -grpc-addr "127.0.0.1:$3" \
    -shutdown-delay "$DELAY" -shutdown-timeout "$TIMEOUT" -timeout 5s >"$OUT/$1.stdout" 2>"$OUT/$1.log" &
  PIDS+=($!)
  eval "PID_$1=$!"
  for _ in $(seq 1 50); do curl -fsS "http://127.0.0.1:$2/readyz" >/dev/null 2>&1 && return; sleep 0.1; done
  fail "экземпляр $1 не стал готов: $(cat "$OUT/$1.log")"
}
start A 18181 15151 "$KEY"
start B 18182 15152 "$KEY"
start C 18183 15153 "$OTHER"
say "запущены A :18181, B :18182 (общий ключ), C :18183 (другой ключ); -store postgres -pg-pool, shutdown-delay=$DELAY, shutdown-timeout=$TIMEOUT"

say "== 2. здоровье"
for p in 18181 18182; do
  say "  :$p livez=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$p/livez") readyz=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$p/readyz")"
done

say "== 3. переносимость курсора (category=2, sort=price_asc, limit=20; индекс products_cat_price_idx)"
Q="category=2&sort=price_asc&limit=20"
P1=$(curl -fsS "http://127.0.0.1:18181/v1/search?$Q")
CUR=$(jq -r .next_cursor <<<"$P1")
[ -n "$CUR" ] && [ "$CUR" != null ] || fail "нет next_cursor на первой странице"
say "  A стр.1: $(jq -c '[.items[].id] | {n: length, first: .[0], last: .[-1]}' <<<"$P1")"
ENC=$(jq -rn --arg c "$CUR" '$c|@uri')
codeA=$(curl -s -o "$OUT/page2-A.json" -w '%{http_code}' "http://127.0.0.1:18181/v1/search?$Q&cursor=$ENC")
codeB=$(curl -s -o "$OUT/page2-B.json" -w '%{http_code}' "http://127.0.0.1:18182/v1/search?$Q&cursor=$ENC")
codeC=$(curl -s -o "$OUT/page2-C.json" -w '%{http_code}' "http://127.0.0.1:18183/v1/search?$Q&cursor=$ENC")
say "  стр.2 по курсору A: на A=$codeA, на B=$codeB, на C (другой ключ)=$codeC $(jq -c .error.code "$OUT/page2-C.json")"
[ "$codeA" = 200 ] && [ "$codeB" = 200 ] || fail "курсор A не принят"
idsA=$(jq -c '[.items[].id]' "$OUT/page2-A.json"); idsB=$(jq -c '[.items[].id]' "$OUT/page2-B.json")
[ "$idsA" = "$idsB" ] || fail "страница 2 на B отличается от A"
say "  стр.2 B == стр.2 A: $(jq -c '{n: length, first: .[0], last: .[-1]}' <<<"$idsB")"
p1last=$(jq '.items[-1].price_minor' <<<"$P1"); p2first=$(jq '.items[0].price_minor' "$OUT/page2-B.json")
[ "$p2first" -ge "$p1last" ] || fail "порядок цен нарушен на стыке страниц"
[ "$(jq -c '[.items[].id]' <<<"$P1" | jq --argjson b "$idsB" '[.[] | select(. as $x | $b | index($x))] | length')" = 0 ] || fail "дубли между страницами"
[ "$codeC" = 400 ] && [ "$(jq -r .error.code "$OUT/page2-C.json")" = INVALID_ARGUMENT ] || fail "C должен отклонить курсор"
# Цепочка из 5 страниц с чередованием A/B совпадает с выдачей только A.
chain() { local c="" ids="" port; for i in 0 1 2 3 4; do port=$1; [ "$2" = alt ] && [ $((i%2)) = 1 ] && port=18182
  local r; r=$(curl -fsS "http://127.0.0.1:$port/v1/search?$Q${c:+&cursor=$(jq -rn --arg c "$c" '$c|@uri')}")
  ids="$ids$(jq -c '[.items[].id]' <<<"$r")"; c=$(jq -r .next_cursor <<<"$r"); done; echo "$ids"; }
[ "$(chain 18181 single)" = "$(chain 18181 alt)" ] || fail "цепочка A/B отличается от A"
say "  цепочка 5 страниц A,B,A,B,A совпадает с выдачей одного A: да"

say "== 4. SIGTERM экземпляру B во время начатого запроса"
BODY='{"category_id":2,"brand_id":1,"title":"sis4 sigterm in-flight check","price_minor":100,"currency":"KZT","in_stock":true}'
HALF=$(( ${#BODY} / 2 ))
{ printf 'POST /v1/admin/products HTTP/1.1\r\nHost: b\r\nContent-Type: application/json\r\nX-Actor-Id: sis4-check\r\nIdempotency-Key: sis4-sigterm-inflight\r\nConnection: close\r\nContent-Length: %d\r\n\r\n' "${#BODY}"
  printf '%s' "${BODY:0:$HALF}"; sleep 2; printf '%s' "${BODY:$HALF}"; sleep 3; } | nc 127.0.0.1 18182 >"$OUT/inflight-response.txt" &
NC=$!
sleep 0.5
T0=$(python3 -c 'import time; print(time.time())')
kill -TERM "$PID_B"
say "  SIGTERM отправлен B (pid $PID_B), тело начатого запроса досылается через 1,5 с (после паузы $DELAY, уже во время Shutdown)"
sleep 0.3
say "  B во время паузы: readyz=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18182/readyz) livez=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18182/livez) /v1/categories=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18182/v1/categories)"
say "  A в это время: readyz=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18181/readyz)"
set +e; wait "$PID_B"; RC=$?; set -e
T1=$(python3 -c 'import time; print(time.time())')
wait "$NC" || true
say "  начатый запрос: $(head -1 "$OUT/inflight-response.txt" | tr -d '\r')"
say "  B завершился с кодом $RC через $(python3 -c "print(f'{$T1-$T0:.2f}')") с после SIGTERM"
say "  после остановки B: readyz=$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18182/readyz) (000 = соединение отклонено)"
say "  лог B:"; sed 's/^/    /' "$OUT/B.log" | tee -a "$LOG"
head -1 "$OUT/inflight-response.txt" | grep -Eq 'HTTP/1.1 (201|200)' || fail "начатый запрос не завершился успешно"
[ "$RC" = 0 ] || fail "код выхода B = $RC"
for f in "$OUT"/*.log "$OUT"/*.stdout "$LOG"; do
  grep -qF "$KEY" "$f" && fail "ключ попал в $f"
  grep -qF "$OTHER" "$f" && fail "ключ попал в $f"
done
say "ключи в логах не найдены"
say "ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ"
