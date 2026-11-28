#!/usr/bin/env bash
# Smoke S2b: два API на одной БД — A напрямую в PostgreSQL (без пула), B через pgxpool -> PgBouncer (transaction mode, simple protocol).
# Сравнивает ответы GET/Search/Categories и проходит CRUD+идемпотентность. Нужны: PG_CONTAINER, PG_PASSWORD (не печатается), PgBouncer (alias pgbouncer) в сети NET.
set -euo pipefail
: "${PG_CONTAINER:?}" "${PG_PASSWORD:?}"
NET=${NET:-catalog-sis3-internal}; IMG=${IMG:-alpine:3.20}; ROOT=$(pwd)
export CATALOG_PG_DSN_A="postgres://catalog:${PG_PASSWORD}@postgres:5432/catalog?sslmode=disable"
export CATALOG_PG_DSN_B="postgres://catalog:${PG_PASSWORD}@pgbouncer:6432/catalog?sslmode=disable"
cleanup() { docker rm -f smoke-api-a smoke-api-b >/dev/null 2>&1 || true; }; trap cleanup EXIT; cleanup
docker run -d --name smoke-api-a --network "$NET" -e CATALOG_PG_DSN="$CATALOG_PG_DSN_A" -v "$ROOT/bin/linux/server:/server:ro" "$IMG" /server -store postgres -http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051 -pg-diag >/dev/null
docker run -d --name smoke-api-b --network "$NET" -e CATALOG_PG_DSN="$CATALOG_PG_DSN_B" -v "$ROOT/bin/linux/server:/server:ro" "$IMG" /server -store postgres -http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051 -pg-pool -pg-max-conns 20 -pg-simple-protocol -pg-diag >/dev/null
sleep 3
docker logs smoke-api-b 2>&1 | head -3 || true
docker run --rm --network "$NET" "$IMG" sh -c '
set -e; apk add -q curl >/dev/null
A=http://smoke-api-a:8080; B=http://smoke-api-b:8080; fail=0
chk() { # path
  a=$(curl -s -o /tmp/a -w "%{http_code}" "$A$1"); b=$(curl -s -o /tmp/b -w "%{http_code}" "$B$1"); sed -i -e "s/\"request_id\":\"[0-9a-f]*\"//" -e "s/\"next_cursor\":\"[^\"]*\"/\"next_cursor\":\"X\"/" /tmp/a /tmp/b  # request_id и HMAC-подпись курсора (ключ случайный на процесс, внутри срок жизни) и next_cursor различаются по построению
  if [ "$a" = "$b" ] && cmp -s /tmp/a /tmp/b; then echo "OK   $a $1"; else echo "DIFF $a/$b $1"; tail -c 160 /tmp/a; echo; tail -c 160 /tmp/b; echo; fail=1; fi; }
for id in 1 2 3 500 123456 1030927 999999999; do chk /v1/products/$id; done
chk /v1/categories
chk "/v1/search?category_id=5&sort=price_asc&limit=24"
chk "/v1/search?category_id=5&sort=newest&limit=24"
chk "/v1/search?brand_id=3&price_min=150000&price_max=350000&sort=price_asc&limit=24"
chk "/v1/search?q=a&limit=24"
echo "--- CRUD через B (pgbouncer), чтение с A"
body="{\"category_id\":2,\"brand_id\":1,\"title\":\"smoke тест\",\"description\":\"d\",\"price_minor\":12345,\"currency\":\"KZT\",\"in_stock\":true,\"attributes\":{\"color\":\"black\"},\"image_keys\":[\"p/x.jpg\"]}"
k=smoke-$(date +%s)
r1=$(curl -s -w " %{http_code}" -X POST "$B/v1/admin/products" -H "Content-Type: application/json" -H "X-Actor-Id: smoke" -H "Idempotency-Key: $k" -d "$body")
r2=$(curl -s -w " %{http_code}" -X POST "$A/v1/admin/products" -H "Content-Type: application/json" -H "X-Actor-Id: smoke" -H "Idempotency-Key: $k" -d "$body")
echo "create B: ${r1##* }  replay A: ${r2##* }"
id=$(echo "$r1" | sed -n "s/.*\"id\":\([0-9]*\).*/\1/p" | head -1); echo "id=$id"
[ -n "$id" ] || { echo "нет id: $r1"; exit 1; }
chk /v1/products/$id
echo "replay==original: $([ "${r1% *}" = "${r2% *}" ] && echo yes || echo NO)"
curl -s -o /dev/null -w "patch B: %{http_code}\n" -X PATCH "$B/v1/admin/products/$id" -H "Content-Type: application/json" -H "If-Match: \"1\"" -d "{\"price_minor\":777}"
chk /v1/products/$id
curl -s -o /dev/null -w "patch stale B (ожидается 412/409): %{http_code}\n" -X PATCH "$B/v1/admin/products/$id" -H "Content-Type: application/json" -H "If-Match: \"1\"" -d "{\"price_minor\":888}"
curl -s -o /dev/null -w "delete B: %{http_code}\n" -X DELETE "$B/v1/admin/products/$id" -H "If-Match: \"2\""
chk /v1/products/$id
echo "--- 200 запросов подряд через B (малая нагрузка), коды:"
for i in $(seq 1 200); do curl -s -o /dev/null -w "%{http_code}\n" "$B/v1/products/$((i*997%1000000+1))"; done | sort | uniq -c
exit $fail
'
echo "--- логи API-B (диагностика)"; docker stop -t 5 smoke-api-b >/dev/null; docker logs smoke-api-b 2>&1 | tail -4
