#!/usr/bin/env bash
# SIS #3, S4: приёмка чистого стенда (не замер). Три проверки:
#  1) primary видит реплику в состоянии streaming / async;
#  2) новые записи через API появляются на реплике (сверка строк и checksum primary = replica напрямую в БД);
#  3) счётчики маршрутизации: публичные чтения — на replica, записи и админские чтения — на primary.
# Нужны: поднятый стенд (make pg-s4-up), данные (make pg-s4-seed), bin/linux/server (make build-linux).
# Результат: $OUT (по умолчанию bench/results/sis3/s4/fresh-stand/), код возврата 0 только если все проверки прошли.
set -euo pipefail
cd "$(dirname "$0")/../.."
S4_PROJECT=${S4_PROJECT:-catalog-sis3-s4f}
PRIMARY=${PG_CONTAINER:-$S4_PROJECT-primary}; REPLICA=${REPLICA_CONTAINER:-$S4_PROJECT-replica}
: "${PG_PASSWORD:=catalog}"
export PG_CONTAINER=$PRIMARY REPLICA_CONTAINER=$REPLICA PG_PASSWORD
export NET=${NET:-${S4_PROJECT}_default} API=${API:-$S4_PROJECT-api} N=${N:-20}
export OUT=${OUT:-bench/results/sis3/s4/fresh-stand}
mkdir -p "$OUT"
psqlc() { docker exec -i "$PRIMARY" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
psqlr() { docker exec -i "$REPLICA" psql -U catalog -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "ПРОВЕРКА НЕ ПРОЙДЕНА: $*" >&2; exit 1; }

echo "== 1. primary видит реплику (pg_stat_replication)"
psqlc -d postgres -c "select application_name, state, sync_state from pg_stat_replication" | tee "$OUT/1-replication.txt"
[ "$(psqlc -d postgres -tA -c "select count(*) from pg_stat_replication where state='streaming' and sync_state='async'")" = 1 ] || fail "нет ровно одной streaming/async реплики"
psqlr -d postgres -tA -c "select 'replica_in_recovery='||pg_is_in_recovery()" | tee -a "$OUT/1-replication.txt"

echo "== 2-3. записи через API (create/patch/delete, N=$N итераций), публичные и админские чтения"
bench/sis3/run-s4-verify.sh > "$OUT/verify-console.txt"
cat "$OUT/verify-console.txt"
for i in $(seq 1 60); do
  [ "$(psqlc -d postgres -tA -c "select coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn),-1)::bigint from pg_stat_replication limit 1")" = 0 ] && break
  [ "$i" = 60 ] && fail "реплика не догнала primary"; sleep 1
done
echo "== 2. данные на реплике после репликации"
Q="select count(*) filter (where title like 's4 verify %') as api_created, max(id) as max_id, count(*) as total from products"
psqlc -d catalog -tA -c "$Q" > "$OUT/2-primary-rows.txt"; psqlr -d catalog -tA -c "$Q" > "$OUT/2-replica-rows.txt"
psqlc -d catalog -tA < bench/results/sis3/checksum.sql > "$OUT/2-checksum-primary.txt"
psqlr -d catalog -tA < bench/results/sis3/checksum.sql > "$OUT/2-checksum-replica.txt"
echo "primary: $(cat "$OUT/2-primary-rows.txt")  replica: $(cat "$OUT/2-replica-rows.txt")"
cmp -s "$OUT/2-primary-rows.txt" "$OUT/2-replica-rows.txt" || fail "строки primary и replica различаются"
cmp -s "$OUT/2-checksum-primary.txt" "$OUT/2-checksum-replica.txt" || fail "checksum primary != replica"
[ "$(cut -d'|' -f1 "$OUT/2-replica-rows.txt")" -ge "$N" ] || fail "записи API не найдены на реплике"
python3 -I - "$OUT/read-your-writes.json" "$N" <<'PY'
import json, sys
r = json.load(open(sys.argv[1])); n = int(sys.argv[2])
assert not r["failures"], r["failures"]
assert r["admin_after_create_ok"] == r["admin_after_update_ok"] == r["admin_after_hide_ok"] == n, r
for k in ("create", "update", "hide"):
    assert r[f"visible_{k}_ms"]["not_visible_within_5s"] == 0, r
print("API: админ видит свои записи %d/%d; публичный путь увидел create/update/hide на реплике, макс. задержка видимости %s мс"
      % (n, n, max(r[f"visible_{k}_ms"]["max"] for k in ("create", "update", "hide"))))
PY

echo "== 3. маршрутизация (route-stats сервера)"
python3 -I - "$OUT/route-stats.txt" "$OUT/replica-state.txt" <<'PY' | tee "$OUT/3-routing.txt"
import json, sys
line = open(sys.argv[1]).read().split("route-stats:", 1)[1]
s = json.loads(line)
print("route-stats:", json.dumps(s, sort_keys=True))
assert s["replica_reads"] > 0 and s["replica_get"] > 0 and s["replica_search"] > 0 and s["replica_categories"] > 0, "публичные чтения не пошли на replica"
assert s["primary_get"] == s["primary_search"] == s["primary_categories"] == 0, "публичные чтения попали на primary"
assert s["primary_writes"] > 0 and s["primary_admin_get"] > 0, "записи/админские чтения не на primary"
assert s["primary_reads"] == s["primary_admin_get"], "на primary читает не только админ"
print("OK: публичные чтения (get/search/categories) только на replica: %d; на primary: записей %d, админских чтений %d"
      % (s["replica_reads"], s["primary_writes"], s["primary_admin_get"]))
st = open(sys.argv[2]).read()
assert "replica_in_recovery=true" in st and "read-only transaction" in st, "реплика принимает запись"
print("OK: реплика в recovery и отклоняет запись (read-only transaction)")
PY
echo "== ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ, артефакты: $OUT"
