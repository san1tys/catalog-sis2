#!/usr/bin/env bash
# SIS #4: локальный стенд в отдельном kind-кластере catalog-sis4 (идемпотентно, повторный запуск ничего не ломает).
#  1) кластер kind (deploy/k8s/local/kind.yaml), если его ещё нет;
#  2) образы catalog-api:sis4 (Dockerfile), catalog-tools:sis4 (seed/migrate/loadgen) и postgres:16 → kind load;
#  3) namespace catalog-sis4, Secret postgres и catalog-api (пароль и ключ курсоров — openssl rand; создаются
#     один раз, не печатаются и никуда не пишутся);
#  4) PostgreSQL 16 (StatefulSet + PVC), catalog_seed на 1 030 927 товаров (Job seed; пропускается, если checksum совпал),
#     рабочая база catalog = TEMPLATE catalog_seed (если её нет) + индексы S1 (Job migrate);
#  5) API: kubectl apply -f deploy/k8s/ (Deployment на 2 pod + Service), rollout status.
# Нужны: docker, kubectl, kind, jq; бинарники bin/linux/{seed,migrate,loadgen,catalog-events} (make sis4-build-tools).
set -euo pipefail
cd "$(dirname "$0")/../.."
. bench/sis4/k8s-lib.sh
OUT=${OUT:-bench/results/sis4/k8s}
SKIP_BUILD=${SKIP_BUILD:-0}
mkdir -p "$OUT"
TMP=$(mktemp -d -t catalog-sis4-secrets.XXXXXX); chmod 700 "$TMP"
SECRET_FILES="password admin-dsn pg-dsn cursor-key image.tar"
wipe_tmp() { for f in $SECRET_FILES; do rm -f -- "${TMP:?}/$f"; done; rmdir -- "${TMP:?}" 2>/dev/null || true; }
trap wipe_tmp EXIT

for b in seed migrate loadgen catalog-events; do [ -x "bin/linux/$b" ] || { echo "нет bin/linux/$b (make sis4-build-tools)" >&2; exit 1; }; done

echo "== 1. кластер kind $CLUSTER"
if cluster_exists; then echo "уже есть"; else "$KIND" create cluster --config "$LOCAL/kind.yaml" --wait 180s; fi

echo "== 2. образы"
if [ "$SKIP_BUILD" != 1 ]; then
  # --provenance=false: без attestation ID образа воспроизводим, и повторный up не перезапускает pod без изменений.
  docker build -q --provenance=false -t "$API_IMAGE" . >/dev/null
  docker build -q --provenance=false -t "$TOOLS_IMAGE" -f "$LOCAL/tools.Dockerfile" bin/linux >/dev/null
fi
# kind load docker-image не справляется с мультиплатформенными образами из containerd-хранилища Docker Desktop
# (postgres:16: "content digest ... not found"). Для них — docker save одной платформы + kind load image-archive.
load_image() {
  if "$KIND" load docker-image "$1" --name "$CLUSTER" >/dev/null 2>&1; then echo "загружен $1 ($(docker image inspect -f '{{.Id}}' "$1"))"; return; fi
  docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" "$1" -o "$TMP/image.tar"
  "$KIND" load image-archive "$TMP/image.tar" --name "$CLUSTER" >/dev/null
  rm -f -- "${TMP:?}/image.tar"
  echo "загружен $1 (архив одной платформы)"
}
for img in "$API_IMAGE" "$TOOLS_IMAGE"; do load_image "$img"; done
if docker exec "$NODE" crictl inspecti "docker.io/library/$PG_IMAGE" >/dev/null 2>&1; then echo "$PG_IMAGE уже на узле"; else load_image "$PG_IMAGE"; fi

echo "== 3. namespace и Secret"
kubectl --context "$KCTX" apply -f "$LOCAL/namespace.yaml" >/dev/null
if k get secret postgres >/dev/null 2>&1; then
  echo "Secret postgres и catalog-api уже есть (не пересоздаются: пароль уже записан в том PostgreSQL)"
else
  # Значения пишутся только во временные файлы (0600) и передаются kubectl через --from-file — не в аргументах процессов.
  PW=$(openssl rand -hex 24)
  umask 077
  printf '%s' "$PW" > "$TMP/password"
  printf 'postgres://catalog:%s@postgres:5432/postgres?sslmode=disable' "$PW" > "$TMP/admin-dsn"
  printf 'postgres://catalog:%s@postgres:5432/catalog?sslmode=disable' "$PW" > "$TMP/pg-dsn"
  openssl rand -base64 32 | tr -d '\n' > "$TMP/cursor-key"
  unset PW
  k create secret generic postgres --from-file=password="$TMP/password" --from-file=admin-dsn="$TMP/admin-dsn" >/dev/null
  k create secret generic catalog-api --from-file=pg-dsn="$TMP/pg-dsn" --from-file=cursor-key="$TMP/cursor-key" >/dev/null
  for f in $SECRET_FILES; do rm -f -- "${TMP:?}/$f"; done
  echo "созданы Secret postgres (password, admin-dsn) и catalog-api (pg-dsn, cursor-key)"
fi

echo "== 4. PostgreSQL"
k apply -f "$LOCAL/postgres.yaml" >/dev/null
wait_pg
kp -d postgres -tAc 'select version()'
if checksum_ok catalog_seed; then
  echo "catalog_seed уже готов (checksum совпал)"
else
  echo "seed catalog_seed: 1 030 927 товаров (Job catalog-seed, несколько минут)"
  run_job "$LOCAL/seed-job.yaml" catalog-seed 60m "$OUT/seed.log"
  cat "$OUT/seed.log"
  checksum_ok catalog_seed || { echo "checksum catalog_seed не совпал" >&2; exit 1; }
  kp -d postgres -qc 'DROP DATABASE IF EXISTS catalog WITH (FORCE)'
fi
echo "checksum catalog_seed: $EXPECT_CHECKSUM"
if [ "$(kp -d postgres -tAc "select count(*) from pg_database where datname='catalog'")" = 0 ]; then
  k scale deployment/catalog-api --replicas=0 >/dev/null 2>&1 || true
  kp -d postgres -qc 'CREATE DATABASE catalog TEMPLATE catalog_seed'
  echo "catalog создана из catalog_seed"
fi
run_job "$LOCAL/migrate-job.yaml" catalog-migrate 10m "$OUT/migrate.log"
cat "$OUT/migrate.log"

echo "== 5. API (deploy/k8s/)"
IMG_ID=$(docker image inspect -f '{{.Id}}' "$API_IMAGE")
OLD_ID=$(k get deployment catalog-api -o jsonpath='{.metadata.annotations.catalog-sis4/image-id}' 2>/dev/null || true)
k apply -f deploy/k8s/ >/dev/null
# Тег образа тот же (catalog-api:sis4): если загружен новый образ, pod нужно перезапустить явно.
if [ -n "$OLD_ID" ] && [ "$OLD_ID" != "$IMG_ID" ]; then echo "образ API изменился — rollout restart"; k rollout restart deployment/catalog-api >/dev/null; fi
k annotate deployment catalog-api --overwrite "catalog-sis4/image-id=$IMG_ID" >/dev/null
k rollout status deployment/catalog-api --timeout=300s
k get pods -o wide
echo "СТЕНД ГОТОВ: kubectl --context $KCTX -n $NS get pods"
