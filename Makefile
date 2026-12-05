.PHONY: build run test test-race vet bench proto

build:
	go build -o bin/server ./cmd/server
	go build -o bin/bench ./cmd/bench
	go build -o bin/catalog-events ./cmd/catalog-events

run: build
	./bin/server

test:
	go test -count=1 ./...

test-race:
	go test -race -count=1 ./...

vet:
	go vet ./...

# Сервер должен работать в другом терминале (make run).
bench: build
	./bin/bench -warmup 100 -samples 1000 -repeats 3 -out bench/results

# Для обычной сборки protoc не нужен: gen/ уже включён в проект.
proto:
	protoc -I proto --go_out=gen --go_opt=paths=source_relative \
	  --go-grpc_out=gen --go-grpc_opt=paths=source_relative catalog/v1/catalog.proto

# ---- SIS #3, S0: PostgreSQL ----
PG_PORT     ?= 5433
PG_PASSWORD ?= catalog
PG_ADMIN_DSN = postgres://catalog:$(PG_PASSWORD)@127.0.0.1:$(PG_PORT)/postgres?sslmode=disable
PG_APP_DSN   = postgres://catalog:$(PG_PASSWORD)@127.0.0.1:$(PG_PORT)/catalog?sslmode=disable
SEED_PRODUCTS ?= 2000000
PGEXEC = docker compose exec -T postgres psql -U catalog -d postgres -v ON_ERROR_STOP=1

.PHONY: pg-up pg-down pg-seed pg-seed-small pg-restore pg-restore-s0 pg-migrate pg-explain-price run-pg run-pg-s0 test-pg
pg-up:            ## поднять PostgreSQL и дождаться готовности (healthcheck)
	@PG_PORT=$(PG_PORT) PG_PASSWORD=$(PG_PASSWORD) docker compose up -d --wait
pg-down:          ## остановить (данные в томе сохраняются); `docker compose down -v` — удалить том
	docker compose down
pg-seed:          ## создать эталонную копию catalog_seed (S0, без индексов; SEED_PRODUCTS, по умолчанию 2 млн) и восстановить из неё рабочую базу catalog с индексами S1
	@echo 'seed: go run ./cmd/seed -db catalog_seed -products $(SEED_PRODUCTS) (DSN из PG_PASSWORD, не печатается)'
	@CATALOG_PG_DSN='$(PG_ADMIN_DSN)' go run ./cmd/seed -db catalog_seed -products $(SEED_PRODUCTS)
	$(MAKE) pg-restore
pg-seed-small:    ## малый режим: 1000 товаров
	$(MAKE) pg-seed SEED_PRODUCTS=1000
pg-restore-s0:    ## базовый вариант S0: catalog = точная копия catalog_seed, без поисковых индексов
	$(PGEXEC) -c 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
pg-migrate:       ## накатить индексы S1 на рабочую базу catalog (идемпотентно; для чистой и уже созданной базы)
	@CATALOG_PG_DSN='$(PG_APP_DSN)' go run ./cmd/migrate
pg-restore:       ## рабочая базу catalog из эталонной копии + индексы S1 (штатное состояние)
	$(MAKE) pg-restore-s0
	$(MAKE) pg-migrate
pg-explain-price: ## EXPLAIN (ANALYZE, BUFFERS) двух ценовых SELECT (категория, бренд) на базе catalog
	$(PGEXEC) -d catalog < bench/sis3/explain-price.sql
run-pg: build     ## сервер на PostgreSQL, штатная настройка: индексы S1 + пул соединений (-pg-pool)
	@echo 'run: ./bin/server -store postgres -pg-pool (DSN в CATALOG_PG_DSN, не печатается)'
	@CATALOG_PG_DSN='$(PG_APP_DSN)' ./bin/server -store postgres -pg-pool
run-pg-s0: build  ## базовый S0: без пула (сессия на операцию); базу сначала вернуть make pg-restore-s0
	@echo 'run: ./bin/server -store postgres (S0, без пула)'
	@CATALOG_PG_DSN='$(PG_APP_DSN)' ./bin/server -store postgres
test-pg:          ## все тесты, включая PostgreSQL (изолированные схемы в базе postgres)
	@CATALOG_TEST_PG_DSN='$(PG_ADMIN_DSN)' go test -count=1 ./...

# ---- SIS #3, S3: отдельный замер outbox (plain vs дневные RANGE-партиции), свой профиль нагрузки ----
.PHONY: build-outboxbench pg-s3-seed pg-s3
build-outboxbench: ## бинарники outboxbench: хост и linux/arm64 (для контейнера alpine в сети catalog-sis3-internal)
	go build -o bin/outboxbench ./cmd/outboxbench
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o bin/linux/outboxbench ./cmd/outboxbench
pg-s3-seed:       ## эталонные базы outbox_s3_seed_plain/part с одинаковыми данными (PG_CONTAINER=catalog-sis3-pg)
	@PG_CONTAINER=catalog-sis3-pg PG_PASSWORD=$(PG_PASSWORD) PG_PORT=$(PG_PORT) bench/sis3/run-s3-seed.sh
pg-s3: build-outboxbench ## полный цикл S3: 3 повтора × {plain, part}, результаты в bench/results/sis3/s3/
	@PG_CONTAINER=catalog-sis3-pg PG_PASSWORD=$(PG_PASSWORD) bench/sis3/run-s3-all.sh

# ---- SIS #3, S3 (outbox) с нуля: отдельный Compose-проект OUTBOX_PROJECT (compose.outbox.yaml, свои том и сеть) ----
OUTBOX_PROJECT ?= catalog-sis3-outbox
OUTBOX_PORT    ?= 15451
OUTBOX_OUT     ?= bench/results/sis3/s3/fresh-stand
OUTBOX_ENV = OUTBOX_PROJECT=$(OUTBOX_PROJECT) OUTBOX_PORT=$(OUTBOX_PORT) PG_PASSWORD=$(PG_PASSWORD)
OUTBOX_RUN = PG_CONTAINER=$(OUTBOX_PROJECT)-pg NET=$(OUTBOX_PROJECT)_default PG_PASSWORD=$(PG_PASSWORD) OUT=$(OUTBOX_OUT)
.PHONY: outbox-up outbox-seed outbox-run outbox-future outbox-down
outbox-up:        ## PostgreSQL для outbox с нуля (новый том), ничего не трогает в чужих контейнерах
	@$(OUTBOX_ENV) docker compose -f compose.outbox.yaml -p $(OUTBOX_PROJECT) up -d --wait
outbox-seed:      ## эталонные базы outbox_s3_seed_plain/part (одинаковые данные), результат в $(OUTBOX_OUT)
	@$(OUTBOX_RUN) PG_PORT=$(OUTBOX_PORT) bench/sis3/run-s3-seed.sh
outbox-run: build-outboxbench ## полный цикл: 3 повтора × {plain, part} + сводка (≈30 мин)
	@$(OUTBOX_RUN) bench/sis3/run-s3-all.sh
outbox-future: build-outboxbench ## futurecheck: вставка за пределом партиций до/после maintain
	@$(OUTBOX_RUN) bench/sis3/run-s3-future.sh
outbox-down:      ## удалить контейнер и том ТОЛЬКО проекта OUTBOX_PROJECT
	@$(OUTBOX_ENV) docker compose -f compose.outbox.yaml -p $(OUTBOX_PROJECT) down --volumes

# ---- SIS #3, S4: read replica. Стенд с нуля: отдельный Compose-проект S4_PROJECT (compose.s4.yaml, свои тома и сеть) ----
S4_PROJECT      ?= catalog-sis3-s4f
S4_PRIMARY      ?= $(S4_PROJECT)-primary
S4_REPLICA      ?= $(S4_PROJECT)-replica
S4_NET          ?= $(S4_PROJECT)_default
S4_PRIMARY_PORT ?= 15441
S4_REPLICA_PORT ?= 15442
S4_PRODUCTS     ?= 1000
S4_ENV = S4_PROJECT=$(S4_PROJECT) S4_PRIMARY_PORT=$(S4_PRIMARY_PORT) S4_REPLICA_PORT=$(S4_REPLICA_PORT) PG_PASSWORD=$(PG_PASSWORD)
S4_RUN = PG_CONTAINER=$(S4_PRIMARY) REPLICA_CONTAINER=$(S4_REPLICA) NET=$(S4_NET) PG_PASSWORD=$(PG_PASSWORD)
.PHONY: build-linux pg-s4-up pg-s4-down pg-s4-seed pg-s4-check pg-s4 pg-s4-verify
build-linux:      ## linux-бинарники server и loadgen (GOARCH по умолчанию arm64) для контейнеров стенда S4
	GOOS=linux GOARCH=$(or $(GOARCH_LINUX),arm64) CGO_ENABLED=0 go build -o bin/linux/server ./cmd/server
	GOOS=linux GOARCH=$(or $(GOARCH_LINUX),arm64) CGO_ENABLED=0 go build -o bin/linux/loadgen ./cmd/loadgen
pg-s4-up:         ## primary + standby с нуля (новые тома), ожидание streaming/async; ничего не трогает в catalog-sis3-pg
	@$(S4_ENV) bench/sis3/s4-replica-up.sh up
pg-s4-down:       ## удалить контейнеры и тома ТОЛЬКО проекта S4_PROJECT
	@$(S4_ENV) bench/sis3/s4-replica-up.sh down
pg-s4-seed:       ## catalog_seed (S4_PRODUCTS, по умолчанию 1000) на primary стенда, затем catalog = копия + индексы S1 (реплицируются)
	@CATALOG_PG_DSN='postgres://catalog:$(PG_PASSWORD)@127.0.0.1:$(S4_PRIMARY_PORT)/postgres?sslmode=disable' go run ./cmd/seed -db catalog_seed -products $(S4_PRODUCTS)
	docker exec -i $(S4_PRIMARY) psql -U catalog -d postgres -v ON_ERROR_STOP=1 -c 'DROP DATABASE IF EXISTS catalog WITH (FORCE)' -c 'CREATE DATABASE catalog TEMPLATE catalog_seed'
	@CATALOG_PG_DSN='postgres://catalog:$(PG_PASSWORD)@127.0.0.1:$(S4_PRIMARY_PORT)/catalog?sslmode=disable' go run ./cmd/migrate
pg-s4-check: build-linux ## приёмка стенда: streaming/async, запись через API видна на реплике, счётчики маршрутизации
	@$(S4_RUN) S4_PROJECT=$(S4_PROJECT) bench/sis3/s4-stand-check.sh
pg-s4-verify:     ## проверка маршрутизации и read-your-writes на живой реплике (результат в bench/results/sis3/s4/verify/ или $$OUT)
	@$(S4_RUN) bench/sis3/run-s4-verify.sh
pg-s4:            ## полный цикл S4: 3 повтора × {primary, replica}; для полного набора см. README (catalog_seed 1 030 927 товаров, EXPECT_CHECKSUM, MAX_ID)
	@$(S4_RUN) bench/sis3/run-s4-all.sh

# ---- SIS #3, итоговый бенчмарк: S0 vs штатная конфигурация, проба профиля SIS 1. Отдельный Compose-проект FINAL_PROJECT (compose.final.yaml) ----
FINAL_PROJECT ?= catalog-sis3-final
FINAL_PORT    ?= 15461
FINAL_OUT     ?= bench/results/sis3/final
FINAL_ENV = FINAL_PROJECT=$(FINAL_PROJECT) FINAL_PORT=$(FINAL_PORT) PG_PASSWORD=$(PG_PASSWORD)
.PHONY: final-up final-seed final-run final-stats final-down
final-up:         ## PostgreSQL с нуля (новый том и сеть), чужие контейнеры и тома не затрагиваются
	@$(FINAL_ENV) docker compose -f compose.final.yaml -p $(FINAL_PROJECT) up -d --wait
final-seed:       ## catalog_seed на 1 030 927 товаров (checksum 41922479563f07fd787371520ff5e955 сверяется при каждом прогоне)
	@CATALOG_PG_DSN='postgres://catalog:$(PG_PASSWORD)@127.0.0.1:$(FINAL_PORT)/postgres?sslmode=disable' go run ./cmd/seed -db catalog_seed -products 1030927
final-run: build-linux ## полный цикл ≈ 85 минут: closed16, fixed100, fixed200 (S0 vs std ×3) и sis1-probe; результат в $(FINAL_OUT)
	@PG_PASSWORD=$(PG_PASSWORD) ROOT_OUT=$(FINAL_OUT) bench/sis3/run-final-all.sh
final-stats:      ## таблицы из summary.csv
	python3 -I bench/sis3/final-stats.py $(FINAL_OUT)
final-down:       ## удалить контейнер и том ТОЛЬКО проекта FINAL_PROJECT
	@$(FINAL_ENV) docker compose -f compose.final.yaml -p $(FINAL_PROJECT) down --volumes

# ---- SIS #4, этап 1: API для нескольких pod (общий ключ курсоров, /livez, /readyz, SIGTERM) ----
.PHONY: sis4-check
sis4-check: build ## два процесса API на PostgreSQL (индексы S1, pgxpool): курсор A→B, health, SIGTERM; результат в bench/results/sis4/two-instances/
	@PG_PASSWORD=$(PG_PASSWORD) PG_PORT=$(PG_PORT) bench/sis4/check-two-instances.sh

# ---- SIS #4: локальный Kubernetes-стенд (отдельный kind-кластер catalog-sis4, namespace catalog-sis4) ----
# Стенды и тома SIS #3 не затрагиваются. Профиль базового замера (тот же — после Redis): READ_RATE/WRITE_RATE/WARMUP/DURATION.
SIS4_OUT        ?= bench/results/sis4/baseline
READ_RATE       ?= 500
WRITE_RATE      ?= 10
WARMUP          ?= 15s
DURATION        ?= 120s
SIS4_LINUX = GOOS=linux GOARCH=$(or $(GOARCH_LINUX),arm64) CGO_ENABLED=0
.PHONY: sis4-build-tools sis4-kind-up sis4-k8s-check sis4-baseline sis4-baseline-calibrate sis4-kind-down
sis4-build-tools: ## linux-бинарники seed, migrate, loadgen, catalog-events для образа инструментов catalog-tools:sis4 (+ хостовый bin/loadgen для -aggregate)
	$(SIS4_LINUX) go build -o bin/linux/seed ./cmd/seed
	$(SIS4_LINUX) go build -o bin/linux/migrate ./cmd/migrate
	$(SIS4_LINUX) go build -o bin/linux/loadgen ./cmd/loadgen
	$(SIS4_LINUX) go build -o bin/linux/catalog-events ./cmd/catalog-events
	go build -o bin/loadgen ./cmd/loadgen
sis4-kind-up: sis4-build-tools ## кластер kind, образы, PostgreSQL 16, seed 1 030 927 товаров, индексы S1, Deployment на 2 pod (идемпотентно)
	@bench/sis4/kind-up.sh
sis4-k8s-check: ## rollout (и rollout restart) 2 pod, /livez, /readyz, Service, перенос курсора между pod; результат в bench/results/sis4/k8s/
	@bench/sis4/k8s-check.sh
sis4-baseline-calibrate: ## один пробный прогон 30 с на READ_RATE (в итог не входит), результат в $(SIS4_OUT)/calibration/
	@READ_RATE=$(READ_RATE) WRITE_RATE=$(WRITE_RATE) WARMUP=$(WARMUP) DURATION=30s R=1 OUT=$(SIS4_OUT)/calibration/rate-$(READ_RATE) bench/sis4/run-baseline.sh
sis4-baseline: ## базовый замер на 1 pod без Redis/Kafka/HPA: 3 повтора + aggregate + сводка ресурсов (≈15 мин)
	@READ_RATE=$(READ_RATE) WRITE_RATE=$(WRITE_RATE) WARMUP=$(WARMUP) DURATION=$(DURATION) OUT=$(SIS4_OUT) bench/sis4/run-baseline-all.sh
sis4-kind-down: ## удалить ТОЛЬКО kind-кластер catalog-sis4 (вместе с его PVC); стенды SIS #3 не затрагиваются
	@bench/sis4/kind-down.sh

# ---- SIS #4: Redis cache-aside публичных карточек (тот же kind-стенд и профиль, 1 pod API) ----
# Кэш у API опционален: включается env CATALOG_REDIS_ADDR (run-скрипты делают kubectl set env и в конце снимают его).
REDIS_OUT   ?= bench/results/sis4/redis
CACHE_TTL   ?= 60s
HOT_IDS     ?= 1000
HOT_PERCENT ?= 90
HOT_SEED    ?= 42
REDIS_RUN = READ_RATE=$(READ_RATE) WRITE_RATE=$(WRITE_RATE) WARMUP=$(WARMUP) DURATION=$(DURATION) ROOT=$(REDIS_OUT) CACHE_TTL=$(CACHE_TTL)
.PHONY: sis4-redis-up sis4-redis-uniform sis4-redis-hot sis4-redis-check sis4-redis-compare
sis4-redis-up: sis4-build-tools ## пересобрать и загрузить образы API/инструментов (kind-up.sh), загрузить redis:7-alpine, применить deploy/k8s/local/redis.yaml
	@bench/sis4/redis-up.sh
sis4-redis-uniform: sis4-build-tools ## профиль базового замера с кэшем: 3 повтора в $(REDIS_OUT)/uniform + aggregate + stats + compare (≈15 мин)
	@$(REDIS_RUN) bench/sis4/run-redis-all.sh uniform
sis4-redis-hot: sis4-build-tools ## парные прогоны off,on ×3 на горячем наборе (HOT_IDS=$(HOT_IDS), HOT_PERCENT=$(HOT_PERCENT)) в $(REDIS_OUT)/hot/{off,on} (≈30 мин)
	@$(REDIS_RUN) HOT_IDS=$(HOT_IDS) HOT_PERCENT=$(HOT_PERCENT) HOT_SEED=$(HOT_SEED) bench/sis4/run-redis-all.sh hot
sis4-redis-check: ## короткая проверка на стенде: miss/hit, PATCH, скрытие, fallback при Redis scale 0; результат в $(REDIS_OUT)/check/console.txt
	@OUT=$(REDIS_OUT)/check bench/sis4/redis-check.sh
sis4-redis-compare: ## таблица baseline vs uniform и hot/off vs hot/on в $(REDIS_OUT)/compare.md (только чтение результатов)
	python3 -I bench/sis4/redis-compare.py --root $(REDIS_OUT) > /dev/null

# ---- SIS #4: Kafka — transactional outbox → Kafka → инвалидация кэша (тот же kind-стенд; HPA — следующий этап) ----
KAFKA_OUT   ?= bench/results/sis4/kafka
FAULT_AT    ?= 60
FAULT_FOR   ?= 90
FAULT_READ_RATE  ?= 400
FAULT_WRITE_RATE ?= 50
FAULT_DURATION   ?= 240
.PHONY: sis4-kafka-up sis4-kafka-race sis4-kafka-faults sis4-kafka-fault-kafka sis4-kafka-fault-redis
sis4-kafka-up: sis4-build-tools ## образы (+ /catalog-events), migrate (product_outbox), Redis, Kafka KRaft (1 узел), топик, outbox-relay и cache-invalidator (идемпотентно)
	@STAND_OUT=$(KAFKA_OUT)/stand bench/sis4/kafka-up.sh
sis4-kafka-race: ## гонка GET/инвалидация на 2 pod (инвалидация только через Kafka): FILL_DELAY=0s и 200ms → $(KAFKA_OUT)/race/
	@FILL_DELAY=0s OUT=$(KAFKA_OUT)/race/fill-delay-0s bench/sis4/kafka-race-check.sh
	@FILL_DELAY=200ms OUT=$(KAFKA_OUT)/race/fill-delay-200ms bench/sis4/kafka-race-check.sh
sis4-kafka-fault-kafka: ## отказ Kafka (scale 0 на FAULT_FOR с) под нагрузкой → $(KAFKA_OUT)/faults/kafka/ (≈8 мин)
	@FAULT=kafka FAULT_AT=$(FAULT_AT) FAULT_FOR=$(FAULT_FOR) READ_RATE=$(FAULT_READ_RATE) WRITE_RATE=$(FAULT_WRITE_RATE) DURATION=$(FAULT_DURATION) OUT=$(KAFKA_OUT)/faults/kafka bench/sis4/run-kafka-faults.sh
sis4-kafka-fault-redis: ## отказ Redis (scale 0 на FAULT_FOR с) под нагрузкой → $(KAFKA_OUT)/faults/redis/ (≈8 мин)
	@FAULT=redis FAULT_AT=$(FAULT_AT) FAULT_FOR=$(FAULT_FOR) READ_RATE=$(FAULT_READ_RATE) WRITE_RATE=$(FAULT_WRITE_RATE) DURATION=$(FAULT_DURATION) OUT=$(KAFKA_OUT)/faults/redis bench/sis4/run-kafka-faults.sh
sis4-kafka-faults: sis4-kafka-fault-kafka sis4-kafka-fault-redis ## оба сценария отказа подряд

# ---- SIS #4: HPA — одинаковый ступенчатый тест: 1 pod, N = maxReplicas pod, HPA 1…N (тот же kind-стенд, Redis, Kafka, outbox) ----
# Ресурсы pod API — deploy/k8s/hpa/api-resources-patch.yaml, HPA — deploy/k8s/hpa/hpa.yaml; профиль: чтения:записи = 8:1
# (как серия Kafka 400/50), 90 % GET из 1000 горячих id. Ступени READ/WRITE@DUR — флаг loadgen -stages.
HPA_OUT    ?= bench/results/sis4/hpa
HPA_STAGES ?= 200/25@90s,400/50@90s,600/75@90s,800/100@90s,1200/150@90s,1600/200@90s,2400/300@90s,3200/400@90s,4000/500@90s
HPA_MODE   ?= hpa
.PHONY: sis4-hpa-up sis4-hpa sis4-hpa-mode sis4-hpa-compare
sis4-hpa-up: sis4-build-tools ## образ инструментов (loadgen -stages), metrics-server в kind, проверка Metrics API → $(HPA_OUT)/metrics-check.txt
	@OUT=$(HPA_OUT) bench/sis4/hpa-up.sh
sis4-hpa: ## серия: one-pod, fixed-N, hpa по одному прогону с расписанием HPA_STAGES → $(HPA_OUT)/<режим>/ + compare.md (≈55 мин)
	@ROOT=$(HPA_OUT) STAGES="$(HPA_STAGES)" bench/sis4/run-hpa-all.sh
sis4-hpa-mode: ## один режим HPA_MODE=one-pod|fixed|hpa с тем же расписанием → $(HPA_OUT)/<режим>/ (без сжатия raw.csv и compare)
	@MODE=$(HPA_MODE) STAGES="$(HPA_STAGES)" bench/sis4/run-hpa.sh
sis4-hpa-compare: ## таблица сравнения режимов по ступеням $(HPA_OUT)/compare.md и compare.csv (только чтение результатов)
	python3 -I bench/sis4/hpa-compare.py --root $(HPA_OUT) > /dev/null
