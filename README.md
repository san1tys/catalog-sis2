# Product Catalog — SIS #2, SIS #3 и SIS #4

Go-сервис каталога товаров. Одна бизнес-логика доступна по двум протоколам: **gRPC/protobuf поверх HTTP/2** и **REST/JSON поверх HTTP/1.1**. Хранилище выбирается флагом: в памяти (по умолчанию) или PostgreSQL.

```text
REST/JSON клиент ── HTTP/1.1 ──┐                   ┌── memory (mutex)
                              ├── Service ── Store ┤
gRPC клиент ─────── HTTP/2 ────┘                   └── PostgreSQL (primary + опциональная реплика)
```

| Часть | О чём | Что нужно |
|---|---|---|
| **SIS #2** | протоколы, идемпотентность, таймауты и повторы, сравнение latency/payload | только Go |
| **SIS #3** | PostgreSQL: схема, индексы, пул, outbox, read replica, итоговый бенчмарк | Go, Docker, `psql` |
| **SIS #4** | несколько pod: общий ключ курсоров, `/livez`, `/readyz`, завершение по SIGTERM, манифесты Kubernetes | Go, Docker (для проверки на PostgreSQL) |

Содержание: [Запуск](#запуск) · [Контракт](#контракт) · [Идемпотентность и версии](#идемпотентность-и-версии) · [Таймауты и повторы](#таймауты-и-повторы) · [Проверки](#проверки) · [Измерения SIS #2](#измерения-sis-2) · [SIS #3](#sis-3-postgresql) · [SIS #4](#sis-4-несколько-экземпляров-api) ([Redis](#redis-cache-aside-для-публичных-карточек)) · [Границы работы](#границы-работы) · [Структура](#структура-проекта)

---

# SIS #2: REST и gRPC

## Выбор протокола и связь с SIS #1

В SIS #1 внешний API каталога описан через REST. Для SIS #2 это решение дополняется внутренним gRPC-каналом: `.proto` задаёт типизированный контракт, gRPC передаёт deadline, а protobuf позволяет сравнить компактность двоичного ответа с JSON. REST остаётся baseline. WebSocket для обычных запросов и ответов каталога не нужен.

Это дополнение к обоснованию из SIS #1, а не утверждение, что gRPC уже был выбран в исходном документе. Проверка всей архитектуры и нагрузки SIS #1 в эту работу не входит.

## Запуск

Нужен **Go 1.25 или новее** (см. `go.mod`). Для первой загрузки зависимостей нужен доступ к Go proxy. `go.sum` и сгенерированный protobuf-код лежат в репозитории; для режима в памяти Docker и protoc не нужны.

```sh
go mod download
make build
./bin/server          # или: make run
```

Сервер создаёт 2000 фиксированных товаров. По умолчанию он слушает только локальные адреса:

- REST: `http://127.0.0.1:8080`
- gRPC: `127.0.0.1:50051`

Основные флаги:

```sh
./bin/server -products 2000 -http-addr 127.0.0.1:8080 -grpc-addr 127.0.0.1:50051 -timeout 2s
```

| Флаг | Значение по умолчанию | Смысл |
|---|---|---|
| `-store` | `memory` | `memory` или `postgres` |
| `-products` | `2000` | число товаров при старте (только `memory`) |
| `-timeout` | `2s` | серверный потолок времени на вызов |
| `-pg-dsn` | `$CATALOG_PG_DSN` | строка подключения к PostgreSQL |
| `-pg-pool` | выкл. | пул соединений `pgxpool` (`-pg-max-conns`, `-pg-min-conns`, …) |
| `-pg-replica-dsn` | `$CATALOG_PG_REPLICA_DSN` | реплика для публичных чтений |

Полный список — `./bin/server -h`. Остановка — Ctrl+C. В режиме `memory` товары, изменения и ключи идемпотентности исчезают после остановки процесса.

## Контракт

| Операция | gRPC | REST |
|---|---|---|
| Карточка активного товара | `GetProduct` | `GET /v1/products/{id}` |
| Карточка любого статуса | `GetProductAdmin` | `GET /v1/admin/products/{id}` |
| Категории | `ListCategories` | `GET /v1/categories` |
| Поиск и листинг | `Search` | `GET /v1/search` |
| Создание | `CreateProduct` | `POST /v1/admin/products` |
| Изменение | `UpdateProduct` | `PATCH /v1/admin/products/{id}` |
| Скрытие | `HideProduct` | `DELETE /v1/admin/products/{id}` |

**Поиск:** `q`, `category`, `brand`, `price_min_minor`, `price_max_minor`, `sort`, `limit`, `cursor`. Размер страницы по умолчанию 24, максимум 48. Сортировки: `price_asc`, `price_desc`, `newest`. Текстовый поиск — простое вхождение в название. `relevance` здесь означает порядок id без ранжирования. Подписанный курсор действует 60 секунд и привязан к фильтрам и сортировке. Изменяющийся каталог не образует snapshot выдачи.

**Цена** — целое число в минимальных денежных единицах. Валюта только **KZT**: `price_minor: 12345` — это 123,45 KZT. **Атрибуты** — строки. При PATCH пустой объект `attributes: {}` удаляет все атрибуты, а пропуск поля или `null` их не меняет.

**Ошибки.** Доменные коды одинаковы у обоих транспортов:

| Код | REST | gRPC |
|---|---:|---|
| `INVALID_ARGUMENT` | 400 | InvalidArgument |
| `NOT_FOUND` | 404 | NotFound |
| `IDEMPOTENCY_KEY_REUSE` | 409 | AlreadyExists |
| `VERSION_CONFLICT` | 412 | FailedPrecondition |
| `RESOURCE_EXHAUSTED` | 429 | ResourceExhausted |
| `UNAVAILABLE` | 503 | Unavailable |
| `DEADLINE_EXCEEDED` | 504 | DeadlineExceeded |
| `CANCELED` | 499 | Canceled |

REST возвращает JSON с `error.code`, `message`, `request_id`. gRPC возвращает status и trailer `x-error-code` / `x-request-id`.

## Идемпотентность и версии

Создание требует `Idempotency-Key` в REST или metadata `idempotency-key` в gRPC. Ключ привязан к актору (`X-Actor-Id` / `x-actor-id`, по умолчанию `anonymous`). Актор задаёт область ключа и не является механизмом авторизации.

Хранилище атомарно проверяет ключ и hash нормализованного запроса, создаёт товар и сохраняет копию ответа (в памяти — под одним mutex). Поэтому конкурентный повтор не создаёт второй товар. Тот же запрос возвращает сохранённый результат, другое тело с тем же actor/key даёт 409. Ключ действует 24 часа. В режиме `memory` он живёт только до перезапуска процесса, после этого повтор может стать новой операцией.

Первый POST возвращает 201. Повтор возвращает 200 и `Idempotency-Replayed: true`. PATCH требует `If-Match: "<version>"` (в gRPC — `expected_version`), устаревшая версия даёт конфликт. DELETE скрывает товар, а повтор уже скрытого товара успешен.

```sh
curl -s http://127.0.0.1:8080/v1/products/1
curl -s 'http://127.0.0.1:8080/v1/search?category=2&sort=price_asc&limit=3'

# Выполнить дважды: 201, затем 200 + Idempotency-Replayed: true.
curl -i -X POST http://127.0.0.1:8080/v1/admin/products \
  -H 'Content-Type: application/json' -H 'X-Actor-Id: student' \
  -H 'Idempotency-Key: demo-create-1' -d @examples/create.json

# Тот же ключ с другим телом: 409 IDEMPOTENCY_KEY_REUSE.
curl -i -X POST http://127.0.0.1:8080/v1/admin/products \
  -H 'Content-Type: application/json' -H 'X-Actor-Id: student' \
  -H 'Idempotency-Key: demo-create-1' \
  -d '{"category_id":2,"brand_id":1,"title":"Different phone","price_minor":12345,"currency":"KZT","in_stock":true}'
```

Для ручной проверки gRPC можно установить grpcurl (reflection включена):

```sh
grpcurl -plaintext 127.0.0.1:50051 list
grpcurl -plaintext -d '{"id":1}' 127.0.0.1:50051 catalog.v1.CatalogService/GetProduct
```

## Таймауты и повторы

Обёртка `client.Resilient` одинакова для обоих транспортов:

- **чтение:** timeout 80 мс, без автоматических повторов;
- **Create и Hide:** до 3 попыток, до 1 с на попытку и до 5 с суммарно;
- **пауза между повторами:** exponential backoff с full jitter, база 20 мс, потолок 200 мс;
- **что повторяется:** только временная недоступность, перегрузка и timeout отдельной попытки;
- **PATCH** автоматически не повторяется. После неизвестного исхода клиент читает административную карточку и проверяет версию.

При повторе Create используется тот же ключ и то же тело. Исчерпание timeout не доказывает, что запись не произошла.

Клиент передаёт остаток времени через gRPC deadline или REST-заголовок `X-Request-Deadline-Ms`. Сервер дополнительно ограничивает каждый вызов `-timeout` (по умолчанию 2 с). Этот предел действует и на чтение HTTP-тела: неполная передача заканчивается 504 и закрытием соединения. После полностью прочитанного запроса дедлайн чтения сбрасывается, и следующий запрос по keep-alive получает свой бюджет. Сервис и хранилище получают тот же контекст, фоновых операций после отмены нет. Поиск проверяет отмену во время обхода и после сортировки. Синхронная операция в памяти не прерывается посреди присваивания.

```sh
# Нулевой остаток времени: 504, работа с каталогом не начинается.
curl -i http://127.0.0.1:8080/v1/products/1 -H 'X-Request-Deadline-Ms: 0'
```

## Проверки

```sh
make vet
make test-race     # без внешних зависимостей
make test-pg       # тесты на PostgreSQL, см. SIS #3
```

Тесты поднимают временные REST- и gRPC-серверы на свободных локальных портах. Проверяются:

- одинаковые ответы по обоим протоколам;
- replay и конфликт ключа, конкурентные дубликаты;
- версии, скрытие, пагинация, очистка атрибутов;
- отмена работы хранилища, серверный потолок времени, ограничение повторов;
- повтор после потери ответа уже выполненной записи и отсутствие автоповтора PATCH.

Инъекция отказов существует только в тестах.

## Измерения SIS #2

При работающем сервере, в другом терминале:

```sh
make bench
# Эквивалентно:
./bin/bench -warmup 100 -samples 1000 -repeats 3 -timeout 80ms -out bench/results
```

Benchmark читает карточку №1, страницу поиска из 24 товаров и категории. Каталог одинаков для обоих протоколов и во время сравнения не меняется. На каждую операцию, протокол и повтор приходится 100 прогревочных и 1000 измеряемых запросов. Порядок протоколов чередуется между повторами. Запросы выполняются по одному, соединения переиспользуются, retries и compression выключены.

Результаты в `bench/results`:

- [REPORT.md](bench/results/REPORT.md): таблица результатов и условия запуска;
- `raw.csv`: каждая попытка, latency, размер ответа, код ошибки;
- `summary.csv`: p50/p95/p99, успехи, ошибки и timeout по повторам и в целом;
- `environment.json`: Go, OS, архитектура, GOMAXPROCS, параметры команды.

**Payload** — размер тела ответа без HTTP-заголовков, фреймов gRPC/HTTP/2, TCP/IP и TLS. Для REST это длина JSON body, для gRPC — размер protobuf-сообщения. Latency включает вызов, сериализацию и десериализацию, а в gRPC ещё и небольшой вызов `proto.Size` для учёта payload.

Ошибки и timeout входят в квантили latency, число успешных вызовов показано отдельно. Квантили общего результата считаются по всем попыткам, а не усреднением p99 отдельных прогонов. При ошибках benchmark сохраняет результаты и завершается с ненулевым кодом. Повторный запуск заменяет файлы, для сохранения прежних результатов задайте другой `-out`.

Это **локальный последовательный microbenchmark**, а не нагрузочный тест. Он сравнивает двух конкретных клиентов и серверов на одном стенде. Он не доказывает 10 000 RPS, p99 < 80 мс на пике или production capacity из SIS #1. Характеристики железа, которые инструмент не измеряет, в отчёт не подставляются.

---

# SIS #3: PostgreSQL

Сервер работает поверх PostgreSQL с флагом `-store postgres` (DSN в `CATALOG_PG_DSN`). Эксперименты идут по этапам S0–S4, каждый воспроизводится командами `make` в отдельном Compose-проекте и не затрагивает чужие контейнеры. Общая сводка — [bench/results/sis3/REPORT.md](bench/results/sis3/REPORT.md).

| Этап | Тема | Отчёт |
|---|---|---|
| S0 | замер на 1 млн товаров: базовая схема, без индексов и пула | [s0/REPORT.md](bench/results/sis3/s0/REPORT.md) |
| S1 | поисковые индексы | [s1/REPORT.md](bench/results/sis3/s1/REPORT.md) |
| S2 | пул соединений (pgxpool, PgBouncer) и причина 503 | [s2/REPORT.md](bench/results/sis3/s2/REPORT.md) |
| S3 | outbox: обычная таблица и дневные партиции | [s3/REPORT.md](bench/results/sis3/s3/REPORT.md) |
| S4 | read replica | [s4/REPORT.md](bench/results/sis3/s4/REPORT.md) |
| Итог | S0 против штатной конфигурации, проба профиля SIS #1 | [final/REPORT.md](bench/results/sis3/final/REPORT.md) |

Схема, seed и восстановление данных описаны в [schema.md](bench/results/sis3/schema.md).

## Быстрый старт

```sh
make pg-up              # PostgreSQL в Docker
make pg-seed-small      # эталонная копия catalog_seed + рабочая база catalog
make run-pg             # сервер с индексами S1 и пулом
make test-pg            # тесты на PostgreSQL
```

`make pg-seed` делает то же самое с полным набором данных. Эталонная копия `catalog_seed` создаётся в варианте S0, без индексов. `make pg-restore` (= `pg-restore-s0` + `pg-migrate`) восстанавливает из неё рабочую базу `catalog` уже с индексами S1.

- **Индексы для существующей базы:** `make pg-migrate`. Команда идемпотентна (`CREATE INDEX IF NOT EXISTS`, `cmd/migrate`).
- **Базовый вариант S0** (без индексов и пула): `make pg-restore-s0 run-pg-s0`.
- **Планы ценовых запросов** (категория, бренд): `make pg-explain-price`.
- **Скрипты замеров** `bench/sis3/run-s*.sh` восстанавливают базу из `catalog_seed` сами и применяют `bench/sis3/s1-indexes.sql`. Тест `TestIndexesMatchBenchScript` следит, чтобы миграция и этот скрипт не расходились.

## S4: read replica

```sh
make pg-s4-up pg-s4-seed pg-s4-check   # поднять, наполнить, проверить
make pg-s4                             # нагрузочный цикл
make pg-s4-down                        # удалить только этот проект
```

Стенд `compose.s4.yaml` (проект `catalog-sis3-s4f`) состоит из primary и физической асинхронной реплики (`pg_basebackup -R`) на новых томах и сети. Проверка подтверждает три вещи: реплика в состоянии `streaming/async`, запись через API видна на реплике, публичные чтения идут на replica, а записи и админские чтения — на primary.

Сервер использует реплику, если задан `CATALOG_PG_REPLICA_DSN` (флаг `-pg-replica-dsn`). Результат проверки лежит в `bench/results/sis3/s4/fresh-stand/`. Переменные стенда (`S4_PRODUCTS`, `S4_PROJECT`, `S4_PRIMARY_PORT`, `S4_REPLICA_PORT`) и запуск на старом стенде описаны в `bench/results/sis3/s4/fresh-stand/README.md`.

## S3: outbox

Отдельный замер со своим профилем нагрузки: вставка событий (одиночная и пакетная), релей `FOR UPDATE SKIP LOCKED` с `UPDATE processed_at`, чтение по `aggregate_id` и окнам `created_at`, очистка обработанных событий старше 7 суток с проверкой, что недоставленные сохранены. Моделируется около 100 тыс. событий в сутки.

Это **отдельный стенд, а не каталог**. Таблицу `outbox_events` приложение (`cmd/server`, `internal/store`) не использует, а `products` остаётся обычной таблицей, как решено в SIS #1. Партиционирование (дневные `RANGE (created_at)`) показано на outbox, потому что именно у него есть профиль, где оно уместно. Клиент — `cmd/outboxbench` (pgxpool напрямую в PostgreSQL).

```sh
make outbox-up        # PostgreSQL 16 с нуля (проект catalog-sis3-outbox, порт 15451)
make outbox-seed      # базы plain и part с одинаковыми данными (1,4 млн событий)
make outbox-run       # 3 повтора × {plain, part} + сводка (около 35–40 минут)
make outbox-future    # вставка за пределом партиций до и после maintain
make outbox-down      # удалить контейнер и том этого проекта
```

**Будущие партиции.** Функция `outbox_ensure_partitions(ahead_days)` создаёт дневные партиции вперёд. `outboxbench maintain -ahead N [-every DUR]` вызывает её один раз или циклом. DEFAULT-партиции нет намеренно: вставка за пределом диапазона падает с SQLSTATE 23514, поэтому `maintain` нужно запускать по расписанию.

Результаты — в `bench/results/sis3/s3/fresh-stand/` (каталог меняется через `OUTBOX_OUT=...`). План по партициям даёт `bench/sis3/run-s3-explain-partitions.sh`. Прежний прогон на общем стенде: `make pg-up pg-s3-seed pg-s3`. Методика, EXPLAIN и выводы — в [s3/REPORT.md](bench/results/sis3/s3/REPORT.md).

## Итоговый бенчмарк

```sh
make final-up final-seed final-run final-stats
make final-down        # удалить только проект catalog-sis3-final
```

Стенд `compose.final.yaml` (проект `catalog-sis3-final`) создаётся с новыми томом и сетью. Генератор нагрузки `cmd/loadgen` по умолчанию работает замкнутым циклом. Флаг `-read-rate` включает фиксированный темп чтения (open-loop): задержка считается от запланированного времени, а `-max-inflight` ограничивает число запросов в полёте. Результаты S3 и S4 в итоговом отчёте взяты из сохранённых серий (`s3/fresh-stand/`, `s4/`). Цифры, планы, ограничения и команды — в [final/REPORT.md](bench/results/sis3/final/REPORT.md).

# SIS #4: несколько экземпляров API

Этап 1 — подготовка API к работе в нескольких pod Kubernetes на PostgreSQL с индексами S1 и пулом pgxpool. Redis, Kafka и HPA — следующие этапы, на этом этапе их нет.

## Один экземпляр — как раньше

`./bin/server` (или `make run`, `make run-pg`) запускается без новых настроек. Ключ подписи курсоров поиска тогда случайный на каждый процесс, и в лог пишется предупреждение: курсоры не переносимы между экземплярами. Для одного процесса это не важно.

## Общий ключ курсоров

Курсор поиска подписан HMAC-SHA256. Чтобы курсор, выданный одним pod, принимался другим, всем экземплярам нужен один ключ:

| Источник | Формат |
|---|---|
| `-cursor-key-file PATH` (приоритет) | файл, например смонтированный Secret |
| `CATALOG_CURSOR_KEY` | переменная окружения, например из `secretKeyRef` |

Ключ записывается в base64 (подходит `openssl rand -base64 32`) и после декодирования должен быть не короче 32 байт. Короткий, битый или пустой ключ — понятная ошибка при старте; значение ключа не печатается в логи и не передаётся аргументами процесса. **Ротация:** `новый,старый` (через запятую или с новой строки): новый подписывает, старый ещё принимается. Курсор живёт 1 минуту, поэтому старый ключ можно убрать через минуту после выкладки.

```sh
export CATALOG_CURSOR_KEY="$(openssl rand -base64 32)"   # один и тот же для всех экземпляров
CATALOG_PG_DSN=... ./bin/server -store postgres -pg-pool -http-addr 127.0.0.1:8081 -grpc-addr 127.0.0.1:50061 &
CATALOG_PG_DSN=... ./bin/server -store postgres -pg-pool -http-addr 127.0.0.1:8082 -grpc-addr 127.0.0.1:50062 &
```

Адреса по умолчанию остаются локальными (`127.0.0.1`); в pod — `-http-addr 0.0.0.0:8080 -grpc-addr 0.0.0.0:50051` (или `CATALOG_HTTP_ADDR`, `CATALOG_GRPC_ADDR`). Параметры pgxpool задаются флагами `-pg-pool`, `-pg-max-conns` и т.д. (в манифесте — `args`), DSN — через `CATALOG_PG_DSN`.

## Проверки здоровья

| Эндпоинт | Ответ |
|---|---|
| `GET /livez` | `200 ok`, пока процесс обслуживает HTTP. В БД не ходит: сбой PostgreSQL не перезапускает pod. |
| `GET /readyz` | `200 ok`, если хранилище отвечает (для postgres — `Ping` через пул, таймаут `-ready-timeout`, по умолчанию 1s); `503` при недоступном хранилище и во время завершения. |
| gRPC `grpc.health.v1.Health` | `SERVING` для `""` и `catalog.v1.CatalogService`; `NOT_SERVING` с начала завершения. |

Эндпоинты работают вне обёртки `/v1`: не требуют заголовков дедлайна и не меняют контракт API.

## Завершение по SIGTERM

1. `/readyz` сразу отвечает `503`, gRPC health — `NOT_SERVING`. Запросы продолжают обслуживаться.
2. Пауза `-shutdown-delay`: за это время Kubernetes убирает pod из Endpoints. По умолчанию `0`: локально балансировщика нет и ждать некого, `Ctrl-C` останавливает сервер как раньше. В манифесте — `5s`.
3. Graceful shutdown HTTP и gRPC: новые соединения не принимаются, начатые запросы дорабатывают в пределах `-shutdown-timeout` (по умолчанию `10s`: больше потолка запроса `-timeout` 2s и `WriteTimeout` 5s), затем оставшиеся соединения закрываются.
4. Закрытие пула PostgreSQL, выход с кодом 0. Повторный сигнал завершает процесс сразу.

`terminationGracePeriodSeconds` должен быть больше `shutdown-delay + shutdown-timeout`: в манифесте 20 > 5 + 10.

## Kubernetes и Docker

`deploy/k8s/` — Deployment (`replicas: 2`, `-store postgres -pg-pool`, ключ курсоров файлом из Secret, `livenessProbe` `/livez`, `readinessProbe` `/readyz`, `startupProbe`) и Service (порты 8080 и 50051). Пример Secret без реальных значений — `deploy/k8s/examples/secret.yaml` (подкаталог, чтобы `kubectl apply -f deploy/k8s/` его не применял). `Dockerfile` — multi-stage сборка в `distroless/static:nonroot`, пользователь задан числом (`USER 65532:65532`); в манифесте `runAsNonRoot: true` вместе с `runAsUser`/`runAsGroup: 65532` (с именем `nonroot` kubelet не может проверить non-root и не запускает контейнер). Файл ключа монтируется с `defaultMode: 0444`, поэтому `fsGroup` не нужен. Индексы S1 накатываются заранее (`go run ./cmd/migrate`).

```sh
kubectl create secret generic catalog-api \
  --from-literal=pg-dsn='postgres://catalog:<пароль>@<host>:5432/catalog' \
  --from-literal=cursor-key="$(openssl rand -base64 32)"
docker build -t catalog-api:sis4 . && kubectl apply -f deploy/k8s/
```

## Проверки SIS #4

- `make test-race`: `TestCursorPortableAcrossInstances` (два экземпляра на общем хранилище: выдача с чередованием A/B совпадает с выдачей одного экземпляра для REST и gRPC; другой ключ — `INVALID_ARGUMENT`; ротация; экземпляр без ключа), `TestHealthEndpoints`, `TestGracefulStopDrainsInFlight`, `TestSIGTERMGracefulShutdown` (собранный бинарник получает SIGTERM: `/readyz` → 503, начатый запрос завершается 201, код выхода 0, ключа нет в логе), `TestCursorKeyConfig`. С `make test-pg` тест переносимости идёт на общей схеме PostgreSQL.
- `make sis4-check` (нужен PostgreSQL на `PG_PORT` с базой `catalog` и индексами S1): три процесса `bin/server -store postgres -pg-pool` — A и B с общим ключом, C с другим. Курсор A продолжает выдачу на B, C отвечает 400; затем SIGTERM процессу B во время начатого POST. Результат — `bench/results/sis4/two-instances/console.txt`. Начатый запрос использует фиксированный `Idempotency-Key`: первый прогон добавляет в `catalog` одну строку (201), повторные получают replay (200).

Результат прогона на базе `catalog` (2 млн товаров, индексы S1, pgxpool): курсор A принят B (страница 2 совпадает, цепочка A,B,A,B,A совпадает с выдачей одного A), C — `400 INVALID_ARGUMENT`; после SIGTERM B отвечал `/readyz=503`, продолжая обслуживать `/v1`, начатый запрос завершился успешно на фазе shutdown, B вышел с кодом 0 через ~1,6 с (пауза 1s + ожидание запроса).

## Локальный Kubernetes-стенд (kind)

Отдельный kind-кластер `catalog-sis4` (один узел, namespace `catalog-sis4`) с тестовым PostgreSQL 16 в том же кластере. Контейнеры, тома и сети SIS #3 не используются и не затрагиваются; манифесты стенда лежат в `deploy/k8s/local/` (подкаталог: `kubectl apply -f deploy/k8s/` их не применяет). Нужны Docker, `kubectl`, `kind` (ищется в `PATH`, затем `~/go/bin/kind`), `jq` и bash ≥ 4 (скрипты `bench/sis4/` используют `mapfile`; системный `/bin/bash` на macOS — 3.2, нужен bash из Homebrew раньше в `PATH`: `brew install bash`).

```sh
make sis4-kind-up      # кластер, образы catalog-api:sis4 и catalog-tools:sis4, PostgreSQL (StatefulSet + PVC),
                       # catalog_seed 1 030 927 товаров (Job seed), catalog = копия + индексы S1 (Job migrate), deploy/k8s/ на 2 pod
make sis4-k8s-check    # rollout 2 pod и rollout restart, /livez и /readyz каждого pod, Service, перенос курсора между pod
make sis4-kind-down    # удалить ТОЛЬКО кластер catalog-sis4
```

- Пароль PostgreSQL и ключ курсоров генерируются `openssl rand` при первом `sis4-kind-up` и хранятся только в Secret `postgres` и `catalog-api` кластера: не печатаются, не попадают в аргументы процессов и в файлы репозитория (`sis4-k8s-check` проверяет результаты grep-ом по значениям Secret). Повторный `sis4-kind-up` идемпотентен: Secret не пересоздаются, seed пропускается при совпавшей контрольной сумме, pod перезапускаются только при новом образе API.
- seed, migrate и loadgen работают внутри кластера (образ `catalog-tools:sis4` из `deploy/k8s/local/tools.Dockerfile`, Job и pod `catalog-toolbox`), без port-forward к базе. `postgres:16` загружается в kind архивом одной платформы (`kind load docker-image` не справляется с мультиплатформенным образом Docker Desktop).
- Результат проверки — [bench/results/sis4/k8s/console.txt](bench/results/sis4/k8s/console.txt) и json страниц: оба pod Ready до и после `rollout restart`, `/livez` и `/readyz` = 200 (через port-forward к pod и изнутри кластера по IP pod), Service отвечает 200, страница 2 по курсору pod A одинакова на A и B, цепочка A,B,A,B,A совпадает с выдачей одного A, курсор старого pod принимается новым после restart.

## Базовый замер на одном pod (без Redis, Kafka и HPA)

`make sis4-baseline` — три повтора по методике итогового бенчмарка SIS #3: перед каждым повтором API scale 0, свежая копия `catalog` из `catalog_seed`, checksum, индексы S1, `CHECKPOINT`, рестарт pod PostgreSQL и остывание 20 с, API scale 1. Нагрузка — `cmd/loadgen` в pod внутри кластера через Service `catalog-api:8080`, фиксированный темп: 500 чтений/с + 10 записей/с, прогрев 15 с, окно 120 с (`READ_RATE`, `WRITE_RATE`, `WARMUP`, `DURATION` переопределяются, но для сравнения после Redis профиль не меняется). Во время замера сохраняются CPU и память pod API и PostgreSQL по cgroup узла kind, соединения и счётчики `pg_stat_database`. `make sis4-baseline-calibrate` — пробный прогон 30 с (в итог не входит).

Итоги, команды воспроизведения и ограничения — [bench/results/sis4/baseline/REPORT.md](bench/results/sis4/baseline/REPORT.md).

## Redis cache-aside для публичных карточек

Опциональный кэш `GET /v1/products/{id}` (и gRPC `GetProduct`) в Redis; без адреса Redis сервис работает как раньше. Код — `internal/cache` (клиент `github.com/redis/go-redis/v9`).

| Флаг `cmd/server` | Окружение | По умолчанию | Смысл |
|---|---|---|---|
| `-redis-addr` | `CATALOG_REDIS_ADDR` | пусто — кэш выключен | `host:port` Redis; пароль, если нужен, — только `CATALOG_REDIS_PASSWORD` (не печатается) |
| `-cache-ttl` | `CATALOG_CACHE_TTL` | `60s` | TTL карточки |
| `-redis-timeout` | `CATALOG_REDIS_TIMEOUT` | `50ms` | потолок одной операции (dial/read/write, ожидание пула), без повторов |
| `-redis-bypass` | `CATALOG_REDIS_BYPASS` | `1s` | после ошибки Redis столько времени читать мимо кэша |
| `-cache-stats-every` | `CATALOG_CACHE_STATS_EVERY` | `10s` | период строки `cache-stats: {...}` в stderr (и при завершении) |
| `-cache-write-invalidate` | `CATALOG_CACHE_WRITE_INVALIDATE` | `true` | после успешной записи сразу писать tombstone новой версии; `false` — инвалидирует только consumer событий Kafka |
| `-cache-fill-delay` | `CATALOG_CACHE_FILL_DELAY` | `0` | **только для проверки гонки**: пауза между чтением PostgreSQL и `SET` |

- **Чтение.** Ключ `catalog:v2:product:{id}`. Значение версионировано: `c<версия>:<json>` — карточка, `t<версия>` — tombstone (карточки версии меньше указанной устарели). Hit — ответ из Redis без PostgreSQL; tombstone или пустой ключ — miss: PostgreSQL, затем **условный** `SET` с TTL (Lua: записать, только если в ключе нет карточки или tombstone более новой версии), только если товар найден и активен. 404 (нет товара или скрыт) и ошибки PostgreSQL не кэшируются. REST отдаёт источник заголовком `X-Cache: hit | miss | bypass` (`bypass` — кэш выключен или недоступен); контракт gRPC не меняется.
- **Админское чтение** `GET /v1/admin/products/{id}` всегда идёт в PostgreSQL (primary), кэш не читает и не пишет, `X-Cache` не ставится.
- **Инвалидация.** После успешных `PATCH` и `DELETE` (скрытие) сервис пишет tombstone новой версии (Lua: только если в ключе нет версии не меньше); неуспешные (412, 404, ошибка) кэш не трогают. `POST` инвалидации не требует: новый id раньше давал только 404, а 404 не кэшируется. Ошибка Redis не делает запись неуспешной (счётчик `invalidation_errors`): надёжную инвалидацию той же версией делает consumer событий outbox → Kafka (раздел ниже). Гонка «чтение miss → запись + инвалидация → `SET` старой версии» закрыта и между pod: условный `SET` версии N не пишет поверх tombstone N+1 (`set_skipped_stale`), а `SET`, успевший раньше, заменяется tombstone.
- **Ограничение: кэш вместе с репликой PostgreSQL (`-pg-replica-dsn`).** Публичный miss читает реплику. Если она ещё не получила только что выполненные `PATCH` или `DELETE`, а `DEL` уже прошёл, в кэш попадёт старая версия, в том числе ещё не скрытая. Тогда задержка реплики в несколько миллисекунд растягивается до TTL. Сочетание кэша и реплики не проверялось: на kind-стенде реплики нет. Если оно нужно, на miss читайте карточку с primary или используйте короткий TTL.
- **Fallback.** Ошибка или таймаут Redis — ответ из PostgreSQL (запрос успешен) и bypass-окно: чтения не ходят в Redis, затем один пробный запрос; `DEL` выполняется и в окне. Отмена запроса клиентом сбоем Redis не считается. Redis не входит в `/readyz`.
- **Счётчики** (`cache-stats`): `hits`, `misses`, `tombstone_misses`, `bypass`, `errors`, `decode_errors`, `bypass_entered`, `sets`, `set_errors`, `set_skipped_stale`, `invalidations`, `invalidations_noop`, `invalidation_errors`, `hit_rate`, `pg_reads` (= misses + bypass). До SIS #4/Kafka ключи были `catalog:v1:…` без версии, счётчик назывался `set_skipped_invalidated` — так записаны результаты `bench/results/sis4/redis/`.
- **Тесты** `internal/cache/versioned_test.go` (правила условной записи, повтор и переупорядочивание инвалидаций, параллельные «pod», паритет Lua с Go на реальном Redis), `internal/service/cache_test.go`, `internal/transport/httpserver/xcache_test.go`: miss → hit без обращения к хранилищу, обновление и неуспешное обновление, скрытие (публичный 404, админский 200), админское чтение без кэша, fallback на закрытом порту и «молчащем» TCP-сервере (время ≤ таймаут + запас, bypass-окно), `X-Cache`. С реальным Redis: `docker run -d --rm -p 16379:6379 redis:7-alpine`, затем `CATALOG_TEST_REDIS_ADDR=127.0.0.1:16379 go test -count=1 ./internal/cache/ ./internal/service/`.

На kind-стенде (`deploy/k8s/local/redis.yaml`: Redis 7, без персистентности, `maxmemory 128mb allkeys-lru`; базовый `deploy/k8s/deployment.yaml` Redis не требует, кэш включается `kubectl set env deployment/catalog-api CATALOG_REDIS_ADDR=redis:6379 CATALOG_CACHE_TTL=60s`, выключается `CATALOG_REDIS_ADDR-`):

```sh
make sis4-redis-up       # пересобрать/загрузить образы API и инструментов, загрузить redis:7-alpine, применить redis.yaml
make sis4-redis-check    # miss/hit, PATCH, скрытие, fallback при Redis scale 0 → bench/results/sis4/redis/check/console.txt
make sis4-redis-uniform  # профиль базового замера с кэшем, 3 повтора → bench/results/sis4/redis/uniform/ (≈15 мин)
make sis4-redis-hot      # горячий набор HOT_IDS=1000, HOT_PERCENT=90: off,on ×3 → bench/results/sis4/redis/hot/{off,on}/ (≈30 мин)
make sis4-redis-compare  # bench/results/sis4/redis/compare.md: p50/p95/p99 get, hit rate, чтения карточек из PostgreSQL, pg_stat_database, CPU
```

Серии идут через `bench/sis4/run-baseline.sh` с `CACHE=on|off` (перед каждым повтором — свежая `catalog`, рестарт PostgreSQL и `FLUSHALL` Redis; `INFO` Redis до/после и CPU pod Redis в `cpu.csv`). loadgen считает `X-Cache` ответов get (`cache_hits`, `cache_misses`, `cache_bypass`, `cache_hit_rate` в `summary.json`/`summary.csv`); `-hot-ids N -hot-percent P -hot-seed S` — N фиксированных активных id из `[max_id/4, 3·max_id/4]`, которые не задевают записи loadgen. В конце серий Deployment возвращается к 2 репликам без Redis env. Итоги — [bench/results/sis4/redis/REPORT.md](bench/results/sis4/redis/REPORT.md).

## Kafka: outbox событий и инвалидация кэша

Изменение товара (`POST`, `PATCH`, `DELETE` — все пути записи `internal/store/postgres`) в **той же транзакции** пишет строку в `product_outbox` (`internal/store/postgres/outbox.sql`, применяет `cmd/migrate`, идемпотентно): `product_id`, `version` (новая версия товара — монотонна), `event_type` (`product.created|updated|hidden`), `payload`. Неуспешная запись (412, 404, ошибка FK) и идемпотентный повтор события не дают. Откат миграции: остановить API новой версии, затем `DROP TABLE product_outbox`.

- **Relay** (`cmd/catalog-events relay`, Deployment `outbox-relay`, `deploy/k8s/events/`): транзакция `SELECT … WHERE published_at IS NULL ORDER BY id LIMIT 200 FOR UPDATE SKIP LOCKED` → публикация в топик `catalog.product-events` (ключ — id товара, `acks=all`, не более одного запроса в полёте; идемпотентный producer выключен — с ним franz-go не отменял запрос, застрявший при отказе брокера, и relay держал транзакцию весь отказ) → `published_at = now()` → `COMMIT`. Ошибка Kafka — `ROLLBACK` (строки остаются, `attempts`/`last_error` отмечаются), пауза 200 мс … 5 с с джиттером. At-least-once: сбой между публикацией и `COMMIT` даёт дубликат. Опубликованные строки старше `-retention` (24 ч) удаляются пачками.
- **Consumer** (`cmd/catalog-events consume`, Deployment `cache-invalidator`, группа `catalog-cache-invalidator`): порция записей сводится к максимальной версии по товару, для каждого — tombstone этой версии в Redis (см. выше; `product.created` не инвалидирует). Offset коммитится **только после** успешной обработки порции; при недоступном Redis порция повторяется до успеха (lag растёт). Дубликаты и переупорядочивание безопасны: инвалидация монотонна по версии. TTL tombstone = TTL карточки у API.
- **Стенд:** `deploy/k8s/local/kafka.yaml` — Apache Kafka 4.3.1, KRaft, один узел (broker+controller), RF 1, heap 512 МБ, PVC 2 ГБ (данные и offset группы переживают scale 0 → 1), автосоздание топиков выключено.

```sh
make sis4-kafka-up         # образы (+ /catalog-events), migrate, Redis, Kafka, топик (3 партиции), relay и consumer — идемпотентно
make sis4-kafka-race       # гонка GET/инвалидация на 2 pod → bench/results/sis4/kafka/race/ (FILL_DELAY=0s и 200ms)
make sis4-kafka-faults     # отказ Kafka и Redis под нагрузкой → bench/results/sis4/kafka/faults/{kafka,redis}/ (≈16 мин; по отдельности sis4-kafka-fault-kafka / -redis)
```

Тесты: `internal/events` (свёртка батча, повтор/переупорядочивание, коммит только после обработки, отмена без коммита; с `CATALOG_TEST_PG_DSN` — запись outbox в транзакции изменения, relay при недоступной Kafka, два relay без дублей, очистка). Итоги — [bench/results/sis4/kafka/REPORT.md](bench/results/sis4/kafka/REPORT.md). HPA и ступенчатый тест 1 pod / 5 pod / HPA — [bench/results/sis4/hpa/REPORT.md](bench/results/sis4/hpa/REPORT.md) (`make sis4-hpa-up`, `make sis4-hpa`); итог SIS #4 — [bench/results/sis4/REPORT.md](bench/results/sis4/REPORT.md).

---

## Границы работы

Это учебный локальный стенд **без авторизации и TLS**. Административные маршруты не защищены, поэтому сервис нельзя публиковать как рабочий каталог.

- **Данные.** В режиме `memory` они не переживают перезапуск. В режиме `postgres` они хранятся в базе, а ключи идемпотентности — вместе с ней.
- **Поиск.** Линейный, с сортировкой в памяти или средствами SQL. Нет Elasticsearch, фасетов и загрузки изображений.
- **Реплика.** Репликация асинхронная. Публичные чтения с реплики могут отставать от primary.
- **Результаты замеров** относятся к конкретному локальному стенду и не доказывают production capacity.

## Структура проекта

| Путь | Назначение |
|---|---|
| `proto/`, `gen/` | контракт и сгенерированный код (`make proto` требует protoc, protoc-gen-go, protoc-gen-go-grpc) |
| `internal/domain`, `service`, `idempotency`, `cursor` | доменная логика |
| `internal/store/memory`, `internal/store/postgres` | хранилища |
| `internal/transport`, `internal/client` | REST/gRPC и обёртка повторов |
| `internal/app`, `internal/seedgen`, `internal/e2e` | сборка приложения, генерация данных, сквозные тесты |
| `cmd/server` | сервер |
| `cmd/bench` | сравнение REST и gRPC (SIS #2) |
| `cmd/migrate`, `cmd/seed`, `cmd/loadgen`, `cmd/outboxbench` | миграции, наполнение, нагрузка и замер outbox (SIS #3) |
| `compose*.yaml`, `bench/sis3/` | стенды и скрипты замеров |
| `internal/cache` | опциональный Redis cache-aside публичных карточек, версионированные значения и tombstone (SIS #4) |
| `internal/events`, `cmd/catalog-events` | outbox → Kafka (relay), consumer инвалидации кэша, lag, проверка гонки (SIS #4) |
| `deploy/k8s/`, `Dockerfile`, `bench/sis4/` | манифесты Kubernetes, образ, проверка двух экземпляров, kind-стенд (`deploy/k8s/local/`), базовый замер и замеры с Redis (SIS #4) |
| `bench/results/` | отчёты и сырые результаты |
