# Product Catalog — SIS #2 и SIS #3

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

Содержание: [Запуск](#запуск) · [Контракт](#контракт) · [Идемпотентность и версии](#идемпотентность-и-версии) · [Таймауты и повторы](#таймауты-и-повторы) · [Проверки](#проверки) · [Измерения SIS #2](#измерения-sis-2) · [SIS #3](#sis-3-postgresql) · [Границы работы](#границы-работы) · [Структура](#структура-проекта)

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
| `bench/results/` | отчёты и сырые результаты |
