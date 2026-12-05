-- SIS #4: transactional outbox событий товара. Строка пишется в ТОЙ ЖЕ транзакции, что и изменение products
-- (Create/Update/Hide), публикует её в Kafka отдельный процесс (cmd/catalog-events relay).
-- Идемпотентно (IF NOT EXISTS): применяется cmd/migrate и на чистой, и на уже существующей базе.
-- Откат: DROP TABLE IF EXISTS product_outbox; — но только после остановки API новой версии (иначе записи упадут).
CREATE TABLE IF NOT EXISTS product_outbox (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id   bigint      NOT NULL,
    version      bigint      NOT NULL CHECK (version >= 1),
    event_type   text        NOT NULL CHECK (event_type IN ('product.created', 'product.updated', 'product.hidden')),
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz NULL,      -- NULL — ещё не опубликовано в Kafka
    attempts     int         NOT NULL DEFAULT 0,
    last_error   text        NULL
);
-- Очередь публикации: только неопубликованные строки, в порядке id (claim ... ORDER BY id FOR UPDATE SKIP LOCKED).
CREATE INDEX IF NOT EXISTS product_outbox_pending_idx ON product_outbox (id) WHERE published_at IS NULL;
-- Очистка опубликованных по возрасту.
CREATE INDEX IF NOT EXISTS product_outbox_published_idx ON product_outbox (published_at) WHERE published_at IS NOT NULL;
