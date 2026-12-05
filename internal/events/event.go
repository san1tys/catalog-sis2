// Package events — события изменения товара: transactional outbox в PostgreSQL → Kafka → инвалидация кэша.
//
//   - хранилище (internal/store/postgres) пишет строку product_outbox в той же транзакции, что и изменение
//     товара (Create/Update/Hide): событие не теряется и не появляется без изменения;
//   - Relay (cmd/catalog-events relay) забирает неопубликованные строки батчами (FOR UPDATE SKIP LOCKED),
//     публикует в Kafka (ключ — id товара: события одного товара в одной партиции) и помечает published_at
//     в той же транзакции. Ошибка Kafka — откат, повтор с экспоненциальной паузой; at-least-once;
//   - Consumer (cmd/catalog-events consume) читает топик в consumer group, инвалидирует карточку в Redis
//     версией события (tombstone, см. internal/cache) и коммитит offset только после успешной обработки.
//     Повтор и переупорядочивание безопасны: инвалидация монотонна по версии.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Типы событий (совпадают с CHECK в outbox.sql).
const (
	TypeCreated = "product.created"
	TypeUpdated = "product.updated"
	TypeHidden  = "product.hidden"
)

// Значения по умолчанию для стенда.
const (
	DefaultTopic = "catalog.product-events"
	DefaultGroup = "catalog-cache-invalidator"
)

// Message — значение записи Kafka (JSON). Ключ записи — product_id десятичной строкой.
type Message struct {
	EventID    int64           `json:"event_id"` // id строки product_outbox: уникален, растёт с каждой записью
	Type       string          `json:"type"`
	ProductID  int64           `json:"product_id"`
	Version    int64           `json:"version"` // версия товара после изменения (монотонна для товара)
	OccurredAt time.Time       `json:"occurred_at"`
	Data       json.RawMessage `json:"data,omitempty"`
}

// Payload — поле payload строки outbox (и data сообщения): минимум, нужный потребителям.
type Payload struct {
	Status    string    `json:"status"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Decode разбирает и проверяет сообщение.
func Decode(b []byte) (Message, error) {
	var m Message
	if err := json.Unmarshal(b, &m); err != nil {
		return Message{}, fmt.Errorf("events: %w", err)
	}
	switch {
	case m.ProductID <= 0 || m.Version <= 0 || m.EventID <= 0:
		return Message{}, errors.New("events: product_id, version и event_id должны быть положительны")
	case m.Type != TypeCreated && m.Type != TypeUpdated && m.Type != TypeHidden:
		return Message{}, fmt.Errorf("events: неизвестный тип %q", m.Type)
	}
	return m, nil
}
