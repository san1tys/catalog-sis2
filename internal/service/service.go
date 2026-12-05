// Package service содержит общую для REST и gRPC логику каталога.
package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/adilbek/catalog-sis2/internal/cache"
	"github.com/adilbek/catalog-sis2/internal/cursor"
	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/idempotency"
)

type Store interface {
	GetProduct(context.Context, int64, bool) (*domain.Product, error)
	ListCategories(context.Context) ([]domain.Category, error)
	Search(context.Context, domain.SearchQuery, *domain.Position) ([]domain.ProductSummary, bool, error)
	CreateIdempotent(context.Context, domain.IdemKey, domain.ProductInput) (*domain.Product, bool, error)
	UpdateProduct(context.Context, int64, int64, domain.ProductPatch) (*domain.Product, error)
	HideProduct(context.Context, int64, int64) (int64, error)
}

type Service struct {
	store  Store
	secret []byte       // подписывает новые курсоры
	verify [][]byte     // принимаются при проверке: secret и предыдущие ключи (ротация)
	cache  *cache.Cache // nil — кэш выключен: все чтения из хранилища, как раньше
	// noWriteInvalidate — не инвалидировать кэш после успешной записи (только consumer событий outbox → Kafka).
	noWriteInvalidate bool
}

// SetCache включает cache-aside для публичных карточек (nil — выключить). Вызывать до старта транспортов.
// После успешных Update/Hide сервис сразу пишет в Redis tombstone новой версии (быстрый путь); надёжная
// инвалидация — consumer событий outbox, она идемпотентна и не конфликтует с быстрым путём.
func (s *Service) SetCache(c *cache.Cache) { s.cache = c }

// SetWriteInvalidation включает (по умолчанию) или выключает инвалидацию кэша в запросе записи.
// Выключенная оставляет только инвалидацию consumer событий (так проверяется путь через Kafka).
func (s *Service) SetWriteInvalidation(on bool) { s.noWriteInvalidate = !on }

// New создаёт сервис со случайным ключом подписи курсоров. Курсоры такого
// сервиса не принимаются другими экземплярами: режим одного процесса.
func New(store Store) *Service {
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		panic(err)
	}
	return &Service{store: store, secret: secret, verify: [][]byte{secret}}
}

// NewWithCursorKeys создаёт сервис с общим ключом подписи курсоров, чтобы
// курсор одного экземпляра API продолжал выдачу на другом. keys[0] подписывает
// новые курсоры; keys[1:] (предыдущие ключи) только проверяются.
func NewWithCursorKeys(store Store, keys ...[]byte) (*Service, error) {
	if len(keys) == 0 {
		return nil, errors.New("service: нужен хотя бы один ключ подписи курсоров")
	}
	verify := make([][]byte, len(keys))
	for i, k := range keys {
		if len(k) < cursor.MinKeyLen {
			return nil, fmt.Errorf("service: ключ курсоров #%d короче %d байт", i+1, cursor.MinKeyLen)
		}
		verify[i] = append([]byte(nil), k...)
	}
	return &Service{store: store, secret: verify[0], verify: verify}, nil
}

// decodeCursor проверяет курсор текущим и предыдущими ключами.
func (s *Service) decodeCursor(c string, now time.Time) (cursor.Payload, error) {
	var err error
	for _, k := range s.verify {
		var p cursor.Payload
		if p, err = cursor.Decode(k, c, now); !errors.Is(err, cursor.ErrSignature) {
			return p, err
		}
	}
	return cursor.Payload{}, err
}

// GetProduct — публичная карточка: cache-aside, если кэш включён. Источник ответа
// (hit/miss/bypass) записывается в cache.Trace контекста (REST отдаёт его заголовком X-Cache).
func (s *Service) GetProduct(ctx context.Context, id int64) (*domain.Product, error) {
	if id <= 0 {
		return nil, domain.Errorf(domain.CodeInvalid, "id must be positive")
	}
	if s.cache == nil {
		cache.Mark(ctx, cache.SourceBypass)
		return s.store.GetProduct(ctx, id, false)
	}
	p, src := s.cache.Lookup(ctx, id)
	cache.Mark(ctx, src)
	if src == cache.SourceHit {
		return p, nil
	}
	p, err := s.store.GetProduct(ctx, id, false)
	if err == nil && src == cache.SourceMiss {
		// NotFound (нет товара или скрыт) и ошибки хранилища не кэшируются. SET условный по версии.
		s.cache.Fill(ctx, id, p)
	}
	return p, err
}

// GetProductAdmin всегда читает хранилище (primary): кэш не читается и не заполняется.
func (s *Service) GetProductAdmin(ctx context.Context, id int64) (*domain.Product, error) {
	if id <= 0 {
		return nil, domain.Errorf(domain.CodeInvalid, "id must be positive")
	}
	return s.store.GetProduct(ctx, id, true)
}
func (s *Service) ListCategories(ctx context.Context) (*domain.CategoryList, error) {
	cats, err := s.store.ListCategories(ctx)
	if err != nil {
		return nil, err
	}
	b, _ := json.Marshal(cats)
	h := sha256.Sum256(b)
	return &domain.CategoryList{Categories: cats, ETag: `"` + hex.EncodeToString(h[:8]) + `"`}, nil
}
func (s *Service) Search(ctx context.Context, q domain.SearchQuery) (*domain.SearchResult, error) {
	if err := q.Normalize(); err != nil {
		return nil, err
	}
	normalized := q
	normalized.Cursor = ""
	normalized.Limit = 0
	b, _ := json.Marshal(normalized)
	hash := sha256.Sum256(b)
	filters := hex.EncodeToString(hash[:])
	var after *domain.Position
	if q.Cursor != "" {
		p, err := s.decodeCursor(q.Cursor, time.Now())
		if err != nil || p.Sort != q.Sort || p.Filters != filters {
			return nil, domain.Errorf(domain.CodeInvalid, "invalid, expired or mismatched cursor")
		}
		after = &domain.Position{Key: p.Key, ID: p.ID}
	}
	items, more, err := s.store.Search(ctx, q, after)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []domain.ProductSummary{}
	}
	result := &domain.SearchResult{Items: items}
	if more && len(items) > 0 {
		last := items[len(items)-1]
		key := last.ID
		if q.Sort == domain.SortPriceAsc || q.Sort == domain.SortPriceDesc {
			key = last.PriceMinor
		}
		result.NextCursor = cursor.Encode(s.secret, cursor.Payload{Sort: q.Sort, Key: key, ID: last.ID, Filters: filters, Exp: time.Now().Add(time.Minute).Unix()})
	}
	return result, nil
}

// CreateProduct не трогает кэш: до создания id мог дать только NotFound, а NotFound не кэшируется,
// поэтому карточки нового товара в Redis нет. Событие product.created пишет хранилище (outbox).
func (s *Service) CreateProduct(ctx context.Context, actor, key string, in domain.ProductInput) (*domain.Product, bool, error) {
	if err := idempotency.ValidateKey(key); err != nil {
		return nil, false, err
	}
	if actor == "" {
		actor = idempotency.AnonymousActor
	}
	if err := in.Normalize(); err != nil {
		return nil, false, err
	}
	return s.store.CreateIdempotent(ctx, domain.IdemKey{Actor: actor, Key: key, Hash: idempotency.HashInput(in), TTL: idempotency.DefaultTTL}, in)
}
func (s *Service) UpdateProduct(ctx context.Context, id, version int64, patch domain.ProductPatch) (*domain.Product, error) {
	if id <= 0 || version <= 0 {
		return nil, domain.Errorf(domain.CodeInvalid, "id and expected version must be positive")
	}
	if err := patch.Normalize(); err != nil {
		return nil, err
	}
	p, err := s.store.UpdateProduct(ctx, id, version, patch)
	if err == nil && s.cache != nil && !s.noWriteInvalidate {
		// Только после успешной записи; ошибка Redis запрос не портит (её исправит consumer событий).
		_ = s.cache.Invalidate(ctx, id, p.Version)
	}
	return p, err
}
func (s *Service) HideProduct(ctx context.Context, id, version int64) (int64, error) {
	if id <= 0 || version <= 0 {
		return 0, domain.Errorf(domain.CodeInvalid, "id and expected version must be positive")
	}
	v, err := s.store.HideProduct(ctx, id, version)
	if err == nil && s.cache != nil && !s.noWriteInvalidate {
		_ = s.cache.Invalidate(ctx, id, v) // скрытый товар не должен отдаваться публично из кэша
	}
	return v, err
}
