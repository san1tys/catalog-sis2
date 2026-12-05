// Package postgres — реализация service.Store на PostgreSQL.
//
// S0/S1 (по умолчанию): одна новая сессия PostgreSQL на каждую операцию Store, без пула.
// S2 (Config.Pool): сессия берётся из pgxpool на время операции.
// В обоих режимах вся транзакция операции выполняется внутри одной сессии.
// Семантика повторяет эталон internal/store/memory.
package postgres

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/adilbek/catalog-sis2/internal/domain"
	"github.com/adilbek/catalog-sis2/internal/events"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

//go:embed indexes.sql
var indexesSQL string

//go:embed outbox.sql
var outboxSQL string

// node — целевой узел PostgreSQL (primary или replica) со своей конфигурацией и пулом.
type node struct {
	cfg  *pgx.ConnConfig
	pool *pgxpool.Pool // nil = режим без пула
}

type Store struct {
	cfg     *pgx.ConnConfig // конфигурация primary (для Conn и диагностики)
	pool    *pgxpool.Pool   // пул primary; nil = режим без пула
	primary *node
	replica *node // nil = реплики нет, всё идёт на primary
	diag    *Diag // nil = диагностика выключена
	stats   routeCounters
}

// New проверяет конфигурацию; соединение не открывается (см. Ping).
func New(c Config) (*Store, error) {
	c = c.FromEnv()
	cfg, err := c.parse()
	if err != nil {
		return nil, err
	}
	pn, err := newNode(c, c.DSN, cfg)
	if err != nil {
		return nil, err
	}
	st := &Store{cfg: cfg, pool: pn.pool, primary: pn}
	if c.ReplicaDSN != "" {
		rcfg, err := c.parseReplica()
		if err != nil {
			st.Close()
			return nil, err
		}
		if st.replica, err = newNode(c, c.ReplicaDSN, rcfg); err != nil {
			st.Close()
			return nil, err
		}
	}
	return st, nil
}

// newNode создаёт узел; при c.Pool поднимает pgxpool с общими параметрами пула.
func newNode(c Config, dsn string, cfg *pgx.ConnConfig) (*node, error) {
	n := &node{cfg: cfg}
	if !c.Pool {
		return n, nil
	}
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: bad DSN: %s", redactErr(err))
	}
	pc.ConnConfig = cfg
	pc.MaxConns = c.maxConns()
	pc.MinConns = c.MinConns
	pc.MaxConnLifetime = c.maxLifetime()
	pc.MaxConnIdleTime = c.maxIdle()
	n.pool, err = pgxpool.NewWithConfig(context.Background(), pc)
	if err != nil {
		return nil, fmt.Errorf("postgres: pool: %s", redactErr(err))
	}
	return n, nil
}

// Close закрывает пулы (в режиме без пула ничего не делает).
func (s *Store) Close() {
	if s.primary != nil && s.primary.pool != nil {
		s.primary.pool.Close()
	}
	if s.replica != nil && s.replica.pool != nil {
		s.replica.pool.Close()
	}
}

// routeCounters — атомарные счётчики операций по узлам.
type routeCounters struct {
	primaryWrites, primaryAdminGet               atomic.Int64
	primaryGet, primarySearch, primaryCategories atomic.Int64 // публичные чтения без реплики
	replicaGet, replicaSearch, replicaCategories atomic.Int64
}

// RouteStats возвращает счётчики маршрутизации (попытки операций, включая завершившиеся ошибкой).
func (s *Store) RouteStats() map[string]int64 {
	c := &s.stats
	pr := c.primaryAdminGet.Load() + c.primaryGet.Load() + c.primarySearch.Load() + c.primaryCategories.Load()
	rr := c.replicaGet.Load() + c.replicaSearch.Load() + c.replicaCategories.Load()
	return map[string]int64{
		"primary_reads":      pr,
		"primary_writes":     c.primaryWrites.Load(),
		"replica_reads":      rr,
		"primary_admin_get":  c.primaryAdminGet.Load(),
		"primary_get":        c.primaryGet.Load(),
		"primary_search":     c.primarySearch.Load(),
		"primary_categories": c.primaryCategories.Load(),
		"replica_get":        c.replicaGet.Load(),
		"replica_search":     c.replicaSearch.Load(),
		"replica_categories": c.replicaCategories.Load(),
	}
}

// publicRead выбирает узел для публичного чтения и увеличивает нужный счётчик.
// Без реплики это primary. Fallback на primary при ошибке реплики НЕТ намеренно:
// ошибка реплики должна быть видна клиенту (503 через mapErrSite), иначе недоступность
// или отставание реплики маскируется нагрузкой на primary.
func (s *Store) publicRead(onReplica, onPrimary *atomic.Int64) *node {
	if s.replica != nil {
		onReplica.Add(1)
		return s.replica
	}
	onPrimary.Add(1)
	return s.primary
}

// PingReplica выполняет SELECT pg_is_in_recovery() на реплике (защита от DSN, указывающего на primary).
func (s *Store) PingReplica(ctx context.Context) (bool, error) {
	if s.replica == nil {
		return false, errors.New("postgres: replica is not configured")
	}
	c, release, err := s.sessionOn(ctx, s.replica)
	if err != nil {
		return false, err
	}
	defer release()
	var in bool
	if err := c.QueryRow(ctx, `SELECT pg_is_in_recovery()`).Scan(&in); err != nil {
		return false, mapErr(err)
	}
	return in, nil
}

func (s *Store) connect(ctx context.Context) (*pgx.Conn, error) { return s.connectOn(ctx, s.primary) }

func (s *Store) connectOn(ctx context.Context, n *node) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, n.cfg.Copy())
	if err != nil {
		return nil, mapErrSite(err, "connect")
	}
	return conn, nil
}

// session выдаёт сессию на время операции: новое соединение (без пула) или соединение из пула.
// Вызывающий обязан вызвать release (в пуле — вернуть соединение, без пула — закрыть).
func (s *Store) session(ctx context.Context) (*pgx.Conn, func(), error) {
	return s.sessionOn(ctx, s.primary)
}

func (s *Store) sessionOn(ctx context.Context, n *node) (*pgx.Conn, func(), error) {
	if n.pool == nil {
		c, err := s.connectOn(ctx, n)
		if err != nil {
			return nil, nil, err
		}
		return c, func() { closeConn(c) }, nil
	}
	pc, err := n.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, mapErrSite(err, "acquire")
	}
	return pc.Conn(), pc.Release, nil
}

// Conn открывает отдельную сессию с теми же настройками (для тестов и диагностики).
func (s *Store) Conn(ctx context.Context) (*pgx.Conn, error) { return s.connect(ctx) }

func closeConn(c *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = c.Close(ctx)
}

// Ping проверяет доступность базы (используется при старте сервера).
func (s *Store) Ping(ctx context.Context) error {
	c, release, err := s.session(ctx)
	if err != nil {
		return err
	}
	defer release()
	return mapErr(c.Ping(ctx))
}

// Len — число товаров (для тестов и диагностики); -1 при ошибке.
func (s *Store) Len() int {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, release, err := s.session(ctx)
	if err != nil {
		return -1
	}
	defer release()
	var n int
	if c.QueryRow(ctx, `SELECT count(*) FROM products`).Scan(&n) != nil {
		return -1
	}
	return n
}

// mapErr переводит ошибки PostgreSQL в доменные коды.
func mapErr(err error) error { return mapErrSite(err, "query") }

// mapErrSite — mapErr с меткой места (connect/acquire/query) для диагностики.
func mapErrSite(err error, site string) error {
	if err == nil {
		return nil
	}
	var de *domain.Error
	if errors.As(err, &de) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		diagRecord(err, site, 504)
		return err
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch pe.Code {
		case "23503": // foreign_key_violation
			return domain.Errorf(domain.CodeInvalid, "category or brand does not exist")
		case "23514", "22003": // check_violation, numeric_value_out_of_range
			return domain.Errorf(domain.CodeInvalid, "value violates a database constraint (%s)", pe.ConstraintName)
		case "22021", "22P05", "22P02", "22P04": // NUL и прочие недопустимые символы в тексте/jsonb
			return domain.Errorf(domain.CodeInvalid, "text contains characters that cannot be stored")
		case "40001", "40P01", "53300", "57P01", "57P03":
			diagRecord(err, site, 503)
			return domain.Errorf(domain.CodeUnavailable, "database temporarily unavailable (%s)", pe.Code)
		}
		return fmt.Errorf("postgres: %s (%s)", pe.Message, pe.Code)
	}
	var ce *pgconn.ConnectError
	var ne net.Error
	if errors.As(err, &ce) || errors.As(err, &ne) {
		diagRecord(err, site, 503)
		return domain.Errorf(domain.CodeUnavailable, "database connection failed")
	}
	return fmt.Errorf("postgres: %w", err)
}

const productCols = `id, category_id, brand_id, title, description, price_minor, currency, in_stock, attributes, image_keys, status, version, updated_at`

func scanProduct(row pgx.Row) (*domain.Product, error) {
	var p domain.Product
	var attrs []byte
	var status string
	if err := row.Scan(&p.ID, &p.CategoryID, &p.BrandID, &p.Title, &p.Description, &p.PriceMinor, &p.Currency, &p.InStock, &attrs, &p.ImageKeys, &status, &p.Version, &p.UpdatedAt); err != nil {
		return nil, err
	}
	p.Status = domain.Status(status)
	p.UpdatedAt = p.UpdatedAt.UTC()
	if len(attrs) > 0 {
		var m map[string]string
		if err := json.Unmarshal(attrs, &m); err != nil {
			return nil, err
		}
		if len(m) > 0 {
			p.Attributes = m
		}
	}
	if len(p.ImageKeys) == 0 {
		p.ImageKeys = nil
	}
	return &p, nil
}

// GetProduct: публичное чтение (hidden=false) идёт на replica, админское (hidden=true) — на primary.
func (s *Store) GetProduct(ctx context.Context, id int64, hidden bool) (*domain.Product, error) {
	n := s.primary
	if hidden {
		s.stats.primaryAdminGet.Add(1)
	} else {
		n = s.publicRead(&s.stats.replicaGet, &s.stats.primaryGet)
	}
	c, release, err := s.sessionOn(ctx, n)
	if err != nil {
		return nil, err
	}
	defer release()
	p, err := scanProduct(c.QueryRow(ctx, `SELECT `+productCols+` FROM products WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, mapErr(err)
	}
	if p.Status == domain.StatusHidden && !hidden {
		return nil, domain.ErrNotFound
	}
	return p, nil
}

func (s *Store) ListCategories(ctx context.Context) ([]domain.Category, error) {
	c, release, err := s.sessionOn(ctx, s.publicRead(&s.stats.replicaCategories, &s.stats.primaryCategories))
	if err != nil {
		return nil, err
	}
	defer release()
	rows, err := c.Query(ctx, `SELECT id, COALESCE(parent_id, 0), slug, name FROM categories ORDER BY id`)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	out := []domain.Category{}
	for rows.Next() {
		var x domain.Category
		if err := rows.Scan(&x.ID, &x.ParentID, &x.Slug, &x.Name); err != nil {
			return nil, mapErr(err)
		}
		out = append(out, x)
	}
	return out, mapErr(rows.Err())
}

// EscapeLike экранирует \ % _ для ILIKE ... ESCAPE '\'.
func EscapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

func (s *Store) Search(ctx context.Context, q domain.SearchQuery, after *domain.Position) ([]domain.ProductSummary, bool, error) {
	var where []string
	var args []any
	arg := func(v any) string { args = append(args, v); return fmt.Sprintf("$%d", len(args)) }
	where = append(where, "status = 'active'")
	if q.CategoryID != 0 {
		where = append(where, "category_id = "+arg(q.CategoryID))
	}
	if q.BrandID != 0 {
		where = append(where, "brand_id = "+arg(q.BrandID))
	}
	if q.PriceMin != nil {
		where = append(where, "price_minor >= "+arg(*q.PriceMin))
	}
	if q.PriceMax != nil {
		where = append(where, "price_minor <= "+arg(*q.PriceMax))
	}
	if q.Q != "" {
		where = append(where, `title ILIKE `+arg("%"+EscapeLike(q.Q)+"%")+` ESCAPE '\'`)
	}
	var order string
	switch q.Sort {
	case domain.SortPriceAsc:
		order = "price_minor ASC, id ASC"
		if after != nil {
			where = append(where, "(price_minor, id) > ("+arg(after.Key)+", "+arg(after.ID)+")")
		}
	case domain.SortPriceDesc:
		order = "price_minor DESC, id DESC"
		if after != nil {
			where = append(where, "(price_minor, id) < ("+arg(after.Key)+", "+arg(after.ID)+")")
		}
	case domain.SortNewest: // как в эталоне: убывание ID
		order = "id DESC"
		if after != nil {
			where = append(where, "id < "+arg(after.ID))
		}
	default: // relevance: как в эталоне, возрастание ID
		order = "id ASC"
		if after != nil {
			where = append(where, "id > "+arg(after.ID))
		}
	}
	sql := `SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '')
FROM products WHERE ` + strings.Join(where, " AND ") + ` ORDER BY ` + order + ` LIMIT ` + arg(q.Limit+1)

	c, release, err := s.sessionOn(ctx, s.publicRead(&s.stats.replicaSearch, &s.stats.primarySearch))
	if err != nil {
		return nil, false, err
	}
	defer release()
	rows, err := c.Query(ctx, sql, args...)
	if err != nil {
		return nil, false, mapErr(err)
	}
	defer rows.Close()
	out := make([]domain.ProductSummary, 0, q.Limit+1)
	for rows.Next() {
		var x domain.ProductSummary
		if err := rows.Scan(&x.ID, &x.CategoryID, &x.BrandID, &x.Title, &x.PriceMinor, &x.Currency, &x.InStock, &x.Version, &x.ThumbKey); err != nil {
			return nil, false, mapErr(err)
		}
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		return nil, false, mapErr(err)
	}
	more := len(out) > q.Limit
	if more {
		out = out[:q.Limit]
	}
	return out, more, nil
}

func now() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }

func attrsJSON(m map[string]string) string {
	if len(m) == 0 {
		return "{}"
	}
	b, _ := json.Marshal(m)
	return string(b)
}

func keysOrEmpty(k []string) []string {
	if k == nil {
		return []string{}
	}
	return k
}

func (s *Store) CreateIdempotent(ctx context.Context, k domain.IdemKey, in domain.ProductInput) (*domain.Product, bool, error) {
	s.stats.primaryWrites.Add(1)
	c, release, err := s.session(ctx)
	if err != nil {
		return nil, false, err
	}
	defer release()
	tx, err := c.Begin(ctx)
	if err != nil {
		return nil, false, mapErr(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	// Сериализуем конкурентные запросы с одним (actor, key): второй увидит результат первого.
	lock := fmt.Sprintf("%d:%s:%s", len(k.Actor), k.Actor, k.Key)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lock); err != nil {
		return nil, false, mapErr(err)
	}
	t := time.Now()
	var hash string
	var snap []byte
	err = tx.QueryRow(ctx, `SELECT request_hash, response FROM idempotency_keys WHERE actor = $1 AND key = $2 AND expires_at > $3`, k.Actor, k.Key, t).Scan(&hash, &snap)
	switch {
	case err == nil:
		if hash != k.Hash {
			return nil, false, domain.ErrKeyReuse
		}
		var p domain.Product
		if err := json.Unmarshal(snap, &p); err != nil {
			return nil, false, mapErr(err)
		}
		return &p, true, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return nil, false, mapErr(err)
	}

	p := domain.Product{CategoryID: in.CategoryID, BrandID: in.BrandID, Title: in.Title, Description: in.Description, PriceMinor: in.PriceMinor, Currency: in.Currency, InStock: in.InStock, Attributes: in.Attributes, ImageKeys: in.ImageKeys, Status: domain.StatusActive, Version: 1, UpdatedAt: now()}
	err = tx.QueryRow(ctx, `INSERT INTO products (category_id, brand_id, title, description, price_minor, currency, in_stock, attributes, image_keys, status, version, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,'active',1,$10) RETURNING id`,
		p.CategoryID, p.BrandID, p.Title, p.Description, p.PriceMinor, p.Currency, p.InStock, attrsJSON(p.Attributes), keysOrEmpty(p.ImageKeys), p.UpdatedAt).Scan(&p.ID)
	if err != nil {
		return nil, false, mapErr(err)
	}
	if err := insertOutbox(ctx, tx, events.TypeCreated, p.ID, p.Version, p.Status, p.UpdatedAt); err != nil {
		return nil, false, err
	}
	snap, _ = json.Marshal(p)
	_, err = tx.Exec(ctx, `INSERT INTO idempotency_keys (actor, key, request_hash, product_id, response, created_at, expires_at)
VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7)
ON CONFLICT (actor, key) DO UPDATE SET request_hash = EXCLUDED.request_hash, product_id = EXCLUDED.product_id,
  response = EXCLUDED.response, created_at = EXCLUDED.created_at, expires_at = EXCLUDED.expires_at`,
		k.Actor, k.Key, k.Hash, p.ID, string(snap), t, t.Add(k.TTL))
	if err != nil {
		return nil, false, mapErr(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, mapErr(err)
	}
	return &p, false, nil
}

func (s *Store) UpdateProduct(ctx context.Context, id, version int64, patch domain.ProductPatch) (*domain.Product, error) {
	s.stats.primaryWrites.Add(1)
	c, release, err := s.session(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	tx, err := c.Begin(ctx)
	if err != nil {
		return nil, mapErr(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	cur, err := scanProduct(tx.QueryRow(ctx, `SELECT `+productCols+` FROM products WHERE id = $1 FOR UPDATE`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, mapErr(err)
	}
	if cur.Status != domain.StatusActive {
		return nil, domain.ErrNotFound
	}
	if cur.Version != version {
		return nil, domain.ErrVersionConflict
	}
	if patch.CategoryID != nil {
		cur.CategoryID = *patch.CategoryID
	}
	if patch.BrandID != nil {
		cur.BrandID = *patch.BrandID
	}
	if patch.Title != nil {
		cur.Title = *patch.Title
	}
	if patch.Description != nil {
		cur.Description = *patch.Description
	}
	if patch.PriceMinor != nil {
		cur.PriceMinor = *patch.PriceMinor
	}
	if patch.Currency != nil {
		cur.Currency = *patch.Currency
	}
	if patch.InStock != nil {
		cur.InStock = *patch.InStock
	}
	if patch.Attributes != nil {
		cur.Attributes = patch.Attributes
		if len(cur.Attributes) == 0 {
			cur.Attributes = nil
		}
	}
	cur.Version++
	cur.UpdatedAt = now()
	_, err = tx.Exec(ctx, `UPDATE products SET category_id=$2, brand_id=$3, title=$4, description=$5, price_minor=$6, currency=$7, in_stock=$8, attributes=$9::jsonb, version=$10, updated_at=$11 WHERE id=$1`,
		id, cur.CategoryID, cur.BrandID, cur.Title, cur.Description, cur.PriceMinor, cur.Currency, cur.InStock, attrsJSON(cur.Attributes), cur.Version, cur.UpdatedAt)
	if err != nil {
		return nil, mapErr(err)
	}
	if err := insertOutbox(ctx, tx, events.TypeUpdated, id, cur.Version, cur.Status, cur.UpdatedAt); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, mapErr(err)
	}
	return cur, nil
}

func (s *Store) HideProduct(ctx context.Context, id, version int64) (int64, error) {
	s.stats.primaryWrites.Add(1)
	c, release, err := s.session(ctx)
	if err != nil {
		return 0, err
	}
	defer release()
	tx, err := c.Begin(ctx)
	if err != nil {
		return 0, mapErr(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	var status string
	var cur int64
	err = tx.QueryRow(ctx, `SELECT status, version FROM products WHERE id = $1 FOR UPDATE`, id).Scan(&status, &cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, domain.ErrNotFound
	}
	if err != nil {
		return 0, mapErr(err)
	}
	if status == string(domain.StatusHidden) {
		return cur, nil // повторное скрытие идемпотентно, как в эталоне
	}
	if cur != version {
		return 0, domain.ErrVersionConflict
	}
	t := now()
	if _, err := tx.Exec(ctx, `UPDATE products SET status='hidden', version=version+1, updated_at=$2 WHERE id=$1`, id, t); err != nil {
		return 0, mapErr(err)
	}
	if err := insertOutbox(ctx, tx, events.TypeHidden, id, cur+1, domain.StatusHidden, t); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, mapErr(err)
	}
	return cur + 1, nil
}

// insertOutbox пишет событие изменения товара в product_outbox в транзакции изменения: событие появляется
// тогда и только тогда, когда коммитится изменение. Публикует его в Kafka отдельный процесс (events.Relay).
func insertOutbox(ctx context.Context, tx pgx.Tx, typ string, id, version int64, status domain.Status, at time.Time) error {
	payload, _ := json.Marshal(events.Payload{Status: string(status), UpdatedAt: at})
	_, err := tx.Exec(ctx, `INSERT INTO product_outbox (product_id, version, event_type, payload, created_at) VALUES ($1, $2, $3, $4::jsonb, $5)`,
		id, version, typ, string(payload), at)
	return mapErr(err)
}

// Migrate создаёт таблицы (в текущем search_path), включая product_outbox. Таблицы каталога не должны существовать.
func Migrate(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(ctx, schemaSQL); err != nil {
		return err
	}
	return ApplyOutbox(ctx, conn)
}

// ApplyOutbox создаёт таблицу product_outbox и её индексы. Идемпотентно (для базы, созданной до SIS #4).
func ApplyOutbox(ctx context.Context, conn *pgx.Conn) error {
	_, err := conn.Exec(ctx, outboxSQL)
	return err
}

// ApplyIndexes создаёт поисковые индексы S1 (категория+цена, бренд+цена). Идемпотентно: безопасно
// и для чистой базы после Migrate, и для уже существующей (в том числе после S0 без индексов).
func ApplyIndexes(ctx context.Context, conn *pgx.Conn) error {
	_, err := conn.Exec(ctx, indexesSQL)
	return err
}

// DropTables удаляет таблицы каталога (для пересоздания эталонной копии).
func DropTables(ctx context.Context, conn *pgx.Conn) error {
	_, err := conn.Exec(ctx, `DROP TABLE IF EXISTS product_outbox, idempotency_keys, products, brands, categories CASCADE`)
	return err
}
