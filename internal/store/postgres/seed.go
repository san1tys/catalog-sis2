package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// SeedParams — параметры детерминированного seed. Одни и те же параметры дают
// побайтово одни и те же данные: нет random(), времени и порядка вставки.
type SeedParams struct {
	Products      int // целевой размер: 2_000_000; малый режим: от нескольких десятков
	Categories    int // >= 3; id 1 — корень, 2..N — листья (1-3 совпадают с memory-seed)
	Brands        int // >= 1
	HiddenPercent int // доля скрытых товаров, 0..100 (по умолчанию в seed-команде 3)
}

func (p SeedParams) Validate() error {
	switch {
	case p.Products < 1:
		return fmt.Errorf("products must be >= 1")
	case p.Categories < 3:
		return fmt.Errorf("categories must be >= 3")
	case p.Brands < 1:
		return fmt.Errorf("brands must be >= 1")
	case p.HiddenPercent < 0 || p.HiddenPercent > 100:
		return fmt.Errorf("hidden percent must be 0..100")
	}
	return nil
}

// Seed очищает данные, заполняет таблицы и выравнивает identity-последовательность.
// Таблицы должны существовать (Migrate).
//
// Распределения (i — id товара, h(i,m) = (i*m) mod 2^32 / 2^32 ∈ [0,1)):
//   - категория: 2 + floor((C-1)*h^2) — перекос к малым id, как у популярных разделов;
//   - бренд:     1 + floor(B*h^2);
//   - цена:      10000 + (i*40503 mod 9900)*100 — 3300 уникальных цен (период i*40503 mod 9900), ~600 товаров на цену — много совпадений для проверки tie-break;
//   - статус:    HiddenPercent% скрыты (version=2), остальные active (version=1);
//   - наличие:   80% в наличии;
//   - заголовок: "<Бренд> <прилагательное> <существительное категории> <i:07>", каждый 1009-й содержит "50%_off".
func Seed(ctx context.Context, conn *pgx.Conn, p SeedParams) error {
	if err := p.Validate(); err != nil {
		return err
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if _, err := tx.Exec(ctx, `TRUNCATE idempotency_keys, products, brands, categories RESTART IDENTITY CASCADE`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO categories (id, parent_id, slug, name)
SELECT g, CASE WHEN g = 1 THEN NULL ELSE 1 END,
       CASE g WHEN 1 THEN 'electronics' WHEN 2 THEN 'phones' WHEN 3 THEN 'laptops' ELSE 'category-' || g END,
       CASE g WHEN 1 THEN 'Electronics' WHEN 2 THEN 'Phones' WHEN 3 THEN 'Laptops' ELSE 'Category ' || g END
FROM generate_series(1, $1::int) g`, p.Categories); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO brands (id, name) SELECT g, 'Brand' || lpad(g::text, 3, '0') FROM generate_series(1, $1::int) g`, p.Brands); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
INSERT INTO products (id, category_id, brand_id, title, description, price_minor, currency, in_stock, attributes, image_keys, status, version, updated_at)
SELECT i,
       cat, brd,
       'Brand' || lpad(brd::text, 3, '0') || ' ' || (ARRAY['Pro','Lite','Max','Air','Neo'])[1 + i % 5] || ' ' ||
         CASE cat WHEN 2 THEN 'Phone' WHEN 3 THEN 'Laptop' ELSE 'Gadget' END || ' ' || lpad(i::text, 7, '0') ||
         CASE WHEN i % 1009 = 0 THEN ' 50%_off' ELSE '' END,
       'Reliable product with warranty. Item ' || i || '. ' || repeat('Quality guaranteed. ', (1 + i % 8)::int),
       10000 + (i * 40503 % 9900) * 100,
       'KZT',
       (i * 40507) % 10 < 8,
       jsonb_build_object('color', (ARRAY['black','white','blue','red','green'])[1 + i % 5], 'warranty', '12 months'),
       ARRAY['products/' || i || '.jpg'],
       CASE WHEN hid THEN 'hidden' ELSE 'active' END,
       CASE WHEN hid THEN 2 ELSE 1 END,
       timestamptz '2025-01-01 00:00:00+00' + i * interval '1 second'
FROM (
  SELECT i,
         2 + floor(($2::int - 1) * power(((i * 2654435761) % 4294967296) / 4294967296.0, 2))::bigint AS cat,
         1 + floor($3::int * power(((i * 2246822519) % 4294967296) / 4294967296.0, 2))::bigint AS brd,
         (i * 40499) % 100 < $4::int AS hid
  FROM generate_series(1::bigint, $1::bigint) i
) s`, p.Products, p.Categories, p.Brands, p.HiddenPercent)
	if err != nil {
		return err
	}
	// Явные id не двигают identity: без setval первый Create получил бы id=1 и упал на PK.
	if _, err := tx.Exec(ctx, `SELECT setval(pg_get_serial_sequence('products', 'id'), (SELECT max(id) FROM products), true)`); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	_, err = conn.Exec(ctx, `ANALYZE`)
	return err
}
