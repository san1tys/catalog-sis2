-- EXPLAIN (ANALYZE, BUFFERS) для двух ценовых SELECT (по категории и по бренду) на штатной базе (с индексами S1).
-- Формы запросов — как в explain.sql / store.go. Запуск: make pg-explain-price

\echo '=== SEARCH 2/4: category=5, sort=price_asc (30%) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '') FROM products WHERE status = 'active' AND category_id = 5 ORDER BY price_minor ASC, id ASC LIMIT 25;

\echo '=== SEARCH 3/4: brand=3, цена 150000..350000 minor, price_asc (10%) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '') FROM products WHERE status = 'active' AND brand_id = 3 AND price_minor >= 150000 AND price_minor <= 350000 ORDER BY price_minor ASC, id ASC LIMIT 25;
