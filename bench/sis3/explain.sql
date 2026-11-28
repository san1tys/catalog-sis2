-- EXPLAIN (ANALYZE, BUFFERS) для запросов, которые реально выполняет Store на профиле SIS #1 (S0: без поисковых индексов).
-- Литералы вместо параметров; формы запросов — как в internal/store/postgres/store.go. LIMIT = 24+1.
\echo '=== GET: GetProduct, id=515151 (активный) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, description, price_minor, currency, in_stock, attributes, image_keys, status, version, updated_at FROM products WHERE id = 515151;

\echo '=== SEARCH 1/4: category=5, sort=newest (50% поиска) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '') FROM products WHERE status = 'active' AND category_id = 5 ORDER BY id DESC LIMIT 25;

\echo '=== SEARCH 2/4: category=5, sort=price_asc (30%) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '') FROM products WHERE status = 'active' AND category_id = 5 ORDER BY price_minor ASC, id ASC LIMIT 25;

\echo '=== SEARCH 3/4: brand=3, цена 150000..350000 minor, price_asc (10%) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '') FROM products WHERE status = 'active' AND brand_id = 3 AND price_minor >= 150000 AND price_minor <= 350000 ORDER BY price_minor ASC, id ASC LIMIT 25;

\echo '=== SEARCH 4/4: q=Phone, relevance (id ASC) (10%) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '') FROM products WHERE status = 'active' AND title ILIKE '%Phone%' ESCAPE '\' ORDER BY id ASC LIMIT 25;

\echo '=== SEARCH 4b: q=Brand007 (редкое слово, id ASC) ==='
EXPLAIN (ANALYZE, BUFFERS) SELECT id, category_id, brand_id, title, price_minor, currency, in_stock, version, COALESCE(image_keys[1], '') FROM products WHERE status = 'active' AND title ILIKE '%Brand007%' ESCAPE '\' ORDER BY id ASC LIMIT 25;
