-- SIS #3, S1: два составных частичных индекса под медленные Search из EXPLAIN S0.
-- Частичные (WHERE status='active'): Search всегда фильтрует по status='active', скрытые (3%) в индекс не попадают.
-- Накатываются на рабочую базу catalog после каждого восстановления из catalog_seed, до EXPLAIN и замера.
\timing on
-- Search 2/4: category=:c AND status='active' ORDER BY price_minor, id LIMIT 25 (и price_desc — обратным обходом)
CREATE INDEX products_cat_price_idx ON products (category_id, price_minor, id) WHERE status = 'active';
-- Search 3/4: brand_id=:b AND price_minor BETWEEN .. AND status='active' ORDER BY price_minor, id LIMIT 25
CREATE INDEX products_brand_price_idx ON products (brand_id, price_minor, id) WHERE status = 'active';
\timing off
SELECT indexname, pg_size_pretty(pg_relation_size(indexname::regclass)) AS size, indexdef
FROM pg_indexes WHERE tablename = 'products' ORDER BY indexname;
