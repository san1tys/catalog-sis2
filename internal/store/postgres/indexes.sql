-- SIS #3, S1: поисковые индексы. Идемпотентно (IF NOT EXISTS): подходит и для чистой базы, и для уже созданной.
-- Определения должны совпадать с bench/sis3/s1-indexes.sql (проверяет TestIndexesMatchBenchScript).
CREATE INDEX IF NOT EXISTS products_cat_price_idx ON products (category_id, price_minor, id) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS products_brand_price_idx ON products (brand_id, price_minor, id) WHERE status = 'active';
