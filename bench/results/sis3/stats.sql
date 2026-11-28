\echo == размеры
SELECT pg_size_pretty(pg_database_size(current_database())) db, pg_size_pretty(pg_table_size('products')) products_table, pg_size_pretty(pg_indexes_size('products')) products_indexes;
\echo == категории (топ-5)
SELECT category_id, count(*) FROM products GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
\echo == бренды (топ-5)
SELECT brand_id, count(*) FROM products GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
\echo == цены
SELECT min(price_minor), max(price_minor), count(DISTINCT price_minor) distinct_prices, round(count(*)::numeric / count(DISTINCT price_minor), 1) avg_rows_per_price FROM products;
\echo == статус / наличие
SELECT status, in_stock, count(*) FROM products GROUP BY 1,2 ORDER BY 1,2;
\echo == текстовый фильтр
SELECT (SELECT count(*) FROM products WHERE title ILIKE '%phone%') q_phone,
       (SELECT count(*) FROM products WHERE title ILIKE '%0001009%') q_one,
       (SELECT count(*) FROM products WHERE title ILIKE '%\%\_off%' ESCAPE '\') q_escaped;
\echo == sequence
SELECT last_value, is_called FROM products_id_seq;
\echo == настройки сервера (S0 = значения по умолчанию образа postgres:16)
SELECT name, setting, unit FROM pg_settings WHERE name IN ('server_version','shared_buffers','work_mem','effective_cache_size','max_connections','random_page_cost','synchronous_commit','max_parallel_workers_per_gather','jit') ORDER BY 1;
