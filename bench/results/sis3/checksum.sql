SELECT count(*) AS products, count(*) FILTER (WHERE status='hidden') AS hidden, min(id), max(id),
       md5(string_agg(id||'|'||category_id||'|'||brand_id||'|'||title||'|'||price_minor||'|'||in_stock||'|'||status||'|'||version, ',' ORDER BY id)) AS checksum
FROM products;
