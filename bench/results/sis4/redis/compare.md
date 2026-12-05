# Redis cache-aside: сравнение серий (сгенерировано bench/sis4/redis-compare.py)

Серии: baseline — `bench/results/sis4/baseline`; uniform (кэш) — `bench/results/sis4/redis/uniform`.
Сравнимы: baseline ↔ uniform (тот же профиль; без кэша и с кэшем) и hot/off ↔ hot/on (парные прогоны). Hot-профиль с baseline напрямую не сравнивается: распределение id другое.

Профиль baseline и uniform совпадает (read_rate_per_sec, write_rate_per_sec, measured_duration, warmup, rng_seed, max_product_id, hidden_percent_in_seed, max_inflight).

## Сводка по сериям

Задержки get и READS — по объединённой серии (summary.csv, строка all); в скобках — min … max по повторам.

| Серия | Повторов | get p50 мс | get p95 мс | get p99 мс | READS p95 мс | READS p99 мс | Ошибок (dropped) | hit rate X-Cache | hit rate Redis INFO | Чтений карточек из PG, /с | xact_commit/с | tup_fetched/с | blks_read/с | CPU API m | CPU PG m | CPU Redis m |
|---|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline | 3 | 1.39 | 3.15 (2.95 … 3.33) | 6.78 (6.20 … 7.52) | 3.46 | 7.51 | 0 (0) | — | — | 350.1 | 489.3 | 35548.5 | 526.1 | 197 | 191 | — |
| uniform (кэш) | 3 | 1.53 | 4.08 (3.73 … 4.44) | 19.43 (14.85 … 28.27) | 4.18 | 18.78 | 0 (0) | 0.0184 | 0.0169 | 343.7 | 483.1 | 35457.9 | 523.1 | 228 | 184 | 48 |

Ресурсы и pg_stat_database — среднее по повторам. hit rate X-Cache = hit / (hit + miss + bypass) по ответам get в окне измерения; hit rate Redis INFO = keyspace_hits / (hits + misses) между снимками до и после loadgen (с прогревом). Без кэша (baseline, hot/off) все get читают PostgreSQL.

## По повторам

| Серия | Повтор | get запросов | get p50 | get p95 | get p99 | READS p95 | READS p99 | Ошибок | hit | miss | bypass | hit rate | Redis INFO hit rate | PG карточек/с | xact/с | tup_fetched/с | blks_read/с | CPU API | CPU PG | CPU Redis | Redis память max МиБ |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline | repeat-1 | 42019 | 1.28 | 3.01 | 7.52 | 3.43 | 8.38 | 0 | — | — | — | — | — | 350.1 | 487.8 | 35427.9 | 524.5 | 197 | 193 | — | — |
| baseline | repeat-2 | 42019 | 1.27 | 2.95 | 6.70 | 3.33 | 7.48 | 0 | — | — | — | — | — | 350.1 | 490.3 | 35608.3 | 527.1 | 197 | 190 | — | — |
| baseline | repeat-3 | 42019 | 1.50 | 3.33 | 6.20 | 3.54 | 6.71 | 0 | — | — | — | — | — | 350.1 | 489.7 | 35609.3 | 526.8 | 197 | 190 | — | — |
| uniform (кэш) | repeat-1 | 42019 | 1.54 | 4.44 | 28.27 | 4.49 | 26.77 | 0 | 755 | 40489 | 775 | 0.0180 | 0.0167 | 343.9 | 483.1 | 35448.4 | 522.7 | 230 | 199 | 47 | 23.9 |
| uniform (кэш) | repeat-2 | 42019 | 1.30 | 3.73 | 18.08 | 3.82 | 17.55 | 0 | 774 | 40512 | 733 | 0.0184 | 0.0170 | 343.7 | 482.7 | 35445.7 | 522.9 | 222 | 175 | 47 | 24.3 |
| uniform (кэш) | repeat-3 | 42019 | 1.62 | 4.04 | 14.85 | 4.18 | 14.60 | 0 | 786 | 41233 | 0 | 0.0187 | 0.0171 | 343.6 | 483.5 | 35479.7 | 523.6 | 231 | 179 | 50 | 24.5 |

## Ошибки по видам (все повторы серии; ответы ≥ 400, таймауты и ошибки транспорта loadgen)

| Серия | Ошибок | dropped_client_limit | Виды |
|---|---:|---:|---|
| baseline | 0 | 0 | — |
| uniform (кэш) | 0 | 0 | — |
