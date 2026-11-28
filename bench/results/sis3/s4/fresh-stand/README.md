# S4: чистый стенд primary + standby (приёмка запуска с нуля)

Не замер. Проверено, что стенд воспроизводимо поднимается с нуля и маршрутизация работает. Полный нагрузочный прогон — отдельная задача.
Стенд: Compose-проект `catalog-sis3-s4f` (`compose.s4.yaml`), новые тома `catalog-sis3-s4f_{primary,replica}-data`, сеть `catalog-sis3-s4f_default`.
Контейнеры `catalog-sis3-pg`, `catalog-sis3-s4-*` и база `catalog_seed` в `catalog-sis3-pg` не использовались и не менялись. Данные: 1000 товаров (`S4_PRODUCTS`).

## Команды (повторяемы на чистой машине с Docker и Go)
```
make pg-s4-up       # primary + standby: pg_basebackup -R -C -S s4_replica, ожидание streaming/async
make pg-s4-seed     # catalog_seed (1000) -> catalog = копия + индексы S1, реплицируется
make pg-s4-check    # приёмка: артефакты в этой папке
make pg-s4-down     # удалить контейнеры и тома только проекта S4_PROJECT
```

## Результат (2026-11-28)
1. `pg_stat_replication` на primary: `walreceiver | streaming | async` (1-replication.txt); реплика `pg_is_in_recovery()=true`. После `docker restart` обоих узлов реплика снова streaming/async, слот `s4_replica` активен.
2. 20 итераций create → patch → delete через API: на primary и на реплике одинаково `20|1040|1040` (создано API / max id / всего), checksum таблицы products primary = replica. Админский GET видит свою запись 20/20 (primary), публичный GET увидел create/update/hide с реплики, макс. задержка видимости 2.73 мс.
3. `route-stats` сервера: `replica_reads=270` (get 170, search 50, categories 50), `primary_get/search/categories=0`, `primary_writes=60`, `primary_admin_get=60`. Запись на реплике отклоняется: `cannot execute INSERT in a read-only transaction`.

Файлы: `1-replication.txt`, `2-*.txt`, `3-routing.txt`, `read-your-writes.json`, `route-stats.txt`, `*-before/after.csv` (pg_stat_database), `verify-console.txt`.

## Полный прогон S4 на этом стенде (отдельно)
`catalog_seed` нужного размера: `make pg-s4-seed S4_PRODUCTS=1030927`; затем `EXPECT_CHECKSUM="$(docker exec -i catalog-sis3-s4f-primary psql -U catalog -d catalog -tA -F'|' < bench/results/sis3/checksum.sql)" MAX_ID=1030927 make pg-s4`
(по умолчанию `run-s4.sh` ждёт checksum старого стенда; формат — `products|hidden|min|max|md5`).
