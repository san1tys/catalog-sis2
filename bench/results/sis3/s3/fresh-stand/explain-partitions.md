# S3 (outbox): какие партиции читает запрос

Всего партиций в таблице outbox_events на момент замера: 19. «Прочитана» — узел сканирования выполнялся (loops>0); «never executed» — узел есть в плане, но не выполнялся; «отброшена» — нет в плане (plan-time pruning) или учтена в Subplans Removed (run-time pruning).

## Q1 aggregate_id=12345 БЕЗ фильтра по created_at

- Прочитано партиций: **19** (outbox_events_p20261113, outbox_events_p20261114, outbox_events_p20261115, outbox_events_p20261116, outbox_events_p20261117, outbox_events_p20261118, outbox_events_p20261119, outbox_events_p20261120, outbox_events_p20261121, outbox_events_p20261122, outbox_events_p20261123, outbox_events_p20261124, outbox_events_p20261125, outbox_events_p20261126, outbox_events_p20261127, outbox_events_p20261128, outbox_events_p20261129, outbox_events_p20261130, outbox_events_p20261201)
- Never executed: 0
- Отброшено (нет в плане или Subplans Removed=0): 0 из 19
- Planning 32.182 мс, Execution 30.287 мс; Buffers верхнего узла: shared hit=27 read=49

<details><summary>План</summary>

```
 Sort  (cost=234.07..234.19 rows=46 width=40) (actual time=25.052..25.061 rows=25 loops=1)
   Sort Key: outbox_events.id DESC
   Sort Method: quicksort  Memory: 26kB
   Buffers: shared hit=27 read=49
   ->  Append  (cost=0.29..232.80 rows=46 width=40) (actual time=8.234..22.581 rows=25 loops=1)
         Buffers: shared hit=24 read=49
         ->  Index Scan Backward using outbox_events_p20261113_aggregate_id_id_idx on outbox_events_p20261113 outbox_events_1  (cost=0.29..8.30 rows=1 width=39) (actual time=6.557..6.557 rows=0 loops=1)
               Index Cond: (aggregate_id = 12345)
               Buffers: shared hit=5
         ->  Bitmap Heap Scan on outbox_events_p20261114 outbox_events_2  (cost=4.44..16.29 rows=3 width=38) (actual time=1.674..1.796 rows=5 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=5
               Buffers: shared hit=3 read=5
               ->  Bitmap Index Scan on outbox_events_p20261114_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=1.623..1.623 rows=5 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared hit=3
         ->  Bitmap Heap Scan on outbox_events_p20261115 outbox_events_3  (cost=4.44..16.29 rows=3 width=39) (actual time=2.950..2.950 rows=0 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Buffers: shared hit=3
               ->  Bitmap Index Scan on outbox_events_p20261115_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=2.947..2.947 rows=0 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared hit=3
         ->  Bitmap Heap Scan on outbox_events_p20261116 outbox_events_4  (cost=4.44..16.29 rows=3 width=38) (actual time=2.311..2.312 rows=0 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Buffers: shared hit=3
               ->  Bitmap Index Scan on outbox_events_p20261116_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=2.305..2.305 rows=0 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared hit=3
         ->  Bitmap Heap Scan on outbox_events_p20261117 outbox_events_5  (cost=4.44..16.29 rows=3 width=39) (actual time=0.783..0.879 rows=4 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=4
               Buffers: shared read=7
               ->  Bitmap Index Scan on outbox_events_p20261117_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.743..0.743 rows=4 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261118 outbox_events_6  (cost=4.44..16.29 rows=3 width=39) (actual time=0.890..0.983 rows=4 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=4
               Buffers: shared read=7
               ->  Bitmap Index Scan on outbox_events_p20261118_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.861..0.862 rows=4 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261119 outbox_events_7  (cost=4.44..16.29 rows=3 width=38) (actual time=1.078..1.108 rows=2 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=2
               Buffers: shared read=5
               ->  Bitmap Index Scan on outbox_events_p20261119_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=1.049..1.049 rows=2 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261120 outbox_events_8  (cost=4.44..16.29 rows=3 width=38) (actual time=0.728..0.773 rows=2 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=2
               Buffers: shared read=5
               ->  Bitmap Index Scan on outbox_events_p20261120_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.703..0.704 rows=2 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261121 outbox_events_9  (cost=4.44..16.29 rows=3 width=39) (actual time=2.267..2.267 rows=0 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Buffers: shared read=3
               ->  Bitmap Index Scan on outbox_events_p20261121_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=2.266..2.266 rows=0 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261122 outbox_events_10  (cost=4.44..16.29 rows=3 width=39) (actual time=0.061..0.124 rows=3 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=3
               Buffers: shared read=6
               ->  Bitmap Index Scan on outbox_events_p20261122_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.045..0.045 rows=3 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261123 outbox_events_11  (cost=4.44..16.29 rows=3 width=38) (actual time=0.753..0.753 rows=1 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=1
               Buffers: shared read=4
               ->  Bitmap Index Scan on outbox_events_p20261123_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.727..0.727 rows=1 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261124 outbox_events_12  (cost=4.44..16.29 rows=3 width=38) (actual time=0.117..0.154 rows=2 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=2
               Buffers: shared read=5
               ->  Bitmap Index Scan on outbox_events_p20261124_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.095..0.095 rows=2 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared read=3
         ->  Bitmap Heap Scan on outbox_events_p20261125 outbox_events_13  (cost=4.44..16.29 rows=3 width=39) (actual time=0.057..0.057 rows=0 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Buffers: shared hit=3
               ->  Bitmap Index Scan on outbox_events_p20261125_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.056..0.056 rows=0 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared hit=3
         ->  Bitmap Heap Scan on outbox_events_p20261126 outbox_events_14  (cost=4.44..16.29 rows=3 width=39) (actual time=0.630..0.630 rows=1 loops=1)
               Recheck Cond: (aggregate_id = 12345)
               Heap Blocks: exact=1
               Buffers: shared hit=3 read=1
               ->  Bitmap Index Scan on outbox_events_p20261126_aggregate_id_id_idx  (cost=0.00..4.44 rows=3 width=0) (actual time=0.607..0.607 rows=1 loops=1)
                     Index Cond: (aggregate_id = 12345)
                     Buffers: shared hit=3
         ->  Index Scan Backward using outbox_events_p20261127_aggregate_id_id_idx on outbox_events_p20261127 outbox_events_15  (cost=0.42..12.45 rows=2 width=38) (actual time=1.198..1.198 rows=1 loops=1)
               Index Cond: (aggregate_id = 12345)
               Buffers: shared hit=4 read=1
         ->  Seq Scan on outbox_events_p20261128 outbox_events_16  (cost=0.00..0.00 rows=1 width=56) (actual time=0.009..0.009 rows=0 loops=1)
               Filter: (aggregate_id = 12345)
         ->  Seq Scan on outbox_events_p20261129 outbox_events_17  (cost=0.00..0.00 rows=1 width=56) (actual time=0.002..0.002 rows=0 loops=1)
               Filter: (aggregate_id = 12345)
         ->  Seq Scan on outbox_events_p20261130 outbox_events_18  (cost=0.00..0.00 rows=1 width=56) (actual time=0.004..0.004 rows=0 loops=1)
               Filter: (aggregate_id = 12345)
         ->  Seq Scan on outbox_events_p20261201 outbox_events_19  (cost=0.00..0.00 rows=1 width=56) (actual time=0.009..0.009 rows=0 loops=1)
               Filter: (aggregate_id = 12345)
 Planning:
   Buffers: shared hit=1755 read=26
 Planning Time: 32.182 ms
 Execution Time: 30.287 ms
```

</details>

## Q2 aggregate_id=12345 С фильтром created_at за вчера и сегодня (UTC)

- Прочитано партиций: **2** (outbox_events_p20261126, outbox_events_p20261127)
- Never executed: 0
- Отброшено (нет в плане или Subplans Removed=0): 17 из 19
- Planning 6.337 мс, Execution 0.052 мс; Buffers верхнего узла: shared hit=10

<details><summary>План</summary>

```
 Merge Append  (cost=0.84..29.01 rows=5 width=39) (actual time=0.022..0.024 rows=2 loops=1)
   Sort Key: outbox_events.id DESC
   Buffers: shared hit=10
   ->  Index Scan Backward using outbox_events_p20261126_aggregate_id_id_idx on outbox_events_p20261126 outbox_events_1  (cost=0.42..16.48 rows=3 width=39) (actual time=0.013..0.013 rows=1 loops=1)
         Index Cond: (aggregate_id = 12345)
         Filter: ((created_at >= '2026-11-26 00:00:00+00'::timestamp with time zone) AND (created_at < '2026-11-28 00:00:00+00'::timestamp with time zone))
         Buffers: shared hit=5
   ->  Index Scan Backward using outbox_events_p20261127_aggregate_id_id_idx on outbox_events_p20261127 outbox_events_2  (cost=0.42..12.46 rows=2 width=38) (actual time=0.009..0.009 rows=1 loops=1)
         Index Cond: (aggregate_id = 12345)
         Filter: ((created_at >= '2026-11-26 00:00:00+00'::timestamp with time zone) AND (created_at < '2026-11-28 00:00:00+00'::timestamp with time zone))
         Buffers: shared hit=5
 Planning:
   Buffers: shared hit=43
 Planning Time: 6.337 ms
 Execution Time: 0.052 ms
```

</details>

## Q3 окно по created_at, 5 минут, 2 суток назад

- Прочитано партиций: **1** (outbox_events_p20261125)
- Never executed: 0
- Отброшено (нет в плане или Subplans Removed=0): 18 из 19
- Planning 0.101 мс, Execution 1.501 мс; Buffers верхнего узла: shared hit=18

<details><summary>План</summary>

```
 Limit  (cost=0.29..24.83 rows=200 width=39) (actual time=1.218..1.374 rows=200 loops=1)
   Buffers: shared hit=18
   ->  Index Scan using outbox_events_p20261125_created_at_idx on outbox_events_p20261125 outbox_events  (cost=0.29..45.69 rows=370 width=39) (actual time=1.207..1.350 rows=200 loops=1)
         Index Cond: ((created_at >= '2026-11-25 21:29:22+00'::timestamp with time zone) AND (created_at < '2026-11-25 21:34:22+00'::timestamp with time zone))
         Buffers: shared hit=18
 Planning Time: 0.101 ms
 Execution Time: 1.501 ms
```

</details>

