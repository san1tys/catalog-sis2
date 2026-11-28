#!/usr/bin/env python3
"""SIS #3, S3 (outbox): сводка по повторам -> summary.csv, summary.md.
Перцентили по повторам НЕ усредняются: даём медиану/min/max p95 и p99 отдельных повторов и «пулованные» p95/p99
по всем сырым измерениям трёх повторов (load-raw.csv), тем же методом ближайшего ранга, что cmd/loadgen."""
import csv, json, math, os, sys, statistics as st

root = sys.argv[1] if len(sys.argv) > 1 else "bench/results/sis3/s3"
variants = ["plain", "part"]
groups = ["insert", "insert_batch10", "read_by_aggregate", "read_window", "claim_mark"]

def q(v, p):
    if not v: return 0.0
    i = max(int(math.ceil(p * len(v))) - 1, 0)
    return v[i]

def mm(v):  # медиана / min / max
    return (st.median(v), min(v), max(v)) if v else (0, 0, 0)

def load_repeat(v, r):
    d = os.path.join(root, v, f"repeat-{r}")
    if not os.path.exists(os.path.join(d, "load-summary.json")): return None
    ls = {g["group"]: g for g in json.load(open(os.path.join(d, "load-summary.json")))["groups"]}
    cl = json.load(open(os.path.join(d, "cleanup.json")))
    raw = {g: [] for g in groups}
    with open(os.path.join(d, "load-raw.csv")) as f:
        for row in csv.DictReader(f):
            if row["empty_claim"] == "true": continue
            raw[row["group"]].append(int(row["latency_us"]) / 1000.0)
    for g in raw: raw[g].sort()
    return ls, cl, raw

data = {v: {} for v in variants}
for v in variants:
    for r in (1, 2, 3):
        x = load_repeat(v, r)
        if x: data[v][r] = x

rows, md = [], []
hdr = ["variant", "group", "repeats", "rps_median", "p50_median_ms", "p95_median_ms", "p95_min_ms", "p95_max_ms", "p99_median_ms", "p99_min_ms", "p99_max_ms", "p95_pooled_ms", "p99_pooled_ms", "errors_total", "requests_total"]
for v in variants:
    for g in groups:
        reps = data[v]
        if not reps: continue
        p95 = [reps[r][0][g]["p95_ms"] for r in reps]; p99 = [reps[r][0][g]["p99_ms"] for r in reps]
        rps = [reps[r][0][g]["rps"] for r in reps]; p50 = [reps[r][0][g]["p50_ms"] for r in reps]
        pooled = sorted(sum((reps[r][2][g] for r in reps), []))
        rows.append([v, g, len(reps), f"{st.median(rps):.1f}", f"{st.median(p50):.3f}", f"{st.median(p95):.3f}", f"{min(p95):.3f}", f"{max(p95):.3f}",
                     f"{st.median(p99):.3f}", f"{min(p99):.3f}", f"{max(p99):.3f}", f"{q(pooled,.95):.3f}", f"{q(pooled,.99):.3f}",
                     sum(reps[r][0][g]["errors"] for r in reps), sum(reps[r][0][g]["requests"] for r in reps)])

cl_hdr = ["variant", "repeat", "cleanup_s", "deleted_rows", "dropped_partitions", "delete_s", "detach_drop_s", "bytes_before", "bytes_after_cleanup", "bytes_after_vacuum",
          "n_dead_tup_after_cleanup", "n_dead_tup_after_vacuum", "vacuum_s", "pending_old_before", "pending_old_after", "pending_all_before", "pending_all_after", "preservation"]
cl_rows = []
for v in variants:
    for r in sorted(data[v]):
        c = data[v][r][1]
        cl_rows.append([v, r, f"{c['cleanup_seconds']:.3f}", c["deleted_rows"], c["dropped_partitions"], f"{c['delete_seconds']:.3f}", f"{c['detach_drop_seconds']:.3f}",
                        c["total_bytes_before"], c["total_bytes_after_cleanup"], c["total_bytes_after_vacuum"], c["n_dead_tup_after_cleanup"], c["n_dead_tup_after_vacuum"],
                        f"{c['vacuum_seconds']:.3f}", c["before"]["pending_old"], c["after"]["pending_old"], c["before"]["pending_all"], c["after"]["pending_all"], c["result"]])

with open(os.path.join(root, "summary.csv"), "w", newline="") as f:
    w = csv.writer(f); w.writerow(hdr); w.writerows(rows)
with open(os.path.join(root, "summary-cleanup.csv"), "w", newline="") as f:
    w = csv.writer(f); w.writerow(cl_hdr); w.writerows(cl_rows)

md.append("# S3 (outbox): сводка по повторам\n")
md.append("Отдельный замер outbox со своим профилем нагрузки (не профиль каталога S0–S2). Задержки в мс. Колонки p95/p99 «мед (min–max)» — по p95/p99 отдельных повторов; "
          "«пул» — p95/p99 по всем сырым измерениям повторов вместе (перцентили повторов не усредняются).\n")
md.append("| Вариант | Группа | RPS (мед) | p50 мед | p95 мед (min–max) | p95 пул | p99 мед (min–max) | p99 пул | Ошибок / запросов |\n|---|---|---:|---:|---|---:|---|---:|---:|")
for r in rows:
    md.append(f"| {r[0]} | {r[1]} | {r[3]} | {r[4]} | {r[5]} ({r[6]}–{r[7]}) | {r[11]} | {r[8]} ({r[9]}–{r[10]}) | {r[12]} | {r[13]} / {r[14]} |")
md.append("\n## Очистка старых обработанных событий и сохранность недоставленных\n")
md.append("| Вариант | Повтор | Очистка, с | Удалено строк | Партиций отброшено | Размер до, МБ | после очистки, МБ | после VACUUM, МБ | n_dead_tup после очистки | VACUUM, с | Недоставл. старше порога до/после | Сохранность |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|")
mb = lambda b: f"{int(b)/1048576:.0f}"
for r in cl_rows:
    md.append(f"| {r[0]} | {r[1]} | {r[2]} | {r[3]} | {r[4]} | {mb(r[7])} | {mb(r[8])} | {mb(r[9])} | {r[10]} | {r[12]} | {r[13]} / {r[14]} | {r[17]} |")
md.append("\n### Медианы очистки (мин–макс по повторам)\n")
md.append("| Вариант | Очистка, с | VACUUM, с | Размер после очистки, МБ | Размер после VACUUM, МБ |\n|---|---|---|---|---|")
for v in variants:
    cs = [data[v][r][1] for r in sorted(data[v])]
    if not cs: continue
    f = lambda k, s=1.0: (lambda m: f"{m[0]/s:.2f} ({m[1]/s:.2f}–{m[2]/s:.2f})")(mm([c[k] for c in cs]))
    md.append(f"| {v} | {f('cleanup_seconds')} | {f('vacuum_seconds')} | {f('total_bytes_after_cleanup',1048576)} | {f('total_bytes_after_vacuum',1048576)} |")
open(os.path.join(root, "summary.md"), "w").write("\n".join(md) + "\n")
print("\n".join(md))
bad = [r for r in cl_rows if r[17] != "PASS"]
sys.exit(1 if bad or len(cl_rows) != 6 else 0)
