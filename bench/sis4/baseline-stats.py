#!/usr/bin/env python3
"""SIS #4, базовый замер: сводка ресурсов и задержек по результатам bench/sis4/run-baseline.sh.

  baseline-stats.py repeat DIR   — один повтор: resources-summary.json в DIR и краткий текст на stdout;
  baseline-stats.py series DIR   — серия DIR/repeat-*/: таблицы Markdown в DIR/stats.md (и на stdout).

Окно измерения — [finished_utc - measured_seconds_actual, finished_utc] из params.json loadgen (прогрев не входит).
CPU — по накопительному usage_usec cgroup v2 pod (cpu.csv): среднее за окно = Δusage / Δt, максимум — по интервалам
семплирования (~2 с) внутри окна; в миллиядрах (1000 = одно ядро). Дельты pg_stat_database — между снимками до и после
loadgen (включают прогрев и ~4 с простоя), в пересчёте на секунду.

Прогоны с Redis (run-baseline.sh с CACHE=on|off): в cpu.csv в конце строки — столбцы redis_* (pod Redis), рядом —
redis-info-before.txt / redis-info-after.txt (INFO stats/memory/keyspace). Они добавляют строки «Redis» в таблицы;
для старого формата (базовый замер) вывод прежний.
"""
import csv
import datetime as dt
import glob
import json
import os
import statistics
import sys

GROUPS = ("READS", "WRITES", "ALL")
PODS = (("api", "API"), ("pg", "PostgreSQL"), ("lg", "loadgen"), ("node", "узел kind"))
REDIS_POD = ("redis", "Redis")


def pods(c):
    """Pod, по которым есть CPU: базовые и (если есть столбцы redis_* в cpu.csv) Redis."""
    return PODS + ((REDIS_POD,) if REDIS_POD[0] in c else ())


def parse_utc(s):
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc).timestamp()


def window(d):
    p = json.load(open(os.path.join(d, "params.json")))
    end = parse_utc(p["finished_utc"])
    return end - p["measured_seconds_actual"], end, p


def cpu_stats(d, t0, t1):
    rows = []
    with open(os.path.join(d, "cpu.csv")) as f:
        for r in csv.DictReader(f):
            try:
                rows.append({k: int(v) for k, v in r.items()})
            except (TypeError, ValueError):
                continue  # обрезанная последняя строка при остановке семплера
    rows = [r for r in rows if t0 - 1 <= r["ts_ns"] / 1e9 <= t1 + 1]
    out = {"samples": len(rows)}
    if len(rows) < 2:
        return out
    span = (rows[-1]["ts_ns"] - rows[0]["ts_ns"]) / 1e9
    out["span_s"] = round(span, 1)
    keys = PODS + ((REDIS_POD,) if "redis_usage_usec" in rows[0] else ())
    for key, _ in keys:
        u = key + "_usage_usec"
        inst = []
        for a, b in zip(rows, rows[1:]):
            dtus = (b["ts_ns"] - a["ts_ns"]) / 1e3
            if dtus > 0:
                inst.append((b[u] - a[u]) / dtus * 1000)
        out[key] = {
            "avg_mcpu": round((rows[-1][u] - rows[0][u]) / (span * 1e6) * 1000, 1),
            "max_mcpu": round(max(inst), 1),
            "p50_mcpu": round(statistics.median(inst), 1),
        }
        if key != "node":
            out[key]["mem_max_mib"] = round(max(r[key + "_mem_bytes"] for r in rows) / 2**20, 1)
            out[key]["anon_max_mib"] = round(max(r[key + "_anon_bytes"] for r in rows) / 2**20, 1)
    return out


def pgconn_stats(d, t0, t1):
    rows = []
    with open(os.path.join(d, "pgconn.csv")) as f:
        for r in csv.DictReader(f):
            try:
                ts, c, a = int(r["ts_epoch"]), int(r["pg_conns"]), int(r["active"])
            except (TypeError, ValueError, KeyError):
                continue
            if t0 <= ts <= t1:
                rows.append((c, a))
    if not rows:
        return {"samples": 0}
    return {"samples": len(rows), "conns_avg": round(statistics.mean(c for c, _ in rows), 1), "conns_max": max(c for c, _ in rows),
            "active_avg": round(statistics.mean(a for _, a in rows), 2), "active_max": max(a for _, a in rows)}


def dbstat(d):
    def read(name):
        line = open(os.path.join(d, name)).read().strip().split(",")
        ts = dt.datetime.fromisoformat(line[0].replace(" ", "T")).timestamp()
        return ts, [int(x) for x in line[1:]]
    ta, a = read("dbstat-before.csv")
    tb, b = read("dbstat-after.csv")
    sec = tb - ta
    names = ("tup_returned", "tup_fetched", "xact_commit", "blks_read", "blks_hit")
    delta = {n: b[i] - a[i] for i, n in enumerate(names)}
    out = {"seconds": round(sec, 1)}
    out.update({n + "_per_s": round(v / sec, 1) for n, v in delta.items()})
    hits, reads = delta["blks_hit"], delta["blks_read"]
    out["hit_ratio_pct"] = round(100 * hits / (hits + reads), 3) if hits + reads else None
    return out


REDIS_FIELDS = ("keyspace_hits", "keyspace_misses", "expired_keys", "evicted_keys", "total_commands_processed",
                "total_connections_received", "rejected_connections")


def read_info(path):
    info = {}
    for line in open(path):
        line = line.strip()
        if line.startswith("# ts_epoch:"):
            info["ts_epoch"] = int(line.split(":", 1)[1])
        elif line and not line.startswith("#") and ":" in line:
            k, v = line.split(":", 1)
            info[k] = v
    return info


def redis_stats(d):
    """Дельты INFO stats Redis между снимками до и после loadgen (как dbstat: включают прогрев)."""
    a_path, b_path = os.path.join(d, "redis-info-before.txt"), os.path.join(d, "redis-info-after.txt")
    if not (os.path.exists(a_path) and os.path.exists(b_path)):
        return None
    a, b = read_info(a_path), read_info(b_path)
    sec = max(b.get("ts_epoch", 0) - a.get("ts_epoch", 0), 1)
    out = {"seconds": sec}
    for f in REDIS_FIELDS:
        if f in a and f in b:
            out[f] = int(b[f]) - int(a[f])
            out[f + "_per_s"] = round(out[f] / sec, 1)
    hits, misses = out.get("keyspace_hits", 0), out.get("keyspace_misses", 0)
    out["hit_rate"] = round(hits / (hits + misses), 4) if hits + misses else None
    keys = b.get("db0", "")  # keys=N,expires=N,avg_ttl=N
    out["keys_after"] = int(keys.split(",")[0].split("=")[1]) if keys.startswith("keys=") else 0
    out["used_memory_mib_after"] = round(int(b.get("used_memory", 0)) / 2**20, 1)
    return out


def latency(d):
    s = json.load(open(os.path.join(d, "summary.json")))
    sec = s["measured_seconds"]
    ops = {o["operation"]: o for o in s["operations"]}
    res = {"measured_seconds": round(sec, 2), "dropped_client_limit": s.get("dropped_client_limit", 0)}
    for g in GROUPS:
        o = ops[g]
        res[g] = {"requests": o["requests"], "successes": o["successes"], "errors": o["errors"],
                  "success_rps": round(o["successes"] / sec, 2), "p50_ms": round(o["p50_ms"], 2),
                  "p95_ms": round(o["p95_ms"], 2), "p99_ms": round(o["p99_ms"], 2), "max_ms": round(o["max_ms"], 2),
                  "error_kinds": o.get("error_kinds") or {}}
    return res


def repeat(d):
    t0, t1, p = window(d)
    res = {"window_utc": [dt.datetime.fromtimestamp(t0, dt.timezone.utc).isoformat(), p["finished_utc"]],
           "latency": latency(d), "cpu": cpu_stats(d, t0, t1), "pgconn": pgconn_stats(d, t0, t1), "dbstat": dbstat(d)}
    rs = redis_stats(d)
    if rs is not None:
        res["redis"] = rs
    json.dump(res, open(os.path.join(d, "resources-summary.json"), "w"), ensure_ascii=False, indent=1)
    return res


def fmt_repeat(name, r):
    L, c, pc, db = r["latency"], r["cpu"], r["pgconn"], r["dbstat"]
    lines = [f"{name}: окно {r['window_utc'][0]} … {r['window_utc'][1]}"]
    for g in GROUPS:
        x = L[g]
        lines.append(f"  {g:6} успешно {x['success_rps']:8.2f}/с ошибок {x['errors']:5} p50 {x['p50_ms']:7.2f} p95 {x['p95_ms']:8.2f} p99 {x['p99_ms']:8.2f} мс {x['error_kinds'] or ''}")
    for key, label in pods(c):
        if key in c:
            m = f", память max {c[key]['mem_max_mib']} МиБ (anon {c[key]['anon_max_mib']})" if "mem_max_mib" in c[key] else ""
            lines.append(f"  CPU {label}: среднее {c[key]['avg_mcpu']} m, медиана {c[key]['p50_mcpu']} m, max {c[key]['max_mcpu']} m{m}")
    lines.append(f"  PostgreSQL: соединений {pc.get('conns_avg')} (max {pc.get('conns_max')}), active {pc.get('active_avg')} (max {pc.get('active_max')}); "
                 f"xact/s {db['xact_commit_per_s']}, tup_returned/s {db['tup_returned_per_s']}, tup_fetched/s {db['tup_fetched_per_s']}, "
                 f"blks_read/s {db['blks_read_per_s']}, hit ratio {db['hit_ratio_pct']}%")
    if "redis" in r:
        x = r["redis"]
        lines.append(f"  Redis (INFO, до/после loadgen): keyspace_hits {x.get('keyspace_hits')} misses {x.get('keyspace_misses')} "
                     f"hit rate {x.get('hit_rate')}, команд/с {x.get('total_commands_processed_per_s')}, evicted {x.get('evicted_keys')}, "
                     f"expired {x.get('expired_keys')}, ключей после {x.get('keys_after')}, used_memory {x.get('used_memory_mib_after')} МиБ")
    return "\n".join(lines)


def series(root):
    reps = sorted(glob.glob(os.path.join(root, "repeat-*")), key=lambda x: int(x.rsplit("-", 1)[1]))
    data = [(os.path.basename(d), repeat(d)) for d in reps]
    md = ["# Сводка базового замера (сгенерировано bench/sis4/baseline-stats.py)", ""]
    md += ["## Задержки и успешные RPS (окно измерения)", "",
           "| Повтор | Группа | Запросов | Успешно, /с | Ошибок | Виды ошибок | p50 мс | p95 мс | p99 мс | max мс |",
           "|---|---|---:|---:|---:|---|---:|---:|---:|---:|"]
    for name, r in data:
        for g in GROUPS:
            x = r["latency"][g]
            kinds = ", ".join(f"{k}: {v}" for k, v in x["error_kinds"].items()) or "—"
            md.append(f"| {name} | {g} | {x['requests']} | {x['success_rps']:.2f} | {x['errors']} | {kinds} | {x['p50_ms']:.2f} | {x['p95_ms']:.2f} | {x['p99_ms']:.2f} | {x['max_ms']:.2f} |")
    md += ["", "Разброс между повторами (min … max, среднее):", "",
           "| Группа | Успешно, /с | p95 мс | p99 мс |", "|---|---|---|---|"]
    for g in GROUPS:
        def rng(k, fmt="{:.2f}"):
            v = [r["latency"][g][k] for _, r in data]
            return f"{fmt.format(min(v))} … {fmt.format(max(v))} ({fmt.format(statistics.mean(v))})"
        md.append(f"| {g} | {rng('success_rps')} | {rng('p95_ms')} | {rng('p99_ms')} |")
    md += ["", "## CPU и память (cgroup v2 pod на узле kind; миллиядра, 1000 = одно ядро)", "",
           "| Повтор | Pod | CPU среднее, m | CPU медиана 2 с, m | CPU max 2 с, m | Память max, МиБ | anon max, МиБ |",
           "|---|---|---:|---:|---:|---:|---:|"]
    for name, r in data:
        for key, label in pods(r["cpu"]):
            c = r["cpu"].get(key)
            if c:
                md.append(f"| {name} | {label} | {c['avg_mcpu']} | {c['p50_mcpu']} | {c['max_mcpu']} | {c.get('mem_max_mib', '—')} | {c.get('anon_max_mib', '—')} |")
    md += ["", "## Нагрузка PostgreSQL", "",
           "| Повтор | Соединений ср./max | active ср./max | xact_commit/с | tup_returned/с | tup_fetched/с | blks_read/с | blks_hit/с | hit ratio % |",
           "|---|---|---|---:|---:|---:|---:|---:|---:|"]
    for name, r in data:
        pc, db = r["pgconn"], r["dbstat"]
        md.append(f"| {name} | {pc.get('conns_avg')} / {pc.get('conns_max')} | {pc.get('active_avg')} / {pc.get('active_max')} | {db['xact_commit_per_s']} | "
                  f"{db['tup_returned_per_s']} | {db['tup_fetched_per_s']} | {db['blks_read_per_s']} | {db['blks_hit_per_s']} | {db['hit_ratio_pct']} |")
    if any("redis" in r for _, r in data):
        md += ["", "## Redis (INFO stats; дельты между снимками до и после loadgen, включают прогрев)", "",
               "| Повтор | keyspace_hits | keyspace_misses | hit rate | команд/с | expired | evicted | ключей после | used_memory МиБ |",
               "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for name, r in data:
            x = r.get("redis")
            if x:
                md.append(f"| {name} | {x.get('keyspace_hits')} | {x.get('keyspace_misses')} | {x.get('hit_rate')} | {x.get('total_commands_processed_per_s')} | "
                          f"{x.get('expired_keys')} | {x.get('evicted_keys')} | {x.get('keys_after')} | {x.get('used_memory_mib_after')} |")
    text = "\n".join(md) + "\n"
    open(os.path.join(root, "stats.md"), "w").write(text)
    return text


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("repeat", "series"):
        sys.exit("usage: baseline-stats.py repeat|series DIR")
    if sys.argv[1] == "repeat":
        print(fmt_repeat(os.path.basename(sys.argv[2].rstrip("/")), repeat(sys.argv[2])))
    else:
        print(series(sys.argv[2]))
