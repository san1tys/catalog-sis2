#!/usr/bin/env python3
"""SIS #4, Redis cache-aside: сравнение серий с базовым замером (только чтение каталогов, stdlib).

  python3 -I bench/sis4/redis-compare.py [--baseline DIR] [--root DIR] [--out FILE]

Серии (каждая — каталог с repeat-*/ от bench/sis4/run-baseline.sh):
  baseline   — bench/results/sis4/baseline (без Redis), сравнима с uniform (тот же профиль);
  uniform    — ROOT/uniform: тот же профиль, кэш включён;
  hot/off, hot/on — ROOT/hot/{off,on}: парные прогоны на одинаковом горячем наборе id (сравнимы только между собой).

Источники: repeat-*/summary.json (loadgen: задержки, ошибки, X-Cache), summary.csv серии (строки all — объединённая
серия), repeat-*/resources-summary.json (baseline-stats.py: CPU pod, pg_stat_database, INFO Redis), params.json.
Чтения карточек из PostgreSQL = ответы get с X-Cache miss или bypass (без заголовка — все get, как в базовом замере), в /с
окна измерения. Дельты pg_stat_database и INFO Redis — между снимками до и после loadgen (включают прогрев).
Вывод — Markdown в stdout и в --out (по умолчанию ROOT/compare.md, если есть хотя бы одна серия с Redis).
"""
import argparse
import csv
import glob
import json
import os
import statistics
import sys


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def repeats(d):
    reps = [x for x in glob.glob(os.path.join(d, "repeat-*")) if os.path.isfile(os.path.join(x, "summary.json"))]
    return sorted(reps, key=lambda x: int(x.rsplit("-", 1)[1]))


def pooled(d):
    """Строки 'all' из summary.csv серии (loadgen -aggregate): операция → dict."""
    out = {}
    try:
        with open(os.path.join(d, "summary.csv")) as f:
            for r in csv.DictReader(f):
                if r["repeat"] == "all":
                    out[r["operation"]] = r
    except OSError:
        pass
    return out


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def repeat_data(d):
    s = load(os.path.join(d, "summary.json"))
    ops = {o["operation"]: o for o in s["operations"]}
    sec = s["measured_seconds"]
    get = ops.get("get", {})
    rs = load(os.path.join(d, "resources-summary.json")) or {}
    params = load(os.path.join(d, "params.json")) or {}
    has_cache = "cache_hit_rate" in get
    hits = get.get("cache_hits", 0) if has_cache else 0
    misses = get.get("cache_misses", 0) if has_cache else 0
    byp = get.get("cache_bypass", 0) if has_cache else 0
    pg_reads = (misses + byp) if has_cache else get.get("requests", 0)
    kinds = {}
    for o in ("READS", "WRITES"):
        for k, v in (ops.get(o, {}).get("error_kinds") or {}).items():
            kinds[f"{o.lower()}:{k}"] = kinds.get(f"{o.lower()}:{k}", 0) + v
    cpu, db, red = rs.get("cpu", {}), rs.get("dbstat", {}), rs.get("redis") or {}
    return {
        "name": os.path.basename(d), "sec": sec, "params": params,
        "get": get, "reads": ops.get("READS", {}), "writes": ops.get("WRITES", {}),
        "errors": sum(ops.get(o, {}).get("errors", 0) for o in ("READS", "WRITES")), "error_kinds": kinds,
        "dropped": s.get("dropped_client_limit", 0),
        "has_cache": has_cache, "hits": hits, "misses": misses, "bypass": byp,
        "hit_rate": get.get("cache_hit_rate") if has_cache else None,
        "pg_card_reads_s": pg_reads / sec if sec else None,
        "redis_hit_rate": red.get("hit_rate"),
        "redis_cmd_s": red.get("total_commands_processed_per_s"),
        "xact_s": db.get("xact_commit_per_s"), "tup_fetched_s": db.get("tup_fetched_per_s"),
        "tup_returned_s": db.get("tup_returned_per_s"), "blks_read_s": db.get("blks_read_per_s"),
        "cpu_api": (cpu.get("api") or {}).get("avg_mcpu"), "cpu_pg": (cpu.get("pg") or {}).get("avg_mcpu"),
        "cpu_redis": (cpu.get("redis") or {}).get("avg_mcpu"),
        "mem_redis": (cpu.get("redis") or {}).get("mem_max_mib"),
    }


def series(label, d):
    reps = [repeat_data(r) for r in repeats(d)]
    if not reps:
        return None
    pool = pooled(d)
    tot = {k: sum(r[k] for r in reps) for k in ("hits", "misses", "bypass", "errors", "dropped")}
    tot_sec = sum(r["sec"] for r in reps)
    has_cache = any(r["has_cache"] for r in reps)
    n_cache = tot["hits"] + tot["misses"] + tot["bypass"]
    kinds = {}
    for r in reps:
        for k, v in r["error_kinds"].items():
            kinds[k] = kinds.get(k, 0) + v
    pg_reads = sum(r["pg_card_reads_s"] * r["sec"] for r in reps if r["pg_card_reads_s"] is not None)
    return {"label": label, "dir": d, "reps": reps, "pool": pool, "tot": tot, "kinds": kinds, "has_cache": has_cache,
            "hit_rate": tot["hits"] / n_cache if has_cache and n_cache else None,
            "pg_card_reads_s": pg_reads / tot_sec if tot_sec else None}


def mean(vals):
    v = [x for x in vals if x is not None]
    return statistics.mean(v) if v else None


def f(v, fmt="{:.2f}", dash="—"):
    return dash if v is None else fmt.format(v)


def rng(vals, fmt="{:.2f}"):
    v = [x for x in vals if x is not None]
    if not v:
        return "—"
    return f"{fmt.format(min(v))} … {fmt.format(max(v))}"


def pool_q(s, op, q):
    r = s["pool"].get(op)
    return num(r[q]) if r else None


def overview(all_series):
    md = ["## Сводка по сериям", "",
          "Задержки get и READS — по объединённой серии (summary.csv, строка all); в скобках — min … max по повторам.", "",
          "| Серия | Повторов | get p50 мс | get p95 мс | get p99 мс | READS p95 мс | READS p99 мс | Ошибок (dropped) | hit rate X-Cache | hit rate Redis INFO | Чтений карточек из PG, /с | xact_commit/с | tup_fetched/с | blks_read/с | CPU API m | CPU PG m | CPU Redis m |",
          "|---|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for s in all_series:
        R = s["reps"]
        md.append("| {} | {} | {} | {} ({}) | {} ({}) | {} | {} | {} ({}) | {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
            s["label"], len(R), f(pool_q(s, "get", "p50_ms")),
            f(pool_q(s, "get", "p95_ms")), rng([r["get"].get("p95_ms") for r in R]),
            f(pool_q(s, "get", "p99_ms")), rng([r["get"].get("p99_ms") for r in R]),
            f(pool_q(s, "READS", "p95_ms")), f(pool_q(s, "READS", "p99_ms")),
            s["tot"]["errors"], s["tot"]["dropped"],
            f(s["hit_rate"], "{:.4f}"), f(mean([r["redis_hit_rate"] for r in R]), "{:.4f}"),
            f(s["pg_card_reads_s"], "{:.1f}"),
            f(mean([r["xact_s"] for r in R]), "{:.1f}"), f(mean([r["tup_fetched_s"] for r in R]), "{:.1f}"),
            f(mean([r["blks_read_s"] for r in R]), "{:.1f}"),
            f(mean([r["cpu_api"] for r in R]), "{:.0f}"), f(mean([r["cpu_pg"] for r in R]), "{:.0f}"),
            f(mean([r["cpu_redis"] for r in R]), "{:.0f}")))
    md += ["", "Ресурсы и pg_stat_database — среднее по повторам. hit rate X-Cache = hit / (hit + miss + bypass) по ответам get "
           "в окне измерения; hit rate Redis INFO = keyspace_hits / (hits + misses) между снимками до и после loadgen (с прогревом). "
           "Без кэша (baseline, hot/off) все get читают PostgreSQL."]
    return md


def per_repeat(all_series):
    md = ["", "## По повторам", "",
          "| Серия | Повтор | get запросов | get p50 | get p95 | get p99 | READS p95 | READS p99 | Ошибок | hit | miss | bypass | hit rate | Redis INFO hit rate | PG карточек/с | xact/с | tup_fetched/с | blks_read/с | CPU API | CPU PG | CPU Redis | Redis память max МиБ |",
          "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for s in all_series:
        for r in s["reps"]:
            g = r["get"]
            md.append("| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
                s["label"], r["name"], g.get("requests", 0), f(g.get("p50_ms")), f(g.get("p95_ms")), f(g.get("p99_ms")),
                f(r["reads"].get("p95_ms")), f(r["reads"].get("p99_ms")), r["errors"],
                r["hits"] if r["has_cache"] else "—", r["misses"] if r["has_cache"] else "—", r["bypass"] if r["has_cache"] else "—",
                f(r["hit_rate"], "{:.4f}"), f(r["redis_hit_rate"], "{:.4f}"), f(r["pg_card_reads_s"], "{:.1f}"),
                f(r["xact_s"], "{:.1f}"), f(r["tup_fetched_s"], "{:.1f}"), f(r["blks_read_s"], "{:.1f}"),
                f(r["cpu_api"], "{:.0f}"), f(r["cpu_pg"], "{:.0f}"), f(r["cpu_redis"], "{:.0f}"), f(r["mem_redis"], "{:.1f}")))
    return md


def errors(all_series):
    md = ["", "## Ошибки по видам (все повторы серии; ответы ≥ 400, таймауты и ошибки транспорта loadgen)", "",
          "| Серия | Ошибок | dropped_client_limit | Виды |", "|---|---:|---:|---|"]
    for s in all_series:
        kinds = ", ".join(f"{k}: {v}" for k, v in sorted(s["kinds"].items())) or "—"
        md.append(f"| {s['label']} | {s['tot']['errors']} | {s['tot']['dropped']} | {kinds} |")
    return md


def pairs(off, on):
    md = ["", "## Парное сравнение hot/on − hot/off (одинаковый горячий набор и последовательность запросов)", ""]
    h_off = {r["params"].get("hot_set_sha256") for r in off["reps"]}
    h_on = {r["params"].get("hot_set_sha256") for r in on["reps"]}
    same = len(h_off | h_on) == 1 and None not in h_off
    p = on["reps"][0]["params"]
    md.append(f"Горячий набор: {p.get('hot_ids')} id {p.get('hot_id_range')}, {p.get('hot_percent')}% GET, seed {p.get('hot_seed')}; "
              f"sha256 набора {'совпадает во всех прогонах' if same else 'РАЗЛИЧАЕТСЯ: ' + ', '.join(sorted(str(x) for x in h_off | h_on))}.")
    md += ["", "| Пара | get p95 off → on, мс | get p99 off → on, мс | READS p99 off → on | PG карточек/с off → on | xact/с off → on | CPU API off → on | CPU PG off → on | hit rate on |",
           "|---|---|---|---|---|---|---|---|---:|"]
    by_on = {r["name"]: r for r in on["reps"]}

    def arrow(a, b, fmt="{:.2f}"):
        if a is None or b is None:
            return "—"
        rel = f" ({(b - a) / a * 100:+.0f}%)" if a else ""
        return f"{fmt.format(a)} → {fmt.format(b)}{rel}"
    for a in off["reps"]:
        b = by_on.get(a["name"])
        if not b:
            continue
        md.append(f"| {a['name']} | {arrow(a['get'].get('p95_ms'), b['get'].get('p95_ms'))} | {arrow(a['get'].get('p99_ms'), b['get'].get('p99_ms'))} | "
                  f"{arrow(a['reads'].get('p99_ms'), b['reads'].get('p99_ms'))} | {arrow(a['pg_card_reads_s'], b['pg_card_reads_s'], '{:.1f}')} | "
                  f"{arrow(a['xact_s'], b['xact_s'], '{:.1f}')} | {arrow(a['cpu_api'], b['cpu_api'], '{:.0f}')} | {arrow(a['cpu_pg'], b['cpu_pg'], '{:.0f}')} | "
                  f"{f(b['hit_rate'], '{:.4f}')} |")
    md.append(f"| объединённо | {arrow(pool_q(off, 'get', 'p95_ms'), pool_q(on, 'get', 'p95_ms'))} | {arrow(pool_q(off, 'get', 'p99_ms'), pool_q(on, 'get', 'p99_ms'))} | "
              f"{arrow(pool_q(off, 'READS', 'p99_ms'), pool_q(on, 'READS', 'p99_ms'))} | {arrow(off['pg_card_reads_s'], on['pg_card_reads_s'], '{:.1f}')} | "
              f"{arrow(mean([r['xact_s'] for r in off['reps']]), mean([r['xact_s'] for r in on['reps']]), '{:.1f}')} | "
              f"{arrow(mean([r['cpu_api'] for r in off['reps']]), mean([r['cpu_api'] for r in on['reps']]), '{:.0f}')} | "
              f"{arrow(mean([r['cpu_pg'] for r in off['reps']]), mean([r['cpu_pg'] for r in on['reps']]), '{:.0f}')} | {f(on['hit_rate'], '{:.4f}')} |")
    return md


def profile_check(base, uni):
    keys = ("read_rate_per_sec", "write_rate_per_sec", "measured_duration", "warmup", "rng_seed", "max_product_id", "hidden_percent_in_seed", "max_inflight")
    pb, pu = base["reps"][0]["params"], uni["reps"][0]["params"]
    diff = [f"{k}: {pb.get(k)} vs {pu.get(k)}" for k in keys if pb.get(k) != pu.get(k)]
    if pu.get("hot_ids"):
        diff.append(f"hot_ids: — vs {pu.get('hot_ids')}")
    return ["", "Профиль baseline и uniform " + ("совпадает (" + ", ".join(keys) + ")." if not diff else "РАЗЛИЧАЕТСЯ: " + "; ".join(diff))]


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--baseline", default="bench/results/sis4/baseline")
    ap.add_argument("--root", default="bench/results/sis4/redis")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    found = []
    for label, d in (("baseline", a.baseline), ("uniform (кэш)", os.path.join(a.root, "uniform")),
                     ("hot/off", os.path.join(a.root, "hot", "off")), ("hot/on", os.path.join(a.root, "hot", "on"))):
        s = series(label, d) if os.path.isdir(d) else None
        if s:
            found.append(s)
    if not found:
        sys.exit(f"нет серий: ни {a.baseline}, ни {a.root}/{{uniform,hot/off,hot/on}} не содержат repeat-*/summary.json")
    md = ["# Redis cache-aside: сравнение серий (сгенерировано bench/sis4/redis-compare.py)", "",
          "Серии: " + "; ".join(f"{s['label']} — `{s['dir']}`" for s in found) + ".",
          "Сравнимы: baseline ↔ uniform (тот же профиль; без кэша и с кэшем) и hot/off ↔ hot/on (парные прогоны). "
          "Hot-профиль с baseline напрямую не сравнивается: распределение id другое."]
    by = {s["label"]: s for s in found}
    if "baseline" in by and "uniform (кэш)" in by:
        md += profile_check(by["baseline"], by["uniform (кэш)"])
    if len(found) == 1:
        md += ["", "Серий с Redis пока нет — выведен только базовый замер."]
    md += [""] + overview(found) + per_repeat(found) + errors(found)
    if "hot/off" in by and "hot/on" in by:
        md += pairs(by["hot/off"], by["hot/on"])
    text = "\n".join(md) + "\n"
    print(text, end="")
    out = a.out
    if out is None and any(s["label"] != "baseline" for s in found):
        out = os.path.join(a.root, "compare.md")
    if out:
        if os.path.abspath(out).startswith(os.path.abspath(a.baseline) + os.sep):
            sys.exit("--out внутри базового каталога — отказ (baseline не изменяется)")
        with open(out, "w") as fh:
            fh.write(text)
        print(f"\n(записано в {out})", file=sys.stderr)


if __name__ == "__main__":
    main()
