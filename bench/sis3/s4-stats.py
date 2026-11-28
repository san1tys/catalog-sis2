#!/usr/bin/env python3
"""SIS #3, S4: обработка результатов повтора и сводка двух режимов.

  s4-stats.py repeat DIR   — по сэмплерам и summary.json повтора пишет lag-summary.json и routing.json
  s4-stats.py summary ROOT — сводит ROOT/{primary,replica}/repeat-N в ROOT/summary.csv и ROOT/summary.md
Запуск: python3 -I (только стандартная библиотека).
"""
import csv, json, math, os, sys, glob, calendar, time

def epoch(s):
    return calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%SZ"))

def rows(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return [r for r in csv.DictReader(f) if (r.get("ts_epoch") or "").isdigit()]

def pct(v, q):
    if not v:
        return None
    v = sorted(v); k = (len(v) - 1) * q
    lo, hi = int(math.floor(k)), int(math.ceil(k))
    return v[lo] + (v[hi] - v[lo]) * (k - lo)

def st(v):
    if not v:
        return {"n": 0}
    return {"n": len(v), "mean": round(sum(v) / len(v), 4), "p50": round(pct(v, .5), 4), "p95": round(pct(v, .95), 4),
            "p99": round(pct(v, .99), 4), "max": round(max(v), 4)}

def fl(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None

def window(d):
    p = json.load(open(os.path.join(d, "params.json")))
    end = epoch(p["finished_utc"])
    return end - p["measured_seconds_actual"], end

def dbstat(d, node):
    out = {}
    for tag in ("before", "after"):
        r = list(csv.DictReader(open(os.path.join(d, f"dbstats-{node}-{tag}.csv"))))
        out[tag] = {k: int(v) for k, v in r[0].items() if k != "datname"} if r else {}
    return {k: out["after"].get(k, 0) - out["before"].get(k, 0) for k in out["after"]}

def repeat(d):
    lo, hi = window(d)
    inwin = lambda r: lo <= int(r["ts_epoch"]) <= hi
    res = {"window_epoch": [lo, hi]}
    lp = [r for r in rows(os.path.join(d, "lag-primary.csv")) if inwin(r)]
    res["primary_view"] = {
        "samples": len(lp), "state_not_streaming": sum(1 for r in lp if r["state"] != "streaming"),
        "bytes_behind": st([fl(r["bytes_behind"]) for r in lp if fl(r["bytes_behind"]) is not None]),
        "write_lag_s": st([fl(r["write_lag_s"]) for r in lp if fl(r["write_lag_s"]) is not None]),
        "flush_lag_s": st([fl(r["flush_lag_s"]) for r in lp if fl(r["flush_lag_s"]) is not None]),
        "replay_lag_s": st([fl(r["replay_lag_s"]) for r in lp if fl(r["replay_lag_s"]) is not None]),
    }
    lr = [r for r in rows(os.path.join(d, "lag-replica.csv")) if inwin(r)]
    res["replica_view"] = {
        "samples": len(lr),
        "replay_delay_s": st([fl(r["replay_delay_s"]) for r in lr if fl(r["replay_delay_s"]) is not None]),
        "receive_replay_bytes": st([fl(r["receive_replay_bytes"]) for r in lr if fl(r["receive_replay_bytes"]) is not None]),
    }
    # подключения API к узлам по application_name: максимум/среднее за окно
    conns = {}
    for node in ("primary", "replica"):
        by = {}
        for r in rows(os.path.join(d, f"conns-{node}.csv")):
            if inwin(r):
                by.setdefault(r["application_name"], {})[int(r["ts_epoch"])] = int(r["conns"])
        conns[node] = {a: {"max": max(v.values()), "mean": round(sum(v.values()) / len(v), 2)} for a, v in by.items()}
    res["api_connections_by_node"] = conns
    # счётчики pg_stat_database за прогон: что реально выполнялось на каждом узле
    res["db_counters_delta"] = {n: dbstat(d, n) for n in ("primary", "replica")}
    route = None
    try:
        for line in open(os.path.join(d, "server.log")):
            if "route-stats:" in line:
                route = json.loads(line.split("route-stats:", 1)[1].strip())
    except Exception:
        pass
    res["server_route_stats"] = route
    json.dump(res, open(os.path.join(d, "lag-summary.json"), "w"), ensure_ascii=False, indent=2)
    return res

OPS = ["READS", "get", "search", "categories", "WRITES", "ALL"]

def load_repeat(d):
    s = json.load(open(os.path.join(d, "summary.json")))
    secs = s["measured_seconds"]
    ops = {o["operation"]: o for o in s["operations"]}
    lag = json.load(open(os.path.join(d, "lag-summary.json")))
    return secs, ops, lag

def fmt(x, n=2):
    return "—" if x is None else f"{x:.{n}f}"

def summary(root):
    csv_rows, md = [], []
    hdr = ["mode", "repeat", "operation", "requests", "successes", "errors", "errors_non404", "success_rps", "p95_ms", "p99_ms", "p95_success_ms", "p99_success_ms"]
    lag_hdr = ["mode", "repeat", "replay_lag_mean_s", "replay_lag_p95_s", "replay_lag_p99_s", "replay_lag_max_s", "write_lag_p95_s", "flush_lag_p95_s",
               "bytes_behind_mean", "bytes_behind_p95", "bytes_behind_max", "replica_replay_delay_p95_s", "replica_replay_delay_max_s", "not_streaming_samples"]
    lag_rows = []
    for mode in ("primary", "replica"):
        for d in sorted(glob.glob(os.path.join(root, mode, "repeat-*")), key=lambda p: int(p.rsplit("-", 1)[1])):
            r = d.rsplit("-", 1)[1]
            secs, ops, lag = load_repeat(d)
            for name in OPS:
                o = ops.get(name)
                if not o:
                    continue
                n404 = (o.get("error_kinds") or {}).get("http_404", 0)
                csv_rows.append([mode, r, name, o["requests"], o["successes"], o["errors"], o["errors"] - n404, round(o["successes"] / secs, 1),
                                 round(o["p95_ms"], 3), round(o["p99_ms"], 3), round(o["p95_success_only_ms"], 3), round(o["p99_success_only_ms"], 3)])
            pv, rv = lag["primary_view"], lag["replica_view"]
            g = lambda blk, k: blk.get(k, {})
            lag_rows.append([mode, r, g(pv, "replay_lag_s").get("mean"), g(pv, "replay_lag_s").get("p95"), g(pv, "replay_lag_s").get("p99"), g(pv, "replay_lag_s").get("max"),
                             g(pv, "write_lag_s").get("p95"), g(pv, "flush_lag_s").get("p95"),
                             g(pv, "bytes_behind").get("mean"), g(pv, "bytes_behind").get("p95"), g(pv, "bytes_behind").get("max"),
                             g(rv, "replay_delay_s").get("p95"), g(rv, "replay_delay_s").get("max"), pv.get("state_not_streaming")])
    with open(os.path.join(root, "summary.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(hdr); w.writerows(csv_rows)
    with open(os.path.join(root, "lag.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(lag_hdr); w.writerows(lag_rows)
    md.append("### Латентность и успешные RPS по повторам (окно 120 с)\n")
    md.append("| Режим | Повтор | Операция | Запросов | Ошибок (из них не 404) | Успешных RPS | p95 мс | p99 мс |\n|---|---|---|---:|---:|---:|---:|---:|")
    for c in csv_rows:
        md.append(f"| {c[0]} | {c[1]} | {c[2]} | {c[3]} | {c[5]} ({c[6]}) | {c[7]} | {c[8]} | {c[9]} |")
    md.append("\n### Лаг репликации в окне замера\n")
    md.append("| Режим | Повтор | replay_lag mean/p95/p99/max, с | write_lag p95, с | flush_lag p95, с | байт позади mean/p95/max | возраст реплики p95/max, с | сэмплов не streaming |\n|---|---|---|---:|---:|---|---|---:|")
    for l in lag_rows:
        md.append(f"| {l[0]} | {l[1]} | {fmt(l[2],4)} / {fmt(l[3],4)} / {fmt(l[4],4)} / {fmt(l[5],4)} | {fmt(l[6],4)} | {fmt(l[7],4)} | {fmt(l[8],0)} / {fmt(l[9],0)} / {fmt(l[10],0)} | {fmt(l[11],3)} / {fmt(l[12],3)} | {l[13]} |")
    open(os.path.join(root, "summary.md"), "w").write("\n".join(md) + "\n")
    print("\n".join(md))

if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("repeat", "summary"):
        sys.exit(__doc__)
    if sys.argv[1] == "repeat":
        r = repeat(sys.argv[2]); print(json.dumps({k: r[k] for k in ("primary_view", "replica_view")}, ensure_ascii=False)[:600])
    else:
        summary(sys.argv[2])
