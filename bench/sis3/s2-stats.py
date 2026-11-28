#!/usr/bin/env python3
"""SIS #3, S2: обработка результатов повтора и сводка по режимам.

  s2-stats.py repeat DIR   — по сэмплерам и raw.csv повтора пишет sampler-summary.json и timeline.csv
  s2-stats.py summary ROOT — сводит ROOT/{diag-s1,s2a,s2b}/repeat-N в ROOT/summary.csv и ROOT/summary.md
                              (латентность и счётчики берутся из summary.csv, который пишет `loadgen -aggregate`)
Запуск: python3 -I (только стандартная библиотека).
"""
import csv, json, math, os, re, sys, calendar, time, glob

def epoch(s):
    return calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%SZ"))

def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return [r for r in csv.DictReader(f) if r.get("ts_epoch", "").isdigit()]

def pct(v, q):
    if not v:
        return None
    v = sorted(v)
    k = (len(v) - 1) * q
    lo, hi = int(math.floor(k)), int(math.ceil(k))
    return v[lo] + (v[hi] - v[lo]) * (k - lo)

def stat(v):
    if not v:
        return {"n": 0}
    return {"n": len(v), "max": max(v), "mean": round(sum(v) / len(v), 2), "p95": round(pct(v, 0.95), 2), "min": min(v)}

def pearson(x, y):
    n = len(x)
    if n < 3:
        return None
    mx, my = sum(x) / n, sum(y) / n
    sx = math.sqrt(sum((a - mx) ** 2 for a in x)); sy = math.sqrt(sum((b - my) ** 2 for b in y))
    if sx == 0 or sy == 0:
        return None
    return round(sum((a - mx) * (b - my) for a, b in zip(x, y)) / (sx * sy), 3)

def window(d):
    p = json.load(open(os.path.join(d, "params.json")))
    end = epoch(p["finished_utc"])
    start_all = epoch(p["started_utc"])
    mstart = end - p["measured_seconds_actual"]
    return start_all, mstart, end

def series(rows, col, lo, hi):
    return [float(r[col]) for r in rows if lo <= int(r["ts_epoch"]) <= hi]

def cpu_busy(rows):
    out = {}
    prev = None
    for r in rows:
        cur = [int(r[k]) for k in ("cpu_user", "cpu_nice", "cpu_sys", "cpu_idle", "cpu_iowait", "cpu_irq", "cpu_softirq", "cpu_steal")]
        if prev:
            tot = sum(cur) - sum(prev)
            idle = (cur[3] + cur[4]) - (prev[3] + prev[4])
            if tot > 0:
                out[int(r["ts_epoch"])] = 100.0 * (tot - idle) / tot
        prev = cur
    return out

def diag_from_log(path):
    res = {"classes": {}, "sites": {}, "pool": None, "n503": None, "n504": None, "samples": [], "final_line": None}
    if not os.path.exists(path):
        return res
    for line in open(path, errors="replace"):
        line = line.rstrip("\n")
        if line.startswith("diag-sample"):
            res["samples"].append(line)
        if "diag-summary:" in line and line.startswith("final"):
            res["final_line"] = line
            m = re.search(r"n503=(\d+) n504\(deadline/cancel\)=(\d+) classes\{([^}]*)\} sites\{([^}]*)\}", line)
            if m:
                res["n503"], res["n504"] = int(m.group(1)), int(m.group(2))
                res["classes"] = dict((k, int(v)) for k, v in (kv.rsplit("=", 1) for kv in m.group(3).split() if "=" in kv))
                res["sites"] = dict((k, int(v)) for k, v in (kv.rsplit("=", 1) for kv in m.group(4).split() if "=" in kv))
            m = re.search(r"pool\{([^}]*)\}", line)
            if m:
                res["pool"] = dict((k, v) for k, v in (kv.split("=", 1) for kv in m.group(1).split() if "=" in kv))
    return res

def repeat(d):
    start_all, mstart, end = window(d)
    lo, hi = int(mstart), int(end)
    tcp_api, tcp_db, tcp_pb = (read_csv(os.path.join(d, n)) for n in ("tcp-api.csv", "tcp-db.csv", "tcp-pgbouncer.csv"))
    pgc = read_csv(os.path.join(d, "pgconn.csv"))
    pools = read_csv(os.path.join(d, "pgbouncer-pools.csv"))
    cpu = cpu_busy(tcp_api)
    out = {
        "window_utc_epoch": {"load_start": start_all, "measure_start": round(mstart, 1), "end": end},
        "measured_window_stats": {
            "time_wait_api_ns": stat(series(tcp_api, "time_wait", lo, hi)),
            "established_api_ns": stat(series(tcp_api, "established", lo, hi)),
            "time_wait_db_ns": stat(series(tcp_db, "time_wait", lo, hi)),
            "established_db_ns": stat(series(tcp_db, "established", lo, hi)),
            "pg_conns_datname_catalog": stat(series(pgc, "pg_conns", lo, hi)),
            "pg_conns_active": stat(series(pgc, "active", lo, hi)),
            "vm_cpu_busy_pct": stat([v for t, v in cpu.items() if lo <= t <= hi]),
        },
        "diag": diag_from_log(os.path.join(d, "server.log")),
    }
    if tcp_pb:
        out["measured_window_stats"]["time_wait_pgbouncer_ns"] = stat(series(tcp_pb, "time_wait", lo, hi))
        out["measured_window_stats"]["established_pgbouncer_ns"] = stat(series(tcp_pb, "established", lo, hi))
    if pools:
        for c in ("cl_active", "cl_waiting", "sv_active", "sv_idle", "sv_used", "maxwait"):
            out["measured_window_stats"]["pgbouncer_" + c] = stat(series(pools, c, lo, hi))
    # поминутная картина: 503/504 по секундам окна и сэмплеры
    nsec = int(math.ceil(end - mstart))
    cnt = [{"req": 0, "e503": 0, "e504": 0, "e_other": 0} for _ in range(nsec + 1)]
    with open(os.path.join(d, "raw.csv"), newline="") as f:
        for r in csv.DictReader(f):
            s = int(int(r["offset_ns"]) / 1e9)
            if 0 <= s <= nsec:
                c = cnt[s]; c["req"] += 1
                st = r["http_status"]
                if st == "503": c["e503"] += 1
                elif st == "504": c["e504"] += 1
                elif r["error_kind"] and st != "404": c["e_other"] += 1
    def at(rows, col, t):
        for r in rows:
            if int(r["ts_epoch"]) == t:
                return float(r[col])
        return None
    idx = lambda rows: {int(r["ts_epoch"]): r for r in rows}
    ia, idb, ip = idx(tcp_api), idx(tcp_db), idx(pgc)
    tl = []
    for s in range(nsec):
        t = int(mstart) + s
        tl.append({"sec": s, **cnt[s],
                   "tw_api": ia.get(t, {}).get("time_wait"), "tw_db": idb.get(t, {}).get("time_wait"),
                   "pg_conns": ip.get(t, {}).get("pg_conns"), "cpu_busy": None if t not in cpu else round(cpu[t], 1)})
    with open(os.path.join(d, "timeline.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(tl[0].keys())); w.writeheader(); w.writerows(tl)
    def col(k):
        ok = [r for r in tl if r[k] is not None and r["e503"] is not None]
        return [float(r["e503"]) for r in ok], [float(r[k]) for r in ok]
    def bins(k, n=5):
        xs, ys = [], []
        for i in range(0, len(tl) - n + 1, n):
            ch = tl[i:i + n]
            if any(r[k] is None for r in ch): continue
            xs.append(sum(r["e503"] for r in ch)); ys.append(max(float(r[k]) for r in ch))
        return xs, ys
    corr = {}
    for k in ("tw_api", "tw_db", "pg_conns", "cpu_busy"):
        corr["pearson_503_per_s_vs_" + k] = pearson(*col(k))
        corr["pearson_503_per_5s_vs_max_" + k] = pearson(*bins(k))
    out["correlation"] = corr
    out["seconds_with_503"] = sum(1 for r in tl if r["e503"] > 0)
    out["seconds_total"] = len(tl)
    json.dump(out, open(os.path.join(d, "sampler-summary.json"), "w"), ensure_ascii=False, indent=1)
    m = out["measured_window_stats"]
    print("sampler: TW(api) max=%s mean=%s | pg_conns max=%s mean=%s p95=%s | cpu mean=%s%% | 503 в %d из %d с | diag n503=%s classes=%s" % (
        m["time_wait_api_ns"].get("max"), m["time_wait_api_ns"].get("mean"), m["pg_conns_datname_catalog"].get("max"), m["pg_conns_datname_catalog"].get("mean"),
        m["pg_conns_datname_catalog"].get("p95"), m["vm_cpu_busy_pct"].get("mean"), out["seconds_with_503"], out["seconds_total"], out["diag"]["n503"], out["diag"]["classes"]))

MODES = [("diag-s1", "S1-diag (без пула)"), ("s2a", "S2a (pgxpool -> PostgreSQL)"), ("s2b", "S2b (pgxpool -> PgBouncer)")]

def num(x, nd=2):
    return "" if x is None else ("%.*f" % (nd, x))

def summary(root):
    rows, md = [], []
    for sub, label in MODES:
        mdir = os.path.join(root, sub)
        if not os.path.isdir(mdir):
            continue
        agg = os.path.join(mdir, "summary.csv")
        if not os.path.exists(agg):
            continue
        ops = {}
        for r in csv.DictReader(open(agg)):
            ops[(r["repeat"], r["operation"])] = r
        reps = sorted({k[0] for k in ops if k[0] != "all"}, key=int) + ["all"]
        for rep in reps:
            a, s = ops[(rep, "ALL")], ops.get((rep, "search"))
            ek = json.loads(a["error_kinds"] or "{}")
            req, ok = int(a["requests"]), int(a["successes"])
            secs = req / float(a["rps"])
            n503, n504 = ek.get("http_503", 0), ek.get("http_504", 0)
            other = sum(v for k, v in ek.items() if k not in ("http_503", "http_504", "http_404"))
            ds = [os.path.join(mdir, "repeat-%s" % rep)] if rep != "all" else sorted(glob.glob(os.path.join(mdir, "repeat-*")))
            pg, tw, twdb, cpu, pgb = [], [], [], [], {}
            classes = {}
            sites = {}
            n503d = 0
            for d in ds:
                _, mstart, end = window(d); lo, hi = int(mstart), int(end)
                pg += series(read_csv(os.path.join(d, "pgconn.csv")), "pg_conns", lo, hi)
                tapi = read_csv(os.path.join(d, "tcp-api.csv"))
                tw += series(tapi, "time_wait", lo, hi)
                twdb += series(read_csv(os.path.join(d, "tcp-db.csv")), "time_wait", lo, hi)
                cpu += [v for t, v in cpu_busy(tapi).items() if lo <= t <= hi]
                for c in ("cl_waiting", "sv_active", "maxwait"):
                    pgb.setdefault(c, []).extend(series(read_csv(os.path.join(d, "pgbouncer-pools.csv")), c, lo, hi))
                sj = os.path.join(d, "sampler-summary.json")
                if os.path.exists(sj):
                    dg = json.load(open(sj))["diag"]
                    for k, v in dg["classes"].items(): classes[k] = classes.get(k, 0) + v
                    for k, v in dg["sites"].items(): sites[k] = sites.get(k, 0) + v
            row = {
                "mode": sub, "repeat": rep, "requests": req, "successes": ok,
                "rps_all": float(a["rps"]), "rps_success": round(ok / secs, 2),
                "p95_all_ms": a["p95_ms"], "p99_all_ms": a["p99_ms"], "p95_ok_ms": a["p95_success_only_ms"], "p99_ok_ms": a["p99_success_only_ms"],
                "search_p95_all_ms": s["p95_ms"] if s else "", "search_p99_all_ms": s["p99_ms"] if s else "",
                "search_p95_ok_ms": s["p95_success_only_ms"] if s else "", "search_p99_ok_ms": s["p99_success_only_ms"] if s else "",
                "n503": n503, "pct503": round(100.0 * n503 / req, 3), "n504": n504, "pct504": round(100.0 * n504 / req, 3), "other_errors": other,
                "pg_conns_max": max(pg) if pg else "", "pg_conns_mean": round(sum(pg) / len(pg), 2) if pg else "", "pg_conns_p95": round(pct(pg, .95), 1) if pg else "",
                "tw_api_max": max(tw) if tw else "", "tw_api_mean": round(sum(tw) / len(tw), 1) if tw else "",
                "tw_db_max": max(twdb) if twdb else "", "tw_db_mean": round(sum(twdb) / len(twdb), 1) if twdb else "",
                "vm_cpu_busy_mean_pct": round(sum(cpu) / len(cpu), 1) if cpu else "",
                "pgbouncer_max_cl_waiting": max(pgb["cl_waiting"]) if pgb.get("cl_waiting") else "",
                "pgbouncer_max_sv_active": max(pgb["sv_active"]) if pgb.get("sv_active") else "",
                "pgbouncer_max_maxwait_s": max(pgb["maxwait"]) if pgb.get("maxwait") else "",
                "diag_classes": json.dumps(classes, ensure_ascii=False), "diag_sites": json.dumps(sites, ensure_ascii=False),
            }
            rows.append(row)
    if not rows:
        print("нет данных"); return
    with open(os.path.join(root, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys())); w.writeheader(); w.writerows(rows)
    md.append("| Режим | Повтор | Запросов | RPS все | RPS успешные | p95 ALL все/ок, мс | p99 ALL все/ок, мс | p95 search все/ок | p99 search все/ок | 503 | 504 | прочие ошибки | PG-соед. max/mean/p95 | TW(API) max/mean | TW(DB) max/mean | CPU VM, % |")
    md.append("|---|---|---:|---:|---:|---|---|---|---|---|---|---:|---|---|---|---:|")
    for r in rows:
        md.append("| %s | %s | %d | %.1f | %.1f | %.0f / %.0f | %.0f / %.0f | %.0f / %.0f | %.0f / %.0f | %d (%.2f %%) | %d (%.3f %%) | %d | %s / %s / %s | %s / %s | %s / %s | %s |" % (
            r["mode"], r["repeat"], r["requests"], r["rps_all"], r["rps_success"],
            float(r["p95_all_ms"]), float(r["p95_ok_ms"]), float(r["p99_all_ms"]), float(r["p99_ok_ms"]),
            float(r["search_p95_all_ms"] or 0), float(r["search_p95_ok_ms"] or 0), float(r["search_p99_all_ms"] or 0), float(r["search_p99_ok_ms"] or 0),
            r["n503"], r["pct503"], r["n504"], r["pct504"], r["other_errors"],
            r["pg_conns_max"], r["pg_conns_mean"], r["pg_conns_p95"], r["tw_api_max"], r["tw_api_mean"], r["tw_db_max"], r["tw_db_mean"], r["vm_cpu_busy_mean_pct"]))
    open(os.path.join(root, "summary.md"), "w").write("\n".join(md) + "\n")
    print("\n".join(md))

if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "repeat":
        repeat(sys.argv[2])
    elif len(sys.argv) == 3 and sys.argv[1] == "summary":
        summary(sys.argv[2])
    else:
        print(__doc__); sys.exit(2)
