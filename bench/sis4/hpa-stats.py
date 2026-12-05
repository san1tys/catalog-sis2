#!/usr/bin/env python3
"""SIS #4, HPA: разбор одного прогона bench/sis4/run-hpa.sh (только чтение входных файлов каталога).

Вход: params.json (measure_start_unix_ms, stages), raw.csv или raw.csv.gz (loadgen -stages: столбец stage),
pods.jsonl, cgroup.csv, pg.csv, lag.csv, host.csv, events.csv.
Выход (в тот же каталог):
  stages.csv / stages.json — по ступеням: заданный и успешный темп, задержки, ошибки по типам, число pod, CPU (ядра)
                             pod API / узла / PostgreSQL / Redis / Kafka / relay / consumer / loadgen, троттлинг API,
                             PostgreSQL (xact/с, соединения, ожидания, blks), outbox и lag, load average хоста;
  timeline.csv             — интервалы по 5 с от начала прогрева до конца наблюдения (то же, кратко);
  scale-events.csv         — моменты изменения числа pod (spec/ready Deployment, desired/current HPA);
  stages.md                — таблицы (печатаются в stdout).
Задержки: по всем отправленным запросам, кроме dropped_client_limit (у них нет ответа и latency 0), — с ошибками и
таймаутами (latency таймаута ≈ таймаут клиента); отдельно p99 только успешных. «Успешные RPS» — ответы без ошибки
(2xx/3xx) за длительность ступени. CPU — по cgroup v2 (usage_usec) на узле kind; 1,0 = одно ядро.
Окна ступеней — по часам узла (loadgen, cgroup, PostgreSQL); pods.jsonl и host.csv пишутся по часам хоста
(расхождение часов см. stand.txt, строка clock).
"""
import csv
import gzip
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

ROLES = ["catalog-api", "postgres", "redis", "kafka", "outbox-relay", "cache-invalidator", "catalog-toolbox"]
ROLE_SHORT = {"catalog-api": "api", "postgres": "pg", "redis": "redis", "kafka": "kafka", "outbox-relay": "relay",
              "cache-invalidator": "consumer", "catalog-toolbox": "loadgen"}
READS = {"get", "search", "categories"}
WRITES = {"create", "update", "hide"}


def q(vals, p):
    if not vals:
        return None
    i = max(int(math.ceil(p * len(vals))) - 1, 0)
    return vals[i]


def mean(v):
    v = [x for x in v if x is not None]
    return sum(v) / len(v) if v else None


def mx(v):
    v = [x for x in v if x is not None]
    return max(v) if v else None


def err_class(kind, status):
    if kind == "":
        return None
    if kind == "dropped_client_limit":
        return "dropped"
    if kind in ("client_timeout", "transport"):
        return kind
    if kind.startswith("http_"):
        code = int(kind[5:])
        if code >= 500:
            return "5xx"
        if code == 404:
            return "404"
        if code == 429:
            return "429"
        return "4xx_other"
    return "other"


ERR_COLS = ["5xx", "client_timeout", "transport", "dropped", "404", "429", "4xx_other", "other"]


def open_raw(d):
    if (d / "raw.csv").exists():
        return open(d / "raw.csv", newline="")
    return gzip.open(d / "raw.csv.gz", "rt", newline="")


def load(d):
    params = json.loads((d / "params.json").read_text())
    t0 = params["measure_start_unix_ms"]
    stages = params["stages"]
    win = [(s["stage"], t0 + s["start_offset_s"] * 1000, t0 + (s["start_offset_s"] + s["duration_s"]) * 1000) for s in stages]
    reqs = []  # (abs_ms, stage, op, errclass, latency_ms)
    with open_raw(d) as f:
        for r in csv.DictReader(f):
            reqs.append((t0 + int(r["offset_ns"]) / 1e6, int(r["stage"]), r["operation"], err_class(r["error_kind"], r["http_status"]), int(r["latency_ns"]) / 1e6))
    pods = []
    uid_role = {}
    if (d / "pods.jsonl").exists():
        for line in (d / "pods.jsonl").read_text().splitlines():
            try:
                o = json.loads(line)
            except json.JSONDecodeError:
                continue
            pods.append(o)
            for u, name in (o.get("uids") or {}).items():
                uid_role[u] = name
    cg = defaultdict(dict)  # ts -> key -> (usage, nr_throttled, throttled)
    if (d / "cgroup.csv").exists():
        with open(d / "cgroup.csv") as f:
            for r in csv.DictReader(f):
                try:
                    cg[int(r["ts_ms"])][r["key"]] = (int(r["usage_usec"]), int(r["nr_throttled"]), int(r["throttled_usec"]))
                except (ValueError, TypeError):
                    continue
    pg = []
    if (d / "pg.csv").exists():
        with open(d / "pg.csv") as f:
            for r in csv.DictReader(f):
                try:
                    pg.append({k: (r[k] if k == "waits" else int(r[k])) for k in r})
                except (ValueError, TypeError):
                    continue
    lag = []
    if (d / "lag.csv").exists():
        with open(d / "lag.csv") as f:
            for r in csv.DictReader(f):
                if r.get("lag") not in ("", None) and not r.get("error"):
                    lag.append((int(r["ts_ms"]), int(r["lag"])))
    host = []
    if (d / "host.csv").exists():
        with open(d / "host.csv") as f:
            for r in csv.DictReader(f):
                try:
                    host.append((int(r["ts_ms"]), float(r["load1"]), float(r["host_cpu_pct_sum"])))
                except (ValueError, TypeError):
                    continue
    events = {}
    if (d / "events.csv").exists():
        with open(d / "events.csv") as f:
            for r in csv.DictReader(f):
                events.setdefault(r["event"], int(r["ts_ms"]))
    return params, t0, win, reqs, pods, uid_role, cg, pg, lag, host, events


def cpu_intervals(cg, uid_role):
    """Интервалы между соседними замерами cgroup: (t_start, t_end, {role: cores}, {role: throttled_ms_per_s}, api_pods)."""
    ts = sorted(cg)
    out = []
    for a, b in zip(ts, ts[1:]):
        dt_us = (b - a) * 1000
        if dt_us <= 0:
            continue
        cores = defaultdict(float)
        thr = defaultdict(float)
        api_pods = 0
        for key, (u1, _, th1) in cg[b].items():
            if key not in cg[a]:
                continue
            u0, _, th0 = cg[a][key]
            if key == "node":
                role = "node"
            else:
                role = uid_role.get(key, "other")
                if role not in ROLES:
                    role = "other"
            c = max(u1 - u0, 0) / dt_us
            cores[role] += c
            thr[role] += max(th1 - th0, 0) / dt_us * 1000  # мс троттлинга за секунду
            if role == "catalog-api":
                api_pods += 1
        out.append((a, b, dict(cores), dict(thr), api_pods))
    return out


def window_cpu(iv, a, b):
    sel = [x for x in iv if x[0] >= a and x[1] <= b]
    res = {}
    for role in ROLES + ["node", "other"]:
        vals = [x[2].get(role, 0.0) for x in sel]
        res[role] = (mean(vals), mx(vals))
    res["api_throttled_ms_s"] = mean([x[3].get("catalog-api", 0.0) for x in sel])
    res["n"] = len(sel)
    return res


def rate(series, a, b, key):
    """Средняя скорость счётчика key в окне [a, b] по первому и последнему замеру внутри окна."""
    s = [x for x in series if a <= x["ts_ms"] <= b]
    if len(s) < 2:
        return None
    dt = (s[-1]["ts_ms"] - s[0]["ts_ms"]) / 1000
    return (s[-1][key] - s[0][key]) / dt if dt > 0 else None


def fmt(v, nd=1):
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:.{nd}f}"
    return str(v)


def stage_rows(params, t0, win, reqs, pods, iv, pg, lag, host):
    by = defaultdict(list)
    for r in reqs:
        by[r[1]].append(r)
    res = []
    for (st, a, b), sp in zip(win, params["stages"]):
        dur = (b - a) / 1000
        rr = by[st]
        row = {"stage": st, "start_s": sp["start_offset_s"], "duration_s": dur, "target_read_rps": sp["read_rate_per_sec"],
               "target_write_rps": sp["write_rate_per_sec"]}
        for name, ops in (("read", READS), ("write", WRITES)):
            sel = [x for x in rr if x[2] in ops]
            sent = [x for x in sel if x[3] != "dropped"]
            ok = [x for x in sel if x[3] is None]
            lat = sorted(x[4] for x in sent)
            lat_ok = sorted(x[4] for x in ok)
            row[f"{name}_scheduled"] = len(sel)
            row[f"{name}_ok_rps"] = len(ok) / dur
            row[f"{name}_ok_share"] = len(ok) / len(sel) if sel else None
            row[f"{name}_p50_ms"], row[f"{name}_p95_ms"], row[f"{name}_p99_ms"] = q(lat, .5), q(lat, .95), q(lat, .99)
            row[f"{name}_p99_ok_ms"] = q(lat_ok, .99)
        errs = defaultdict(int)
        for x in rr:
            if x[3]:
                errs[x[3]] += 1
        row["errors_total"] = sum(errs.values())
        for c in ERR_COLS:
            row[f"err_{c}"] = errs.get(c, 0)
        row["ok_total_rps"] = row["read_ok_rps"] + row["write_ok_rps"]
        # pod: по замерам pods.jsonl внутри ступени.
        ps = [p for p in pods if a <= p["ts_ms"] < b and p.get("deploy")]
        ready = [p["deploy"]["ready"] for p in ps]
        row["pods_ready_min"], row["pods_ready_max"], row["pods_ready_mean"] = (min(ready) if ready else None), mx(ready), mean(ready)
        row["pods_ready_end"] = ready[-1] if ready else None
        # Флапы readiness: сколько раз менялось число Ready pod, и доля замеров, где готовых pod не было (Service без endpoints).
        row["pods_ready_changes"] = sum(1 for x, y in zip(ready, ready[1:]) if x != y)
        row["pods_zero_ready_share"] = (sum(1 for x in ready if x == 0) / len(ready)) if ready else None
        hp = [p["hpa"] for p in ps if p.get("hpa")]
        row["hpa_desired_max"] = mx([h.get("desired") for h in hp])
        row["hpa_cpu_util_mean"] = mean([h.get("cpu_util") for h in hp])
        row["hpa_cpu_util_max"] = mx([h.get("cpu_util") for h in hp])
        c = window_cpu(iv, a, b)
        for role in ROLES + ["node", "other"]:
            short = ROLE_SHORT.get(role, role)
            row[f"cpu_{short}_mean"], row[f"cpu_{short}_max"] = c[role]
        row["cpu_api_per_ready_pod"] = (c["catalog-api"][0] / row["pods_ready_mean"]) if c["catalog-api"][0] is not None and row["pods_ready_mean"] else None
        row["api_throttled_ms_per_s"] = c["api_throttled_ms_s"]
        row["pg_xact_per_s"] = rate(pg, a, b, "xact_commit")
        row["pg_rollback_per_s"] = rate(pg, a, b, "xact_rollback")
        row["pg_blks_read_per_s"] = rate(pg, a, b, "blks_read")
        hit = rate(pg, a, b, "blks_hit")
        row["pg_blks_hit_per_s"] = hit
        row["pg_hit_ratio"] = (hit / (hit + row["pg_blks_read_per_s"])) if hit is not None and (hit + (row["pg_blks_read_per_s"] or 0)) > 0 else None
        pw = [x for x in pg if a <= x["ts_ms"] < b]
        for k in ("conns", "active", "active_nowait", "active_waiting", "idle_tx"):
            row[f"pg_{k}_mean"], row[f"pg_{k}_max"] = mean([x[k] for x in pw]), mx([x[k] for x in pw])
        wc = defaultdict(int)
        for x in pw:
            for part in filter(None, x["waits"].split(";")):
                w, n = part.rsplit("=", 1)
                wc[w] += int(n)
        row["pg_top_waits"] = ";".join(f"{w}={n / len(pw):.2f}" for w, n in sorted(wc.items(), key=lambda kv: -kv[1])[:4]) if pw else ""
        row["outbox_pending_max"] = mx([x["outbox_pending"] for x in pw])
        row["outbox_pending_end"] = pw[-1]["outbox_pending"] if pw else None
        lw = [x[1] for x in lag if a <= x[0] < b]
        row["lag_max"], row["lag_end"] = mx(lw), (lw[-1] if lw else None)
        hw = [x for x in host if a <= x[0] < b]
        row["host_load1_mean"], row["host_load1_max"] = mean([x[1] for x in hw]), mx([x[1] for x in hw])
        row["host_cpu_pct_mean"] = mean([x[2] for x in hw])
        res.append(row)
    return res


def timeline(params, t0, win, reqs, pods, iv, pg, lag, host, events, step=5000):
    a0 = min([events.get("load_start", t0)] + [p["ts_ms"] for p in pods[:1]])
    end = max([events.get("tail_end", win[-1][2])] + [p["ts_ms"] for p in pods[-1:]])
    stage_of = lambda t: next((s for s, a, b in win if a <= t < b), 0)
    target = {s["stage"]: (s["read_rate_per_sec"], s["write_rate_per_sec"]) for s in params["stages"]}
    bins = defaultdict(list)
    for r in reqs:
        bins[int((r[0] - a0) // step)].append(r)
    out = []
    t = a0
    while t < end:
        b = t + step
        rr = bins[int((t - a0) // step)]
        ok = [x for x in rr if x[3] is None]
        sent = sorted(x[4] for x in rr if x[3] != "dropped")
        ps = [p for p in pods if t <= p["ts_ms"] < b and p.get("deploy")]
        hp = [p["hpa"] for p in ps if p.get("hpa")]
        c = window_cpu(iv, t, b)
        pw = [x for x in pg if t <= x["ts_ms"] < b]
        st = stage_of(t)
        out.append({
            "t_s": round((t - t0) / 1000, 1), "stage": st,
            "target_rps": (sum(target[st]) if st else ""),
            "ok_rps": len(ok) / (step / 1000), "errors": len(rr) - len(ok),
            "p99_ms": q(sent, .99),
            "deploy_spec": ps[-1]["deploy"]["spec"] if ps else None, "pods_ready": ps[-1]["deploy"]["ready"] if ps else None,
            "hpa_desired": hp[-1].get("desired") if hp else None, "hpa_cpu_util": hp[-1].get("cpu_util") if hp else None,
            "cpu_api": c["catalog-api"][0], "cpu_node": c["node"][0], "cpu_pg": c["postgres"][0], "cpu_loadgen": c["catalog-toolbox"][0],
            "api_throttled_ms_per_s": c["api_throttled_ms_s"],
            "pg_xact_per_s": rate(pg, t - 2000, b, "xact_commit"),
            "pg_active_max": mx([x["active"] for x in pw]),
            "outbox_pending": pw[-1]["outbox_pending"] if pw else None,
            "lag": next((x[1] for x in reversed(lag) if t <= x[0] < b), None),
            "host_load1": next((x[1] for x in reversed(host) if t <= x[0] < b), None),
        })
        t = b
    return out


def scale_events(pods, t0):
    out = []
    prev = None
    for p in pods:
        dp = p.get("deploy") or {}
        h = p.get("hpa") or {}
        cur = (dp.get("spec"), dp.get("ready"), h.get("desired"), h.get("current"))
        if cur != prev:
            out.append({"t_s": round((p["ts_ms"] - t0) / 1000, 1), "ts_ms": p["ts_ms"], "deploy_spec": cur[0], "pods_ready": cur[1],
                        "hpa_desired": cur[2], "hpa_current": cur[3], "hpa_cpu_util": h.get("cpu_util"),
                        "api_pods": " ".join(sorted(x["name"][-5:] + ("" if x["ready"] else "(nr)") for x in p.get("api", [])))})
            prev = cur
    return out


def compact_events(sev):
    """Только изменения spec Deployment и desired/current HPA (флапы Ready — в scale-events.csv и в столбце «Смен Ready»)."""
    out, prev = [], None
    for e in sev:
        key = (e["deploy_spec"], e["hpa_desired"], e["hpa_current"])
        if key != prev:
            out.append(e)
            prev = key
    return out


def write_csv(path, rows):
    if not rows:
        return
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        for r in rows:
            w.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in r.items()})


def md(d, params, rows, sev):
    L = [f"# {d.name}: ступени (сгенерировано bench/sis4/hpa-stats.py)", ""]
    L.append("| Ступень | Задано чт/зап, /с | Успешно чт/зап, /с | Доля успешных чтений | Чтения p50/p95/p99, мс | Записи p95/p99, мс | Ошибки: 5xx / таймаут / transport / dropped / 404 | Pod ready (min–max) | Смен Ready / доля замеров без Ready | HPA CPU %, ср/max |")
    L.append("|---|---|---|---:|---|---|---|---|---|---|")
    for r in rows:
        L.append(f"| {r['stage']} | {r['target_read_rps']:.0f} / {r['target_write_rps']:.0f} | {r['read_ok_rps']:.1f} / {r['write_ok_rps']:.1f} | "
                 f"{fmt((r['read_ok_share'] or 0) * 100, 2)} % | {fmt(r['read_p50_ms'], 2)} / {fmt(r['read_p95_ms'], 2)} / {fmt(r['read_p99_ms'], 2)} | "
                 f"{fmt(r['write_p95_ms'], 2)} / {fmt(r['write_p99_ms'], 2)} | {r['err_5xx']} / {r['err_client_timeout']} / {r['err_transport']} / {r['err_dropped']} / {r['err_404']} | "
                 f"{fmt(r['pods_ready_min'])}–{fmt(r['pods_ready_max'])} | {r['pods_ready_changes']} / {fmt((r['pods_zero_ready_share'] or 0) * 100, 0)} % | "
                 f"{fmt(r['hpa_cpu_util_mean'], 0)} / {fmt(r['hpa_cpu_util_max'])} |")
    L += ["", "CPU, ядра (среднее по ступени; max — пиковый интервал 2 с):", ""]
    L.append("| Ступень | API всего (max) | API на pod | Троттлинг API, мс/с | Узел (max) | PG (max) | Redis | Kafka | relay | consumer | loadgen | прочее | load1 хоста ср/max |")
    L.append("|---|---|---:|---:|---|---|---:|---:|---:|---:|---:|---:|---|")
    for r in rows:
        L.append(f"| {r['stage']} | {fmt(r['cpu_api_mean'], 2)} ({fmt(r['cpu_api_max'], 2)}) | {fmt(r['cpu_api_per_ready_pod'], 2)} | {fmt(r['api_throttled_ms_per_s'], 0)} | "
                 f"{fmt(r['cpu_node_mean'], 2)} ({fmt(r['cpu_node_max'], 2)}) | {fmt(r['cpu_pg_mean'], 2)} ({fmt(r['cpu_pg_max'], 2)}) | {fmt(r['cpu_redis_mean'], 2)} | "
                 f"{fmt(r['cpu_kafka_mean'], 2)} | {fmt(r['cpu_relay_mean'], 2)} | {fmt(r['cpu_consumer_mean'], 2)} | {fmt(r['cpu_loadgen_mean'], 2)} | {fmt(r['cpu_other_mean'], 2)} | "
                 f"{fmt(r['host_load1_mean'], 1)} / {fmt(r['host_load1_max'], 1)} |")
    L += ["", "PostgreSQL, outbox, Kafka:", ""]
    L.append("| Ступень | xact/с | blks hit ratio | blks read/с | Соединений ср (max) | Active ср (max) | Active без ожидания ср | Ожидания (среднее число active по типу) | Outbox max / конец | Lag max / конец |")
    L.append("|---|---:|---:|---:|---|---|---:|---|---|---|")
    for r in rows:
        L.append(f"| {r['stage']} | {fmt(r['pg_xact_per_s'], 0)} | {fmt(r['pg_hit_ratio'], 4)} | {fmt(r['pg_blks_read_per_s'], 1)} | {fmt(r['pg_conns_mean'], 1)} ({fmt(r['pg_conns_max'])}) | "
                 f"{fmt(r['pg_active_mean'], 1)} ({fmt(r['pg_active_max'])}) | {fmt(r['pg_active_nowait_mean'], 1)} | {r['pg_top_waits']} | "
                 f"{fmt(r['outbox_pending_max'])} / {fmt(r['outbox_pending_end'])} | {fmt(r['lag_max'])} / {fmt(r['lag_end'])} |")
    L += ["", "Изменения числа pod — spec Deployment и desired/current HPA (t — секунды от начала окна измерения; отрицательные — прогрев и подготовка; все изменения, включая флапы Ready, — scale-events.csv):", ""]
    L.append("| t, с | Deployment spec | Ready | HPA desired | HPA current | HPA CPU % |")
    L.append("|---:|---:|---:|---:|---:|---:|")
    for e in compact_events(sev):
        L.append(f"| {e['t_s']} | {fmt(e['deploy_spec'])} | {fmt(e['pods_ready'])} | {fmt(e['hpa_desired'])} | {fmt(e['hpa_current'])} | {fmt(e['hpa_cpu_util'])} |")
    return "\n".join(L) + "\n"


def main():
    d = Path(sys.argv[1])
    params, t0, win, reqs, pods, uid_role, cg, pg, lag, host, events = load(d)
    iv = cpu_intervals(cg, uid_role)
    rows = stage_rows(params, t0, win, reqs, pods, iv, pg, lag, host)
    tl = timeline(params, t0, win, reqs, pods, iv, pg, lag, host, events)
    sev = scale_events(pods, t0)
    write_csv(d / "stages.csv", rows)
    (d / "stages.json").write_text(json.dumps(rows, ensure_ascii=False, indent=1) + "\n")
    write_csv(d / "timeline.csv", tl)
    write_csv(d / "scale-events.csv", sev)
    text = md(d, params, rows, sev)
    (d / "stages.md").write_text(text)
    print(text)


if __name__ == "__main__":
    main()
