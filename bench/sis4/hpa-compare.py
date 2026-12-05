#!/usr/bin/env python3
"""SIS #4, HPA: сравнение трёх режимов по ступеням (только чтение stages.json, stand.txt, params.json, scale-events.csv).

Использование: hpa-compare.py --root bench/results/sis4/hpa [--ok-share 0.99] [--p99-ms 100]
Режимы — подкаталоги root с stages.json: one-pod, fixed-N, hpa, их дополнительные прогоны (<режим>-repeat-K) и
repeat-* внутри режима; calibration и каталоги со словом spoiled не входят. Пишет root/compare.md и root/compare.csv, compare.md печатает.
«Ступень выдержана»: успешных ответов (чтения + записи) не меньше ok-share от запланированных и p99 чтений ≤ p99-ms.
"""
import argparse
import csv
import json
import re
from pathlib import Path

ORDER = {"one-pod": 0, "fixed": 1, "hpa": 2}


def f(v, nd=1):
    if v is None or v == "":
        return "—"
    if isinstance(v, float):
        return f"{v:.{nd}f}"
    return str(v)


def find_modes(root):
    res = []
    for d in sorted(root.iterdir()):
        if not d.is_dir() or d.name.startswith("calibration") or "spoiled" in d.name:
            continue
        if (d / "stages.json").exists():
            res.append((d.name, d))
        for r in sorted(d.glob("repeat-*")):
            if (r / "stages.json").exists():
                res.append((f"{d.name}/{r.name}", r))
    return sorted(res, key=lambda x: (next((v for k, v in ORDER.items() if x[0].startswith(k)), 9), x[0]))


def stand_info(d):
    info = {"api_image_ids": set(), "date": "", "resources": ""}
    p = d / "stand.txt"
    if not p.exists():
        return info
    for line in p.read_text().splitlines():
        if line.startswith("date_utc="):
            info["date"] = line.split("=", 1)[1]
        if line.startswith("pod=catalog-api"):
            m = re.search(r"image=(\S+) (\S+)", line)
            if m:
                info["api_image_ids"].add(m.group(2))
        if line.startswith("api_template_resources="):
            info["resources"] = line.split("=", 1)[1]
    return info


def held(r, ok_share, p99=None):
    sched = r["read_scheduled"] + r["write_scheduled"]
    ok = (r["read_ok_rps"] + r["write_ok_rps"]) * r["duration_s"]
    if not sched or ok / sched < ok_share:
        return False
    return p99 is None or (r["read_p99_ms"] is not None and r["read_p99_ms"] <= p99)


def last_held(rows, ok_share, p99=None):
    last = None
    for r in rows:  # первая невыдержанная ступень обрывает «выдержанные»
        if not held(r, ok_share, p99):
            break
        last = r
    return last


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="bench/results/sis4/hpa")
    ap.add_argument("--ok-share", type=float, default=0.99)
    ap.add_argument("--p99-ms", type=float, default=100.0)
    a = ap.parse_args()
    root = Path(a.root)
    modes = find_modes(root)
    if not modes:
        raise SystemExit(f"нет режимов с stages.json в {root}")
    data = {m: json.loads((d / "stages.json").read_text()) for m, d in modes}
    L = ["# HPA: сравнение режимов по ступеням (сгенерировано bench/sis4/hpa-compare.py)", ""]
    L.append("| Режим | Каталог | Дата (UTC) | imageID pod API | Ресурсы pod API |")
    L.append("|---|---|---|---|---|")
    for m, d in modes:
        si = stand_info(d)
        L.append(f"| {m} | `{d}` | {si['date']} | {', '.join(sorted(si['api_image_ids'])) or '—'} | `{si['resources']}` |")
    params = json.loads((modes[0][1] / "params.json").read_text())
    sched = ", ".join("%.0f/%.0f@%.0fs" % (s["read_rate_per_sec"], s["write_rate_per_sec"], s["duration_s"]) for s in params["stages"])
    L += ["", f"Расписание (одинаково во всех режимах): {sched}; "
          f"прогрев {params['warmup']}, seed {params['rng_seed']}, hot {params.get('hot_ids', 0)} id × {params.get('hot_percent', 0)} %, "
          f"max-inflight {params['max_inflight']}, таймаут {params['client_timeout']}, close-idle-every {params.get('close_idle_every', '—')}.", ""]

    L.append(f"## 1. Пропускная способность: последняя ступень подряд, где успешных ответов ≥ {a.ok_share * 100:.1f} % запланированных (критерий К1), и то же при p99 чтений ≤ {a.p99_ms:.0f} мс (К2)")
    L.append("")
    L.append("| Режим | К1: ступень | К1: задано чт+зап, /с | К2: ступень | К2: задано, /с | Максимум успешных RPS (чт+зап) | На ступени | Pod ready max |")
    L.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for m, _ in modes:
        rows = data[m]
        la, lb = last_held(rows, a.ok_share), last_held(rows, a.ok_share, a.p99_ms)
        best = max(rows, key=lambda r: r["ok_total_rps"])
        tg = lambda r: f(r["target_read_rps"] + r["target_write_rps"], 0) if r else "—"
        L.append(f"| {m} | {la['stage'] if la else '—'} | {tg(la)} | {lb['stage'] if lb else '—'} | {tg(lb)} | {best['ok_total_rps']:.1f} | {best['stage']} | "
                 f"{max((r['pods_ready_max'] or 0) for r in rows)} |")
    L.append("")

    L.append("## 2. По ступеням: заданные и успешные RPS, задержки чтений, ошибки, pod")
    L.append("")
    L.append("| Ступень | Задано чт/зап | Режим | Успешно чт/зап, /с | Доля успешных | Чтения p50/p95/p99, мс | p99 записей, мс | Ошибки 5xx/таймаут/transport/dropped/404 | Pod ready ср (min–max) | Смен Ready / без Ready |")
    L.append("|---:|---|---|---|---:|---|---:|---|---|---|")
    for i, r0 in enumerate(data[modes[0][0]]):
        for m, _ in modes:
            r = data[m][i]
            sched = r["read_scheduled"] + r["write_scheduled"]
            share = (r["read_ok_rps"] + r["write_ok_rps"]) * r["duration_s"] / sched if sched else None
            L.append(f"| {r['stage']} | {r['target_read_rps']:.0f}/{r['target_write_rps']:.0f} | {m} | {r['read_ok_rps']:.1f} / {r['write_ok_rps']:.1f} | "
                     f"{f(share * 100 if share is not None else None, 2)} % | {f(r['read_p50_ms'], 2)} / {f(r['read_p95_ms'], 2)} / {f(r['read_p99_ms'], 2)} | {f(r['write_p99_ms'], 2)} | "
                     f"{r['err_5xx']}/{r['err_client_timeout']}/{r['err_transport']}/{r['err_dropped']}/{r['err_404']} | "
                     f"{f(r['pods_ready_mean'], 1)} ({f(r['pods_ready_min'])}–{f(r['pods_ready_max'])}) | {r.get('pods_ready_changes', '—')} / "
                     f"{f((r.get('pods_zero_ready_share') or 0) * 100, 0)} % |")
    L.append("")

    L.append("## 3. По ступеням: CPU (ядра, среднее за ступень), PostgreSQL, outbox, Kafka, хост")
    L.append("")
    L.append("| Ступень | Режим | API всего | API на pod | Троттлинг API, мс/с | HPA CPU % ср | Узел (max 2 с) | PG | Redis | Kafka | loadgen | xact/с | PG active ср (max) | Ожидания PG | Outbox max | Lag max | load1 хоста |")
    L.append("|---:|---|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---|---|---:|---:|---:|")
    for i, r0 in enumerate(data[modes[0][0]]):
        for m, _ in modes:
            r = data[m][i]
            L.append(f"| {r['stage']} | {m} | {f(r['cpu_api_mean'], 2)} | {f(r['cpu_api_per_ready_pod'], 2)} | {f(r['api_throttled_ms_per_s'], 0)} | {f(r['hpa_cpu_util_mean'], 0)} | "
                     f"{f(r['cpu_node_mean'], 2)} ({f(r['cpu_node_max'], 2)}) | {f(r['cpu_pg_mean'], 2)} | {f(r['cpu_redis_mean'], 2)} | {f(r['cpu_kafka_mean'], 2)} | {f(r['cpu_loadgen_mean'], 2)} | "
                     f"{f(r['pg_xact_per_s'], 0)} | {f(r['pg_active_mean'], 1)} ({f(r['pg_active_max'])}) | {r['pg_top_waits'] or '—'} | {f(r['outbox_pending_max'])} | {f(r['lag_max'])} | "
                     f"{f(r['host_load1_mean'], 1)} |")
    L.append("")

    for m, d in modes:
        p = d / "scale-events.csv"
        if not m.startswith("hpa") or not p.exists():
            continue
        L.append(f"## 4. Режим {m}: изменения spec Deployment и desired/current HPA (t — с от начала окна измерения; флапы Ready — в scale-events.csv)")
        L.append("")
        L.append("| t, с | Ступень | Deployment spec | Ready | HPA desired | HPA current | HPA CPU % |")
        L.append("|---:|---:|---:|---:|---:|---:|---:|")
        stages = data[m]
        with open(p) as fh:
            prev = None
            for e in csv.DictReader(fh):
                key = (e["deploy_spec"], e["hpa_desired"], e["hpa_current"])
                if key == prev:
                    continue  # флапы Ready не печатаются: см. scale-events.csv и столбец «Смен Ready»
                prev = key
                t = float(e["t_s"])
                st = next((s["stage"] for s in stages if s["start_s"] <= t < s["start_s"] + s["duration_s"]), "—")
                L.append(f"| {e['t_s']} | {st} | {e['deploy_spec']} | {e['pods_ready']} | {e['hpa_desired'] or '—'} | {e['hpa_current'] or '—'} | {e['hpa_cpu_util'] or '—'} |")
        L.append("")

    text = "\n".join(L) + "\n"
    (root / "compare.md").write_text(text)
    keys = ["stage", "target_read_rps", "target_write_rps", "read_ok_rps", "write_ok_rps", "ok_total_rps", "read_ok_share", "read_p50_ms", "read_p95_ms", "read_p99_ms",
            "read_p99_ok_ms", "write_p95_ms", "write_p99_ms", "errors_total"] + [k for k in data[modes[0][0]][0] if k.startswith("err_")] + \
           ["pods_ready_mean", "pods_ready_min", "pods_ready_max", "pods_ready_changes", "pods_zero_ready_share", "hpa_desired_max", "hpa_cpu_util_mean", "cpu_api_mean", "cpu_api_per_ready_pod", "api_throttled_ms_per_s",
            "cpu_node_mean", "cpu_node_max", "cpu_pg_mean", "cpu_redis_mean", "cpu_kafka_mean", "cpu_relay_mean", "cpu_consumer_mean", "cpu_loadgen_mean", "cpu_other_mean",
            "pg_xact_per_s", "pg_hit_ratio", "pg_conns_mean", "pg_active_mean", "pg_active_max", "pg_active_nowait_mean", "pg_top_waits", "outbox_pending_max", "lag_max",
            "host_load1_mean", "host_load1_max"]
    with open(root / "compare.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["mode"] + keys)
        for m, _ in modes:
            for r in data[m]:
                w.writerow([m] + [round(r.get(k), 4) if isinstance(r.get(k), float) else r.get(k) for k in keys])
    print(text)


if __name__ == "__main__":
    main()
