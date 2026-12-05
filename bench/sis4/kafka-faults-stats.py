#!/usr/bin/env python3
"""SIS #4, Kafka: разбор прогона bench/sis4/run-kafka-faults.sh (только чтение входных файлов каталога).

Вход: params.json (measure_start_unix_ms), raw.csv (loadgen), events.csv (моменты отказа), outbox.csv, lag.csv, stats.jsonl.
Выход: phases.md (таблицы для отчёта), phases.json, timeline.csv (интервалы по 5 с). phases.md печатается в stdout.

Фазы окна измерения: before — до fault_start; during — от fault_start до recovered_ready (pod Kafka/Redis снова Ready);
after — от recovered_ready до конца нагрузки. Время разбора очереди считается от recovered_ready:
  drain_to_baseline_s — до первого замера, где неопубликованных строк outbox не больше максимума фазы before;
  drain_to_zero_s     — до первого замера с нулём неопубликованных строк;
аналогично для lag consumer group (по успешным замерам; замеры с ошибкой — Kafka недоступна — считаются отдельно).
"""
import csv
import json
import math
import sys
from pathlib import Path

GROUPS = [("get", {"get"}), ("search", {"search"}), ("categories", {"categories"}), ("READS", {"get", "search", "categories"}),
          ("create", {"create"}), ("update", {"update"}), ("hide", {"hide"}), ("WRITES", {"create", "update", "hide"})]
PHASES = ["before", "during", "after"]
PHASE_RU = {"before": "до отказа", "during": "во время отказа", "after": "после восстановления"}


def q(vals, p):
    if not vals:
        return 0.0
    i = max(int(math.ceil(p * len(vals))) - 1, 0)
    return vals[i]


def load(d):
    params = json.loads((d / "params.json").read_text())
    start = params["measure_start_unix_ms"]
    end = start + params["measured_seconds_actual"] * 1000
    ev = {}
    with open(d / "events.csv") as f:
        for r in csv.DictReader(f):
            ev.setdefault(r["event"], int(r["ts_ms"]))
    rows = []
    with open(d / "raw.csv") as f:
        for r in csv.DictReader(f):
            rows.append((start + int(r["offset_ns"]) / 1e6, r["operation"], r["error_kind"], int(r["latency_ns"]) / 1e6, r.get("x_cache", "")))

    def num(v):
        return float(v) if v not in ("", None) else None
    outbox = []
    if (d / "outbox.csv").exists():
        with open(d / "outbox.csv") as f:
            for r in csv.DictReader(f):
                outbox.append((int(r["ts_ms"]), int(r["pending"]), float(r["oldest_pending_s"]), int(r["total_rows"]), int(r["max_attempts"])))
    lag = []
    if (d / "lag.csv").exists():
        with open(d / "lag.csv") as f:
            for r in csv.DictReader(f):
                lag.append((int(r["ts_ms"]), num(r["lag"]), r["error"]))
    stats = []
    if (d / "stats.jsonl").exists():
        for line in (d / "stats.jsonl").read_text().splitlines():
            try:
                stats.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return params, start, end, ev, rows, outbox, lag, stats


def phase_of(t, ev, end):
    fs, rr = ev.get("fault_start"), ev.get("recovered_ready")
    if fs is None or t < fs:
        return "before"
    if rr is None or t < rr:
        return "during"
    return "after" if t <= end else None


def op_stats(rows, secs):
    lat = sorted(r[3] for r in rows)
    ok = sorted(r[3] for r in rows if not r[2])
    kinds = {}
    xc = {}
    for r in rows:
        if r[2]:
            kinds[r[2]] = kinds.get(r[2], 0) + 1
        if r[1] == "get" and r[4]:
            xc[r[4]] = xc.get(r[4], 0) + 1
    n = len(rows)
    return {"requests": n, "errors": sum(kinds.values()), "error_rate": (sum(kinds.values()) / n) if n else 0, "error_kinds": kinds,
            "rps": n / secs if secs > 0 else 0, "p50_ms": q(lat, .5), "p95_ms": q(lat, .95), "p99_ms": q(lat, .99),
            "max_ms": lat[-1] if lat else 0, "p99_success_ms": q(ok, .99), "x_cache": xc}


def first_at_or_after(series, t0, pred):
    for s in series:
        if s[0] >= t0 and pred(s):
            return s
    return None


def main():
    d = Path(sys.argv[1])
    params, start, end, ev, rows, outbox, lag, stats = load(d)
    fs, rr = ev.get("fault_start"), ev.get("recovered_ready")
    bounds = {"before": (start, fs or end), "during": (fs or end, rr or end), "after": (rr or end, end)}
    res = {"fault": {k: (v - start) / 1000 for k, v in ev.items()}, "phases": {}, "outbox": {}, "lag": {}, "workers": {}}
    for ph in PHASES:
        a, b = bounds[ph]
        secs = max((b - a) / 1000, 0)
        sel = [r for r in rows if phase_of(r[0], ev, end) == ph]
        res["phases"][ph] = {"from_s": (a - start) / 1000, "to_s": (b - start) / 1000, "seconds": secs,
                             "ops": {g: op_stats([r for r in sel if r[1] in ops], secs) for g, ops in GROUPS}}

    # Очередь outbox.
    if outbox:
        base = [o[1] for o in outbox if o[0] < (fs or end) and o[0] >= start]
        base_max = max(base) if base else 0
        peak = max(outbox, key=lambda o: o[1])
        at_rec = first_at_or_after(outbox, rr, lambda o: True) if rr else None
        # Разбор считается после пика, достигнутого после восстановления (очередь может расти ещё несколько секунд).
        post = [o for o in outbox if rr and o[0] >= rr]
        ppeak = max(post, key=lambda o: o[1]) if post else None
        to_base = first_at_or_after(outbox, ppeak[0], lambda o: o[1] <= base_max) if ppeak else None
        to_zero = first_at_or_after(outbox, ppeak[0], lambda o: o[1] == 0) if ppeak else None
        res["outbox"] = {
            "samples": len(outbox), "before_pending_max": base_max, "before_pending_p50": q(sorted(base), .5),
            "peak_pending": peak[1], "peak_at_s": (peak[0] - start) / 1000, "peak_oldest_pending_s": max(o[2] for o in outbox),
            "pending_at_recovery": at_rec[1] if at_rec else None,
            "post_recovery_peak": ppeak[1] if ppeak else None, "post_recovery_peak_after_s": (ppeak[0] - rr) / 1000 if ppeak else None,
            "drain_to_baseline_s": (to_base[0] - rr) / 1000 if to_base else None,
            "drain_to_zero_s": (to_zero[0] - rr) / 1000 if to_zero else None,
            "max_attempts": max(o[4] for o in outbox), "rows_total_end": outbox[-1][3], "pending_end": outbox[-1][1]}
        if ppeak and to_base and to_base[0] > ppeak[0]:
            res["outbox"]["drain_rate_rows_per_s"] = (ppeak[1] - to_base[1]) / ((to_base[0] - ppeak[0]) / 1000)
    # Lag consumer group.
    if lag:
        ok = [x for x in lag if x[1] is not None]
        errs = [x for x in lag if x[1] is None]
        base = [x[1] for x in ok if start <= x[0] < (fs or end)]
        base_max = max(base) if base else 0
        peak = max(ok, key=lambda x: x[1]) if ok else None
        first_ok_after = first_at_or_after(ok, rr, lambda x: True) if rr else None
        post = [x for x in ok if rr and x[0] >= rr]
        ppeak = max(post, key=lambda x: x[1]) if post else None
        to_base = first_at_or_after(ok, ppeak[0], lambda x: x[1] <= base_max) if ppeak else None
        to_zero = first_at_or_after(ok, ppeak[0], lambda x: x[1] == 0) if ppeak else None
        res["lag"] = {
            "samples": len(lag), "error_samples": len(errs),
            "error_window_s": [(errs[0][0] - start) / 1000, (errs[-1][0] - start) / 1000] if errs else None,
            "error_sample": errs[0][2] if errs else None,
            "before_lag_max": base_max, "peak_lag": peak[1] if peak else None, "peak_at_s": (peak[0] - start) / 1000 if peak else None,
            "first_ok_after_recovery_s": (first_ok_after[0] - rr) / 1000 if first_ok_after else None,
            "lag_at_first_ok_after_recovery": first_ok_after[1] if first_ok_after else None,
            "post_recovery_peak": ppeak[1] if ppeak else None, "post_recovery_peak_after_s": (ppeak[0] - rr) / 1000 if ppeak else None,
            "drain_to_baseline_s": (to_base[0] - rr) / 1000 if to_base else None,
            "drain_to_zero_s": (to_zero[0] - rr) / 1000 if to_zero else None}
    # Счётчики relay и consumer (последний успешный снимок минус первый).
    def pick(s, path):
        for k in path:
            if not isinstance(s, dict) or k not in s:
                return None
            s = s[k]
        return s
    for name, paths in {"relay": {"published": ("relay", "relay", "published"), "publish_errors": ("relay", "relay", "publish_errors"),
                                  "db_errors": ("relay", "relay", "db_errors"), "max_delay_ms": ("relay", "relay", "max_delay_ms")},
                        "consumer": {"events": ("consumer", "consumer", "handler", "events"), "invalidations": ("consumer", "consumer", "handler", "invalidations"),
                                     "redis_errors": ("consumer", "consumer", "handler", "errors"), "poll_errors": ("consumer", "consumer", "poll_errors"),
                                     "commit_errors": ("consumer", "consumer", "commit_errors"), "max_delay_ms": ("consumer", "consumer", "handler", "max_delay_ms")}}.items():
        snaps = [s for s in stats if isinstance(s.get(name), dict)]
        if not snaps:
            continue
        first, last = snaps[0], snaps[-1]
        out = {}
        for k, p in paths.items():
            a, b = pick(first, p), pick(last, p)
            out[k] = (b - a) if (k != "max_delay_ms" and a is not None and b is not None) else b
        out["unavailable_samples"] = sum(1 for s in stats if s.get(name) is None)
        res["workers"][name] = out

    # Таймлайн по 5 с.
    buckets = {}
    for t, op, ek, lat, xc in rows:
        b = int((t - start) // 5000)
        x = buckets.setdefault(b, {"reads": 0, "read_err": 0, "rl": [], "writes": 0, "write_err": 0, "wl": [], "hit": 0, "miss": 0, "bypass": 0})
        if op in ("get", "search", "categories"):
            x["reads"] += 1; x["read_err"] += bool(ek); x["rl"].append(lat)
            if op == "get" and xc in ("hit", "miss", "bypass"):
                x[xc] += 1
        else:
            x["writes"] += 1; x["write_err"] += bool(ek); x["wl"].append(lat)
    with open(d / "timeline.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_s", "phase", "reads", "read_errors", "read_p95_ms", "get_hit", "get_miss", "get_bypass", "writes", "write_errors",
                    "write_p95_ms", "outbox_pending_max", "lag_max", "lag_error_samples"])
        for b in sorted(buckets):
            x = buckets[b]
            t0, t1 = start + b * 5000, start + (b + 1) * 5000
            ob = [o[1] for o in outbox if t0 <= o[0] < t1]
            lg = [l[1] for l in lag if t0 <= l[0] < t1 and l[1] is not None]
            le = sum(1 for l in lag if t0 <= l[0] < t1 and l[1] is None)
            w.writerow([b * 5, phase_of(t0, ev, end) or "", x["reads"], x["read_err"], f"{q(sorted(x['rl']), .95):.2f}", x["hit"], x["miss"], x["bypass"],
                        x["writes"], x["write_err"], f"{q(sorted(x['wl']), .95):.2f}", max(ob) if ob else "", int(max(lg)) if lg else "", le])
    (d / "phases.json").write_text(json.dumps(res, ensure_ascii=False, indent=2) + "\n")

    # Markdown.
    L = []
    L.append(f"Отказ: {d.name}; окно измерения {params['measured_seconds_actual']:.0f} с; события (с от начала окна): " +
             ", ".join(f"{k}={v:.1f}" for k, v in res["fault"].items()))
    L.append("")
    L.append("| Фаза | Операция | Запросов | Ошибок | Доля ошибок | Типы ошибок | RPS | p50 мс | p95 мс | p99 мс | max мс |")
    L.append("|---|---|---:|---:|---:|---|---:|---:|---:|---:|---:|")
    for ph in PHASES:
        p = res["phases"][ph]
        for g, _ in GROUPS:
            s = p["ops"][g]
            if not s["requests"]:
                continue
            kinds = ", ".join(f"{k}: {v}" for k, v in sorted(s["error_kinds"].items())) or "—"
            L.append(f"| {PHASE_RU[ph]} ({p['from_s']:.0f}–{p['to_s']:.0f} с) | {g} | {s['requests']} | {s['errors']} | {100 * s['error_rate']:.2f}% | {kinds} | "
                     f"{s['rps']:.1f} | {s['p50_ms']:.2f} | {s['p95_ms']:.2f} | {s['p99_ms']:.2f} | {s['max_ms']:.1f} |")
    L.append("")
    L.append("X-Cache ответов GET карточки по фазам: " + "; ".join(
        f"{PHASE_RU[ph]}: " + ", ".join(f"{k}={v}" for k, v in sorted(res['phases'][ph]['ops']['get']['x_cache'].items())) for ph in PHASES))
    L.append("")
    if res["outbox"]:
        o = res["outbox"]
        L.append("| Очередь outbox | Значение |")
        L.append("|---|---:|")
        for k, label in [("before_pending_max", "неопубликованных строк до отказа, max"), ("peak_pending", "пик неопубликованных строк"),
                         ("peak_at_s", "момент пика, с от начала окна"), ("peak_oldest_pending_s", "возраст старейшей неопубликованной строки, max, с"),
                         ("pending_at_recovery", "неопубликованных в момент recovered_ready"),
                         ("post_recovery_peak", "пик после recovered_ready"), ("post_recovery_peak_after_s", "через, с после recovered_ready"),
                         ("drain_to_baseline_s", "разбор до уровня «до отказа» (после пика), с от recovered_ready"),
                         ("drain_to_zero_s", "до нуля неопубликованных (после пика), с от recovered_ready"), ("drain_rate_rows_per_s", "скорость разбора от пика, строк/с"),
                         ("max_attempts", "max attempts строки"), ("rows_total_end", "строк outbox в конце"), ("pending_end", "неопубликованных в конце")]:
            v = o.get(k)
            L.append(f"| {label} | {'—' if v is None else (f'{v:.1f}' if isinstance(v, float) else v)} |")
        L.append("")
    if res["lag"]:
        g = res["lag"]
        L.append("| Lag consumer group | Значение |")
        L.append("|---|---:|")
        for k, label in [("before_lag_max", "lag до отказа, max"), ("peak_lag", "пик lag (успешные замеры)"), ("peak_at_s", "момент пика, с от начала окна"),
                         ("error_samples", "замеров с ошибкой (Kafka недоступна)"), ("first_ok_after_recovery_s", "первый успешный замер после recovered_ready, с"),
                         ("lag_at_first_ok_after_recovery", "lag в этом замере"),
                         ("post_recovery_peak", "пик lag после recovered_ready"), ("post_recovery_peak_after_s", "через, с после recovered_ready"),
                         ("drain_to_baseline_s", "lag до уровня «до отказа» (после пика), с от recovered_ready"),
                         ("drain_to_zero_s", "lag до нуля (после пика), с от recovered_ready")]:
            v = g.get(k)
            L.append(f"| {label} | {'—' if v is None else (f'{v:.1f}' if isinstance(v, float) else v)} |")
        if g.get("error_sample"):
            L.append(f"\nОшибка замера lag (пример): `{g['error_sample'][:160]}`")
        L.append("")
    for name, w in res["workers"].items():
        L.append(f"{name}: " + ", ".join(f"{k}={v}" for k, v in w.items()))
    md = "\n".join(L) + "\n"
    (d / "phases.md").write_text(md)
    print(md)


if __name__ == "__main__":
    main()
