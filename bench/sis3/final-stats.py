#!/usr/bin/env python3
"""SIS #3 final: сводные таблицы из summary.csv серий bench/results/sis3/final (python3 -I final-stats.py <dir>)."""
import csv, sys, os, json
root = sys.argv[1]
def rows(p):
    with open(p, newline='') as f: return list(csv.DictReader(f))
def f(x, n=1): return f"{float(x):.{n}f}"
def table(series, modes, ops=("READS","get","search","categories","WRITES","ALL")):
    print(f"\n### {series}\n")
    print("| Режим | Операция | Запросов | Успешных | Ошибок | RPS всех | Успешные RPS | p95 все, мс | p99 все, мс | p95 успешные | p99 успешные | Ошибки по типам |")
    print("|---|---|---:|---:|---:|---:|---:|---|---|---|---|---|")
    for m in modes:
        p = os.path.join(root, series, m, "summary.csv")
        if not os.path.exists(p): continue
        # длительность окна: из params первого повтора
        d = os.path.join(root, series, m, "repeat-1", "params.json")
        for r in rows(p):
            if r["repeat"] != "all" or r["operation"] not in ops: continue
            print(f"| {m} | {r['operation']} | {r['requests']} | {r['successes']} | {r['errors']} | {f(r['rps'])} | {f(float(r['rps'])*int(r['successes'])/max(1,int(r['requests'])))} | {f(r['p95_ms'],2)} | {f(r['p99_ms'],2)} | {f(r['p95_success_only_ms'],2)} | {f(r['p99_success_only_ms'],2)} | {r['error_kinds']} |")
    print("\nПо повторам (ALL / READS: успешные RPS, p95 / p99 успешных, ошибок):\n")
    for m in modes:
        p = os.path.join(root, series, m, "summary.csv")
        if not os.path.exists(p): continue
        out=[]
        for r in rows(p):
            if r["repeat"]!="all" and r["operation"]=="READS":
                out.append(f"r{r['repeat']}: {f(float(r['rps'])*int(r['successes'])/max(1,int(r['requests'])))} RPS, {f(r['p95_success_only_ms'],1)}/{f(r['p99_success_only_ms'],1)} мс, err {r['errors']}")
        print(f"- {m}: " + "; ".join(out))
for s in ("closed16","fixed100","fixed200"): table(s, ("s0","std"))
for rate in (1000,5000,10000): table(f"sis1-probe/rate-{rate}", ("",))
