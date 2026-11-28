#!/usr/bin/env python3
"""S3 (outbox): свёртка планов EXPLAIN ANALYZE по партициям -> markdown.
Использование: s3-explain-partitions.py plans.txt total_partitions > explain-partitions.md
Для каждого запроса ('#### Qn ...'): партиции, реально прочитанные (узел выполнялся), «never executed», и число отброшенных
(Subplans Removed плюс партиции, которых в плане нет вовсе)."""
import re, sys
plans, total = sys.argv[1], int(sys.argv[2])
blocks, cur = [], None
for line in open(plans):
    line = line.rstrip("\n")
    if line.startswith("#### "):
        cur = {"title": line[5:], "lines": []}; blocks.append(cur)
    elif cur is not None and not re.match(r"^(-{5,}|\(\d+ rows?\)| *QUERY PLAN *)$", line.strip()):
        cur["lines"].append(line)
node = re.compile(r"(?:Seq Scan|Index Scan|Index Only Scan|Bitmap Heap Scan)[^\n]*? on (outbox_events_p\d{8})")
out = ["# S3 (outbox): какие партиции читает запрос\n",
       f"Всего партиций в таблице outbox_events на момент замера: {total}. «Прочитана» — узел сканирования выполнялся (loops>0); "
       "«never executed» — узел есть в плане, но не выполнялся; «отброшена» — нет в плане (plan-time pruning) или учтена в Subplans Removed (run-time pruning).\n"]
for b in blocks:
    txt = "\n".join(b["lines"])
    touched, never = [], []
    for l in b["lines"]:
        m = node.search(l)
        if not m: continue
        (never if "(never executed)" in l else touched).append(m.group(1))
    touched = sorted(set(touched)); never = sorted(set(never) - set(touched))
    removed = sum(int(x) for x in re.findall(r"Subplans Removed: (\d+)", txt))
    pruned = total - len(touched) - len(never)
    ex = re.search(r"Execution Time: ([\d.]+) ms", txt); pl = re.search(r"Planning Time: ([\d.]+) ms", txt)
    # суммарные буферы — строка Buffers верхнего узла (первая в плане)
    top = re.search(r"^\s*Buffers: shared (.*)$", txt, re.M)
    out.append(f"## {b['title']}\n")
    out.append(f"- Прочитано партиций: **{len(touched)}**" + (f" ({', '.join(touched)})" if touched else ""))
    out.append(f"- Never executed: {len(never)}" + (f" ({', '.join(never)})" if never else ""))
    out.append(f"- Отброшено (нет в плане или Subplans Removed={removed}): {pruned if pruned>0 else 0} из {total}")
    out.append(f"- Planning {pl.group(1) if pl else '?'} мс, Execution {ex.group(1) if ex else '?'} мс; Buffers верхнего узла: shared {top.group(1) if top else '?'}\n")
    out.append("<details><summary>План</summary>\n\n```\n" + txt.strip("\n") + "\n```\n\n</details>\n")
print("\n".join(out))
