#!/usr/bin/env python3
"""SIS #3, S4: проверка маршрутизации и read-your-writes. Запуск: python3 -I s4-verify.py BASE_URL N OUT.json
Для каждой из N итераций: создать товар (админ, primary) -> СРАЗУ админский GET (primary) -> СРАЗУ публичный GET (replica);
затем PATCH и DELETE с теми же проверками. Для публичного GET мерим, сколько мс прошло до появления изменения (задержка видимости на реплике)."""
import json, sys, time, urllib.request, urllib.error

base, n, out = sys.argv[1], int(sys.argv[2]), sys.argv[3]

def call(method, path, body=None, hdr=None):
    h = {"Content-Type": "application/json"}; h.update(hdr or {})
    req = urllib.request.Request(base + path, data=json.dumps(body).encode() if body is not None else None, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            b = r.read(); return r.status, (json.loads(b) if b else None)
    except urllib.error.HTTPError as e:
        return e.code, None

def wait(pred, limit=5.0):
    """мс до выполнения pred() (0 = выполнено с первой попытки), None если не дождались"""
    t0 = time.perf_counter()
    while True:
        if pred():
            return round((time.perf_counter() - t0) * 1000, 2)
        if time.perf_counter() - t0 > limit:
            return None
        time.sleep(0.002)

run = str(int(time.time()))
res = {"n": n, "admin_after_create_ok": 0, "admin_after_update_ok": 0, "admin_after_hide_ok": 0,
       "public_after_create_stale_404": 0, "public_after_update_stale": 0, "public_after_hide_stale_200": 0,
       "visible_create_ms": [], "visible_update_ms": [], "visible_hide_ms": [], "failures": []}
for i in range(n):
    body = {"category_id": 2, "brand_id": 1, "title": f"s4 verify {run}-{i}", "description": "s4", "price_minor": 1000, "currency": "KZT", "in_stock": True}
    st, p = call("POST", "/v1/admin/products", body, {"X-Actor-Id": "s4verify", "Idempotency-Key": f"s4-{run}-{i}"})
    if st != 201:
        res["failures"].append(f"create {st}"); continue
    pid = p["id"]
    st, a = call("GET", f"/v1/admin/products/{pid}")           # админ: primary, сразу
    if st == 200 and a["title"] == body["title"]: res["admin_after_create_ok"] += 1
    else: res["failures"].append(f"admin get after create {pid}: {st}")
    st, _ = call("GET", f"/v1/products/{pid}")                   # публичный: replica, сразу
    if st != 200: res["public_after_create_stale_404"] += 1
    res["visible_create_ms"].append(wait(lambda: call("GET", f"/v1/products/{pid}")[0] == 200))
    st, u = call("PATCH", f"/v1/admin/products/{pid}", {"price_minor": 2222}, {"If-Match": '"1"'})
    if st != 200: res["failures"].append(f"patch {st}"); continue
    st, a = call("GET", f"/v1/admin/products/{pid}")
    if st == 200 and a["price_minor"] == 2222 and a["version"] == 2: res["admin_after_update_ok"] += 1
    else: res["failures"].append(f"admin get after update {pid}: {st}")
    st, q = call("GET", f"/v1/products/{pid}")
    if st != 200 or q["price_minor"] != 2222: res["public_after_update_stale"] += 1
    res["visible_update_ms"].append(wait(lambda: (lambda r: r[0] == 200 and r[1]["price_minor"] == 2222)(call("GET", f"/v1/products/{pid}"))))
    st, _ = call("DELETE", f"/v1/admin/products/{pid}", None, {"If-Match": '"2"'})
    if st not in (200, 204): res["failures"].append(f"delete {st}"); continue
    st, a = call("GET", f"/v1/admin/products/{pid}")
    if st == 200 and a["status"] == "hidden": res["admin_after_hide_ok"] += 1
    else: res["failures"].append(f"admin get after hide {pid}: {st}")
    st, _ = call("GET", f"/v1/products/{pid}")
    if st == 200: res["public_after_hide_stale_200"] += 1
    res["visible_hide_ms"].append(wait(lambda: call("GET", f"/v1/products/{pid}")[0] == 404))

def q(v, p):
    v = sorted(x for x in v if x is not None)
    return None if not v else v[min(len(v) - 1, int(p * len(v)))]
for k in ("create", "update", "hide"):
    v = res.pop(f"visible_{k}_ms")
    res[f"visible_{k}_ms"] = {"not_visible_within_5s": sum(1 for x in v if x is None), "p50": q(v, .5), "p95": q(v, .95), "max": q(v, 1)}
json.dump(res, open(out, "w"), ensure_ascii=False, indent=2)
print(json.dumps(res, ensure_ascii=False, indent=2))
