#!/usr/bin/env python3
"""Concurrency / consistency test (standard library only).

Fires many orders at the SAME product at once (hot row) with more orders than stock,
waits until the whole saga finished, then checks the invariants that must hold in a
correct distributed system:
  1. no overselling: stock never negative, stock_before - stock_after == confirmed orders
  2. money is consistent: total wallet decrease == confirmed orders * price
  3. every order reached a final state (CONFIRMED or CANCELLED), none lost
Usage: python3 scripts/loadtest.py [extra_orders=30] [workers=20]
"""
import json
import statistics
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ORDER, INV, PAY = "http://localhost:8001", "http://localhost:8002", "http://localhost:8003"
PRODUCT, PRICE, CUSTOMERS = "P-400", 300, 40
EXTRA = int(sys.argv[1]) if len(sys.argv) > 1 else 30
WORKERS = int(sys.argv[2]) if len(sys.argv) > 2 else 20


def call(url, body=None):
    req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def stock():  # read from the primary (consistent=true) - the replica may lag
    return next(p["stock"] for p in call(f"{INV}/products?consistent=true") if p["id"] == PRODUCT)


def balances(users):
    return {w["customer_id"]: float(w["balance"]) for w in call(f"{PAY}/wallets") if w["customer_id"] in users}


users = [f"load-{i}" for i in range(CUSTOMERS)]
for u in users:
    call(f"{PAY}/wallets/{u}/topup", {"amount": 1000})
if stock() < 25:
    call(f"{INV}/products/{PRODUCT}/restock", {"quantity": 25 - stock()})
time.sleep(1)
stock_before, bal_before = stock(), balances(users)
n = stock_before + EXTRA
print(f"stock of {PRODUCT} = {stock_before}; sending {n} concurrent orders with {WORKERS} workers\n")


def place(i):
    t = time.perf_counter()
    r = call(f"{ORDER}/orders", {"customer_id": users[i % CUSTOMERS], "product_id": PRODUCT, "quantity": 1})
    return r["id"], time.perf_counter() - t


t0 = time.perf_counter()
with ThreadPoolExecutor(WORKERS) as ex:
    results = list(ex.map(place, range(n)))
accept_s = time.perf_counter() - t0
ids = {r[0] for r in results}
lat = sorted(r[1] * 1000 for r in results)

deadline = time.time() + 120
while True:
    orders = [o for o in call(f"{ORDER}/orders?limit=2000") if o["id"] in ids]
    if all(o["status"] in ("CONFIRMED", "CANCELLED") for o in orders) and len(orders) == n or time.time() > deadline:
        break
    time.sleep(1)
total_s = time.perf_counter() - t0
confirmed = sum(o["status"] == "CONFIRMED" for o in orders)
cancelled = sum(o["status"] == "CANCELLED" for o in orders)
time.sleep(1)
stock_after, bal_after = stock(), balances(users)
spent = sum(bal_before[u] - bal_after[u] for u in users)

print(f"accepted {n} orders in {accept_s:.2f}s  ({n / accept_s:.0f} req/s)  "
      f"latency p50={statistics.median(lat):.0f}ms  p95={lat[int(len(lat) * .95) - 1]:.0f}ms  max={lat[-1]:.0f}ms")
print(f"whole saga finished in {total_s:.1f}s   CONFIRMED={confirmed}  CANCELLED={cancelled}\n")
checks = [
    ("every order reached a final state", len(orders) == n and confirmed + cancelled == n),
    ("stock never negative", stock_after >= 0),
    (f"no overselling: stock {stock_before} -> {stock_after} == confirmed {confirmed}", stock_before - stock_after == confirmed),
    (f"money consistent: spent ${spent:.0f} == {confirmed} x ${PRICE}", abs(spent - confirmed * PRICE) < 0.01),
]
for name, ok in checks:
    print(("PASS  " if ok else "FAIL  ") + name)
sys.exit(0 if all(ok for _, ok in checks) else 1)
