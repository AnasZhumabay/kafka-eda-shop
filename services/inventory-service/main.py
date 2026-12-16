"""
Inventory Service
-----------------
Responsibility : owns the product catalog and stock; reserves stock for orders
                 and releases it again if the payment fails (compensation).
Own database   : PostgreSQL primary (inventory_db) + streaming replica.
                 Writes and event handling use the primary; reads use the replica.
Kafka CONSUMER : topic "orders"     <- OrderCreated
                 topic "payments"   <- PaymentCompleted, PaymentFailed
Kafka PRODUCER : topic "inventory"  -> StockReserved, StockRejected, StockReleased
                 (through the transactional outbox, same DB transaction as the stock change)
"""
import logging
import os
import threading
import time
from contextlib import asynccontextmanager

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field

from shared.consumer import run_consumer
from shared.events import make_event
from shared.outbox import OUTBOX_DDL, enqueue, make_producer, outbox_stats, relay_loop

SERVICE = "inventory-service"
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DB_URL = os.getenv("DATABASE_URL", "postgresql://inventory:inventory@localhost:5434/inventory_db")
DB_REPLICA_URL = os.getenv("DATABASE_REPLICA_URL", "postgresql://inventory:inventory@localhost:5437/inventory_db")
SUBSCRIBE = ["orders", "payments"]
OUT_TOPIC = "inventory"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
log = logging.getLogger(SERVICE)

# --------------------------------------------------------------------------- db

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS products (
    id     TEXT PRIMARY KEY,
    name   TEXT NOT NULL,
    price  NUMERIC(12,2) NOT NULL,
    stock  INT NOT NULL CHECK (stock >= 0)
);
CREATE TABLE IF NOT EXISTS reservations (
    order_id    TEXT PRIMARY KEY,
    product_id  TEXT NOT NULL REFERENCES products(id),
    quantity    INT NOT NULL,
    amount      NUMERIC(12,2) NOT NULL,
    status      TEXT NOT NULL,          -- RESERVED | COMMITTED | RELEASED
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      TEXT PRIMARY KEY,
    event_type    TEXT NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
{OUTBOX_DDL}
"""

SEED = [
    ("P-100", "Laptop", 1200.00, 5),
    ("P-200", "Headphones", 150.00, 20),
    ("P-300", "Mechanical Keyboard", 80.00, 10),
    ("P-400", "4K Monitor", 300.00, 2),
]


def db():
    """Primary: all writes, event handling, and reads that need the latest data."""
    return psycopg.connect(DB_URL, row_factory=dict_row, connect_timeout=5)


def db_replica():
    return psycopg.connect(DB_REPLICA_URL, row_factory=dict_row, connect_timeout=3)


def init_db():
    for attempt in range(30):
        try:
            with db() as conn:
                conn.execute(SCHEMA)
                for p in SEED:
                    conn.execute(
                        "INSERT INTO products (id, name, price, stock) VALUES (%s,%s,%s,%s) "
                        "ON CONFLICT (id) DO NOTHING", p)
            log.info("database ready")
            return
        except psycopg.OperationalError:
            log.info("waiting for database... (%s)", attempt + 1)
            time.sleep(2)
    raise RuntimeError("database not reachable")


def read_query(sql: str, params=(), consistent=False):
    """Read from the replica (scalable, eventually consistent); fall back to the primary if the
    replica is down or the caller asks for read-your-writes (consistent=true)."""
    if not consistent:
        try:
            with db_replica() as conn:
                return conn.execute(sql, params).fetchall(), "replica"
        except psycopg.OperationalError as exc:
            log.warning("replica unavailable (%s) - falling back to primary", exc)
    with db() as conn:
        return conn.execute(sql, params).fetchall(), "primary"


def is_duplicate(cur, event) -> bool:
    cur.execute(
        "INSERT INTO processed_events (event_id, event_type) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (event["event_id"], event["event_type"]),
    )
    return cur.rowcount == 0


# --------------------------------------------------------------- business logic

def handle_event(event: dict):
    """One DB transaction: idempotency check + stock change + outbox rows."""
    etype, d = event["event_type"], event["data"]
    if etype not in ("OrderCreated", "PaymentCompleted", "PaymentFailed"):
        return
    with db() as conn, conn.cursor() as cur:
        if is_duplicate(cur, event):
            log.info("  duplicate event %s ignored", event["event_id"])
            return
        if etype == "OrderCreated":
            reserve_stock(cur, d)
        elif etype == "PaymentCompleted":
            cur.execute(
                "UPDATE reservations SET status='COMMITTED', updated_at=now() "
                "WHERE order_id=%s AND status='RESERVED'", (d["order_id"],))
            log.info("  reservation for order %s COMMITTED", d["order_id"])
        elif etype == "PaymentFailed":
            release_stock(cur, d)


def reserve_stock(cur, d):
    order_id, qty = d["order_id"], int(d["quantity"])
    base = {"order_id": order_id, "customer_id": d["customer_id"], "product_id": d["product_id"], "quantity": qty}

    # pessimistic row lock: concurrent orders for the same product are serialised -> no overselling
    cur.execute("SELECT * FROM products WHERE id=%s FOR UPDATE", (d["product_id"],))
    product = cur.fetchone()
    if product is None:
        reason = f"Unknown product {d['product_id']}"
    elif product["stock"] < qty:
        reason = f"Insufficient stock for {product['name']}: requested {qty}, available {product['stock']}"
    else:
        total = product["price"] * qty
        cur.execute("UPDATE products SET stock = stock - %s WHERE id=%s", (qty, product["id"]))
        cur.execute(
            "INSERT INTO reservations (order_id, product_id, quantity, amount, status) "
            "VALUES (%s,%s,%s,%s,'RESERVED')", (order_id, product["id"], qty, total))
        log.info("  reserved %s x %s (stock %s -> %s)", qty, product["name"], product["stock"], product["stock"] - qty)
        enqueue(cur, OUT_TOPIC, order_id, make_event(SERVICE, "StockReserved", {
            **base, "product_name": product["name"],
            "unit_price": float(product["price"]), "total_amount": float(total)}))
        return

    log.info("  rejected: %s", reason)
    enqueue(cur, OUT_TOPIC, order_id, make_event(SERVICE, "StockRejected", {**base, "reason": reason}))


def release_stock(cur, d):
    """Compensating action: payment failed -> give the reserved items back."""
    cur.execute("SELECT * FROM reservations WHERE order_id=%s AND status='RESERVED' FOR UPDATE", (d["order_id"],))
    res = cur.fetchone()
    if res is None:
        return
    cur.execute("UPDATE products SET stock = stock + %s WHERE id=%s", (res["quantity"], res["product_id"]))
    cur.execute("UPDATE reservations SET status='RELEASED', updated_at=now() WHERE order_id=%s", (d["order_id"],))
    log.info("  payment failed -> released %s x %s back to stock", res["quantity"], res["product_id"])
    enqueue(cur, OUT_TOPIC, d["order_id"], make_event(SERVICE, "StockReleased", {
        "order_id": d["order_id"], "customer_id": d["customer_id"],
        "product_id": res["product_id"], "quantity": res["quantity"],
        "reason": d.get("reason") or "payment failed"}))


# -------------------------------------------------------------------------- api

stop_event = threading.Event()


@asynccontextmanager
async def lifespan(_app):
    init_db()
    producer = make_producer(KAFKA)
    workers = [
        threading.Thread(target=run_consumer, daemon=True, args=(
            SERVICE, KAFKA, SUBSCRIBE, handle_event, stop_event, log, (psycopg.OperationalError,))),
        threading.Thread(target=relay_loop, daemon=True, args=(db, producer, stop_event, log)),
    ]
    for w in workers:
        w.start()
    yield
    stop_event.set()
    for w in workers:
        w.join(timeout=5)


app = FastAPI(title="Inventory Service", lifespan=lifespan)


class Restock(BaseModel):
    quantity: int = Field(gt=0, examples=[5])


@app.get("/products")
def list_products(response: Response, consistent: bool = False):
    """Default: read from the replica (header X-Served-By says which node answered).
    ?consistent=true reads from the primary (read-your-writes)."""
    rows, node = read_query("SELECT * FROM products ORDER BY id", consistent=consistent)
    response.headers["X-Served-By"] = node
    return rows


@app.post("/products/{product_id}/restock")
def restock(product_id: str, body: Restock):
    with db() as conn:
        row = conn.execute("UPDATE products SET stock = stock + %s WHERE id=%s RETURNING *",
                           (body.quantity, product_id)).fetchone()
    if not row:
        raise HTTPException(404, "product not found")
    return row


@app.get("/reservations")
def list_reservations(response: Response, consistent: bool = False):
    rows, node = read_query("SELECT * FROM reservations ORDER BY created_at DESC LIMIT 200", consistent=consistent)
    response.headers["X-Served-By"] = node
    return rows


@app.get("/replication")
def replication():
    """Replication status from both sides: the primary's WAL senders and the replica's replay lag."""
    out = {}
    try:
        with db() as conn:
            out["primary"] = conn.execute(
                "SELECT client_addr::text AS replica, state, sync_state, "
                "pg_wal_lsn_diff(sent_lsn, replay_lsn) AS replay_lag_bytes, replay_lag::text AS replay_lag "
                "FROM pg_stat_replication").fetchall()
    except psycopg.OperationalError as exc:
        out["primary"] = f"unreachable: {exc}"
    try:
        with db_replica() as conn:
            out["replica"] = conn.execute(
                "SELECT pg_is_in_recovery() AS is_replica, pg_last_xact_replay_timestamp()::text AS last_replay, "
                "(now() - pg_last_xact_replay_timestamp())::text AS behind_primary").fetchone()
    except psycopg.OperationalError as exc:
        out["replica"] = f"unreachable: {exc}"
    return out


@app.get("/outbox")
def outbox():
    return outbox_stats(db)


@app.get("/health")
def health():
    return {"service": SERVICE, "status": "ok"}
