"""
Order Service
-------------
Responsibility : accepts customer orders (REST) and tracks their lifecycle.
Own database   : PostgreSQL (order_db). `orders` is HASH-partitioned by id (4 partitions).
Kafka PRODUCER : topic "orders"     -> OrderCreated      (through the transactional outbox)
Kafka CONSUMER : topic "inventory"  <- StockReserved, StockRejected
                 topic "payments"   <- PaymentCompleted, PaymentFailed

Order status flow:
    PENDING -> STOCK_RESERVED -> CONFIRMED
    PENDING -> CANCELLED              (out of stock)
    STOCK_RESERVED -> CANCELLED       (payment failed)
"""
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from shared.consumer import run_consumer
from shared.events import make_event
from shared.outbox import OUTBOX_DDL, enqueue, make_producer, outbox_stats, relay_loop

SERVICE = "order-service"
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DB_URL = os.getenv("DATABASE_URL", "postgresql://order:order@localhost:5436/order_db")
SUBSCRIBE = ["inventory", "payments"]
PARTITIONS = 4

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
log = logging.getLogger(SERVICE)

# --------------------------------------------------------------------------- db

_partitions = "\n".join(
    f"CREATE TABLE IF NOT EXISTS orders_p{i} PARTITION OF orders "
    f"FOR VALUES WITH (MODULUS {PARTITIONS}, REMAINDER {i});" for i in range(PARTITIONS))

SCHEMA = f"""
-- Horizontal partitioning: a row lives in exactly one of 4 partitions, chosen by hash(id).
-- A lookup by id touches 1 partition; the PK/indexes are local to each partition.
CREATE TABLE IF NOT EXISTS orders (
    id            TEXT NOT NULL,
    customer_id   TEXT NOT NULL,
    product_id    TEXT NOT NULL,
    quantity      INT  NOT NULL CHECK (quantity > 0),
    total_amount  NUMERIC(12,2),
    status        TEXT NOT NULL,
    reason        TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id)
) PARTITION BY HASH (id);
{_partitions}
CREATE INDEX IF NOT EXISTS orders_customer_created_idx ON orders (customer_id, created_at DESC);

-- idempotent consumer: every Kafka event is applied at most once
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      TEXT PRIMARY KEY,
    event_type    TEXT NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- idempotent producer side: a client retry with the same Idempotency-Key returns the same order
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key       TEXT PRIMARY KEY,
    order_id  TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
{OUTBOX_DDL}
"""


def db():
    return psycopg.connect(DB_URL, row_factory=dict_row, connect_timeout=5)


def init_db():
    for attempt in range(30):
        try:
            with db() as conn:
                conn.execute(SCHEMA)
            log.info("database ready")
            return
        except psycopg.OperationalError:
            log.info("waiting for database... (%s)", attempt + 1)
            time.sleep(2)
    raise RuntimeError("database not reachable")


def is_duplicate(cur, event) -> bool:
    cur.execute(
        "INSERT INTO processed_events (event_id, event_type) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (event["event_id"], event["event_type"]),
    )
    return cur.rowcount == 0


# --------------------------------------------------------------- business logic

def handle_event(event: dict):
    """Apply an incoming event to order_db (one DB transaction, idempotent)."""
    etype, d = event["event_type"], event["data"]
    if etype not in ("StockReserved", "StockRejected", "PaymentCompleted", "PaymentFailed"):
        return
    with db() as conn, conn.cursor() as cur:
        if is_duplicate(cur, event):
            log.info("  duplicate event %s ignored", event["event_id"])
            return
        if etype == "StockReserved":
            cur.execute(
                "UPDATE orders SET status='STOCK_RESERVED', total_amount=%s, updated_at=now() "
                "WHERE id=%s AND status='PENDING'",
                (d["total_amount"], d["order_id"]),
            )
        elif etype in ("StockRejected", "PaymentFailed"):
            cur.execute(
                "UPDATE orders SET status='CANCELLED', reason=%s, updated_at=now() "
                "WHERE id=%s AND status IN ('PENDING','STOCK_RESERVED')",
                (d["reason"], d["order_id"]),
            )
        elif etype == "PaymentCompleted":
            cur.execute(
                "UPDATE orders SET status='CONFIRMED', updated_at=now() "
                "WHERE id=%s AND status IN ('PENDING','STOCK_RESERVED')",
                (d["order_id"],),
            )
        if cur.rowcount:
            cur.execute("SELECT status FROM orders WHERE id=%s", (d["order_id"],))
            log.info("  order %s status -> %s", d["order_id"], cur.fetchone()["status"])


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


app = FastAPI(title="Order Service", lifespan=lifespan)


class CreateOrder(BaseModel):
    customer_id: str = Field(examples=["alice"])
    product_id: str = Field(examples=["P-100"])
    quantity: int = Field(gt=0, examples=[1])


@app.post("/orders", status_code=202)
def create_order(body: CreateOrder, idempotency_key: str | None = Header(default=None)):
    """ONE local transaction: insert the order AND the OrderCreated outbox row.
    Nothing is sent to Kafka here, so a Kafka outage cannot lose or duplicate the order."""
    order_id = str(uuid.uuid4())
    with db() as conn, conn.cursor() as cur:
        if idempotency_key:
            cur.execute("INSERT INTO idempotency_keys (key, order_id) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                        (idempotency_key, order_id))
            if cur.rowcount == 0:  # client retry: return the order created the first time
                cur.execute("SELECT o.* FROM orders o JOIN idempotency_keys k ON k.order_id = o.id "
                            "WHERE k.key=%s", (idempotency_key,))
                log.info("IDEMPOTENT REPLAY for key %s", idempotency_key)
                return cur.fetchone()
        cur.execute(
            "INSERT INTO orders (id, customer_id, product_id, quantity, status) "
            "VALUES (%s,%s,%s,%s,'PENDING') RETURNING *",
            (order_id, body.customer_id, body.product_id, body.quantity))
        row = cur.fetchone()
        enqueue(cur, "orders", order_id, make_event(SERVICE, "OrderCreated", {
            "order_id": order_id, "customer_id": body.customer_id,
            "product_id": body.product_id, "quantity": body.quantity}))
    log.info("NEW ORDER %s: %s x%s for %s (status PENDING, event in outbox)",
             order_id, body.product_id, body.quantity, body.customer_id)
    return row


@app.get("/orders")
def list_orders(customer_id: str | None = None, limit: int = 200):
    with db() as conn:
        if customer_id:   # served by orders_customer_created_idx on every partition
            return conn.execute("SELECT * FROM orders WHERE customer_id=%s ORDER BY created_at DESC LIMIT %s",
                                (customer_id, limit)).fetchall()
        return conn.execute("SELECT * FROM orders ORDER BY created_at DESC LIMIT %s", (limit,)).fetchall()


@app.get("/orders/{order_id}")
def get_order(order_id: str):
    with db() as conn:
        row = conn.execute("SELECT * FROM orders WHERE id=%s", (order_id,)).fetchone()
    if not row:
        raise HTTPException(404, "order not found")
    return row


# ------------------------------------------------- admin / demo endpoints

@app.get("/admin/partitions")
def partitions():
    """How many rows live in each hash partition (tableoid tells which partition a row is in)."""
    with db() as conn:
        return conn.execute(
            "SELECT tableoid::regclass::text AS partition, count(*) AS rows "
            "FROM orders GROUP BY 1 ORDER BY 1").fetchall()


@app.get("/admin/explain/{order_id}")
def explain(order_id: str):
    """EXPLAIN of a lookup by id: the plan scans ONE partition (partition pruning)."""
    try:
        oid = str(uuid.UUID(order_id))
    except ValueError:
        raise HTTPException(400, "order_id must be a UUID")
    with db() as conn:
        rows = conn.execute(f"EXPLAIN SELECT * FROM orders WHERE id = '{oid}'").fetchall()
    return {"plan": [r["QUERY PLAN"] for r in rows]}


@app.get("/stats")
def stats():
    """Analytical SQL: GROUP BY aggregate and a window function (RANK)."""
    with db() as conn:
        by_status = conn.execute(
            "SELECT status, count(*) AS orders, coalesce(sum(total_amount),0) AS amount "
            "FROM orders GROUP BY status ORDER BY status").fetchall()
        top = conn.execute(
            "SELECT customer_id, count(*) AS confirmed_orders, sum(total_amount) AS spent, "
            "RANK() OVER (ORDER BY sum(total_amount) DESC) AS rank "
            "FROM orders WHERE status='CONFIRMED' GROUP BY customer_id ORDER BY rank LIMIT 10").fetchall()
    return {"by_status": by_status, "top_customers": top}


@app.get("/outbox")
def outbox():
    return outbox_stats(db)


@app.get("/health")
def health():
    return {"service": SERVICE, "status": "ok"}
