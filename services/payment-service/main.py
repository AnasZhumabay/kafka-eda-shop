"""
Payment Service
---------------
Responsibility : owns customer wallets; charges the customer once stock is reserved.
Own database   : PostgreSQL (payment_db)
Kafka CONSUMER : topic "inventory"  <- StockReserved
Kafka PRODUCER : topic "payments"   -> PaymentCompleted, PaymentFailed
                 (through the transactional outbox: wallet debit + payment row + event = ONE transaction)
"""
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI
from pydantic import BaseModel, Field

from shared.consumer import run_consumer
from shared.events import make_event
from shared.outbox import OUTBOX_DDL, enqueue, make_producer, outbox_stats, relay_loop

SERVICE = "payment-service"
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DB_URL = os.getenv("DATABASE_URL", "postgresql://payment:payment@localhost:5435/payment_db")
SUBSCRIBE = ["inventory"]
OUT_TOPIC = "payments"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
log = logging.getLogger(SERVICE)

# --------------------------------------------------------------------------- db

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS wallets (
    customer_id  TEXT PRIMARY KEY,
    balance      NUMERIC(12,2) NOT NULL CHECK (balance >= 0)
);
CREATE TABLE IF NOT EXISTS payments (
    id           TEXT PRIMARY KEY,
    order_id     TEXT NOT NULL UNIQUE,
    customer_id  TEXT NOT NULL,
    amount       NUMERIC(12,2) NOT NULL,
    status       TEXT NOT NULL,        -- COMPLETED | FAILED
    reason       TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      TEXT PRIMARY KEY,
    event_type    TEXT NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
{OUTBOX_DDL}
"""

SEED = [("alice", 5000.00), ("bob", 100.00), ("carol", 1500.00)]


def db():
    return psycopg.connect(DB_URL, row_factory=dict_row, connect_timeout=5)


def init_db():
    for attempt in range(30):
        try:
            with db() as conn:
                conn.execute(SCHEMA)
                for w in SEED:
                    conn.execute("INSERT INTO wallets (customer_id, balance) VALUES (%s,%s) "
                                 "ON CONFLICT (customer_id) DO NOTHING", w)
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
    if event["event_type"] != "StockReserved":
        return
    d = event["data"]
    order_id, customer = d["order_id"], d["customer_id"]
    amount = Decimal(str(d["total_amount"])).quantize(Decimal("0.01"))

    with db() as conn, conn.cursor() as cur:
        if is_duplicate(cur, event):
            log.info("  duplicate event %s ignored", event["event_id"])
            return
        cur.execute("SELECT * FROM wallets WHERE customer_id=%s FOR UPDATE", (customer,))
        wallet = cur.fetchone()

        if wallet is None:
            status, reason = "FAILED", f"No wallet for customer '{customer}'"
        elif wallet["balance"] < amount:
            status, reason = "FAILED", f"Insufficient funds: balance {wallet['balance']}, required {amount}"
        else:
            status, reason = "COMPLETED", None
            cur.execute("UPDATE wallets SET balance = balance - %s WHERE customer_id=%s", (amount, customer))
            log.info("  charged %s: %s (balance %s -> %s)", customer, amount, wallet["balance"], wallet["balance"] - amount)

        payment_id = str(uuid.uuid4())
        cur.execute(
            "INSERT INTO payments (id, order_id, customer_id, amount, status, reason) "
            "VALUES (%s,%s,%s,%s,%s,%s)", (payment_id, order_id, customer, amount, status, reason))

        data = {"payment_id": payment_id, "order_id": order_id, "customer_id": customer, "amount": float(amount)}
        if status == "COMPLETED":
            enqueue(cur, OUT_TOPIC, order_id, make_event(SERVICE, "PaymentCompleted", data))
        else:
            log.info("  payment FAILED: %s", reason)
            enqueue(cur, OUT_TOPIC, order_id, make_event(SERVICE, "PaymentFailed", {**data, "reason": reason}))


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


app = FastAPI(title="Payment Service", lifespan=lifespan)


class TopUp(BaseModel):
    amount: float = Field(gt=0, examples=[1000])


@app.get("/wallets")
def list_wallets():
    with db() as conn:
        return conn.execute("SELECT * FROM wallets ORDER BY customer_id").fetchall()


@app.post("/wallets/{customer_id}/topup")
def top_up(customer_id: str, body: TopUp):
    with db() as conn:
        row = conn.execute(
            "INSERT INTO wallets (customer_id, balance) VALUES (%s, %s) "
            "ON CONFLICT (customer_id) DO UPDATE SET balance = wallets.balance + EXCLUDED.balance RETURNING *",
            (customer_id, body.amount)).fetchone()
    return row


@app.get("/payments")
def list_payments(limit: int = 200):
    with db() as conn:
        return conn.execute("SELECT * FROM payments ORDER BY created_at DESC LIMIT %s", (limit,)).fetchall()


@app.get("/outbox")
def outbox():
    return outbox_stats(db)


@app.get("/health")
def health():
    return {"service": SERVICE, "status": "ok"}
