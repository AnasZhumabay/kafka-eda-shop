"""
Notification Service
--------------------
Responsibility : turns business events into customer notifications (email/SMS log).
Own database   : MongoDB  (notification_db.notifications)
Kafka CONSUMER : topic "orders"     <- OrderCreated
                 topic "inventory"  <- StockReserved, StockRejected, StockReleased
                 topic "payments"   <- PaymentCompleted, PaymentFailed
"""
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI
from pymongo import DESCENDING, MongoClient
from pymongo.errors import ConnectionFailure, DuplicateKeyError

from shared.consumer import run_consumer

SERVICE = "notification-service"
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
SUBSCRIBE = ["orders", "inventory", "payments"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
log = logging.getLogger(SERVICE)

mongo = MongoClient(MONGO_URL)
notifications = mongo["notification_db"]["notifications"]

TEMPLATES = {
    "OrderCreated":     ("email", "Hi {customer_id}! We received your order {short} ({quantity} x {product_id})."),
    "StockReserved":    ("email", "Good news {customer_id}: {quantity} x {product_name} reserved for order {short}. Total: ${total_amount:.2f}."),
    "StockRejected":    ("email", "Sorry {customer_id}, order {short} was cancelled: {reason}."),
    "StockReleased":    ("email", "Order {short}: reserved items were returned to stock."),
    "PaymentCompleted": ("sms",   "{customer_id}, payment of ${amount:.2f} for order {short} succeeded. Your order is CONFIRMED!"),
    "PaymentFailed":    ("sms",   "{customer_id}, payment for order {short} failed: {reason}. Order cancelled."),
}


def init_db():
    for attempt in range(30):
        try:
            notifications.create_index("event_id", unique=True)  # idempotent consumer
            notifications.create_index([("customer_id", 1), ("created_at", DESCENDING)])
            notifications.create_index("order_id")
            log.info("database ready")
            return
        except Exception:
            log.info("waiting for database... (%s)", attempt + 1)
            time.sleep(2)
    raise RuntimeError("database not reachable")


def handle_event(event: dict):
    etype, d = event["event_type"], event["data"]
    if etype not in TEMPLATES:
        return
    channel, template = TEMPLATES[etype]
    message = template.format(short=d["order_id"][:8], **d)
    doc = {
        "event_id": event["event_id"],
        "event_type": etype,
        "order_id": d["order_id"],
        "customer_id": d["customer_id"],
        "channel": channel,
        "message": message,
        "created_at": datetime.now(timezone.utc),
    }
    try:
        notifications.insert_one(doc)
        log.info("  [%s -> %s] %s", channel.upper(), d["customer_id"], message)
    except DuplicateKeyError:
        log.info("  duplicate event %s ignored", event["event_id"])


stop_event = threading.Event()


@asynccontextmanager
async def lifespan(_app):
    init_db()
    worker = threading.Thread(target=run_consumer, daemon=True, args=(
        SERVICE, KAFKA, SUBSCRIBE, handle_event, stop_event, log, (ConnectionFailure,)))
    worker.start()
    yield
    stop_event.set()
    worker.join(timeout=5)


app = FastAPI(title="Notification Service", lifespan=lifespan)


@app.get("/notifications")
def list_notifications(customer_id: str | None = None, order_id: str | None = None):
    query = {}
    if customer_id:
        query["customer_id"] = customer_id
    if order_id:
        query["order_id"] = order_id
    return list(notifications.find(query, {"_id": 0}).sort("created_at", DESCENDING).limit(100))


@app.get("/stats")
def stats():
    """MongoDB aggregation pipeline: notifications per event type / channel and per customer."""
    by_type = list(notifications.aggregate([
        {"$group": {"_id": {"event_type": "$event_type", "channel": "$channel"}, "count": {"$sum": 1}}},
        {"$project": {"_id": 0, "event_type": "$_id.event_type", "channel": "$_id.channel", "count": 1}},
        {"$sort": {"count": -1, "event_type": 1}},
    ]))
    by_customer = list(notifications.aggregate([
        {"$group": {"_id": "$customer_id", "count": {"$sum": 1}, "last": {"$max": "$created_at"}}},
        {"$project": {"_id": 0, "customer_id": "$_id", "count": 1, "last": 1}},
        {"$sort": {"count": -1}}, {"$limit": 10},
    ]))
    return {"by_event_type": by_type, "by_customer": by_customer}


@app.get("/health")
def health():
    return {"service": SERVICE, "status": "ok"}
