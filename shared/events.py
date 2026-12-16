"""Event contracts and Avro (de)serialisation shared by all services.

Every Kafka message is: key = order_id, header `event_type`, value = Avro binary
(schemaless encoding, the schema is chosen by the header). A writer that sends
a wrong field type fails at encode time, so malformed events never reach Kafka.
"""
import io
import uuid
from datetime import datetime, timezone

import fastavro

NAMESPACE = "shop.events"
STR, INT, DBL = "string", "int", "double"

_ORDER = [("order_id", STR), ("customer_id", STR), ("product_id", STR), ("quantity", INT)]

# event type -> fields of its payload
DATA_FIELDS = {
    "OrderCreated": _ORDER,
    "StockReserved": _ORDER + [("product_name", STR), ("unit_price", DBL), ("total_amount", DBL)],
    "StockRejected": _ORDER + [("reason", STR)],
    "StockReleased": _ORDER + [("reason", STR)],
    "PaymentCompleted": [("payment_id", STR), ("order_id", STR), ("customer_id", STR), ("amount", DBL)],
    "PaymentFailed": [("payment_id", STR), ("order_id", STR), ("customer_id", STR), ("amount", DBL),
                      ("reason", STR)],
}


def _schema(name, fields):
    return fastavro.parse_schema({
        "type": "record", "name": name, "namespace": NAMESPACE,
        "fields": [
            {"name": "event_id", "type": STR},
            {"name": "event_type", "type": STR},
            {"name": "occurred_at", "type": STR},
            {"name": "source", "type": STR},
            {"name": "data", "type": {
                "type": "record", "name": name + "Data",
                "fields": [{"name": n, "type": t} for n, t in fields]}},
        ],
    })


SCHEMAS = {name: _schema(name, fields) for name, fields in DATA_FIELDS.items()}


def make_event(source: str, event_type: str, data: dict) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "data": data,
    }


def encode(event: dict) -> bytes:
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, SCHEMAS[event["event_type"]], event)
    return buf.getvalue()


def decode(event_type: str, payload: bytes) -> dict:
    return fastavro.schemaless_reader(io.BytesIO(payload), SCHEMAS[event_type])
