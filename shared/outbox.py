"""Transactional outbox.

A service never publishes to Kafka from inside a business transaction. It writes
the event into its own `outbox` table in the SAME database transaction as the
business change. A relay thread then publishes unpublished rows to Kafka and marks
them published. Result: the state change and the event are atomic (no "DB updated
but event lost" and no "event sent but DB rolled back"). Delivery is at-least-once,
so every consumer is idempotent.
"""
from confluent_kafka import Producer

from .events import encode

OUTBOX_DDL = """
CREATE TABLE IF NOT EXISTS outbox (
    id            BIGSERIAL PRIMARY KEY,
    topic         TEXT  NOT NULL,
    key           TEXT  NOT NULL,
    event_type    TEXT  NOT NULL,
    payload       BYTEA NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
-- partial index: only the (small) set of rows that still wait for the relay
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
"""


def make_producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",                  # wait for all in-sync replicas (min.insync.replicas=2)
        "enable.idempotence": True,     # broker de-duplicates producer retries
        "message.timeout.ms": 15000,
    })


def enqueue(cur, topic: str, key: str, event: dict):
    """Call inside the business transaction."""
    cur.execute(
        "INSERT INTO outbox (topic, key, event_type, payload) VALUES (%s,%s,%s,%s)",
        (topic, key, event["event_type"], encode(event)),
    )


def _relay_once(db, producer, log, batch) -> int:
    with db() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id, topic, key, event_type, payload FROM outbox "
            "WHERE published_at IS NULL ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED", (batch,))
        rows = cur.fetchall()
        if not rows:
            return 0
        errors = []

        def on_delivery(err, _msg):
            if err:
                errors.append(err)

        for r in rows:
            producer.produce(r["topic"], key=r["key"].encode(), value=bytes(r["payload"]),
                             headers=[("event_type", r["event_type"].encode())],
                             on_delivery=on_delivery)
        left = producer.flush(20)
        if left or errors:
            raise RuntimeError(f"kafka did not acknowledge {left or len(errors)} message(s): {errors[:1]}")
        cur.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", ([r["id"] for r in rows],))
        for r in rows:
            log.info("PUBLISH %s (order %s) -> topic '%s'", r["event_type"], r["key"], r["topic"])
        return len(rows)


def relay_loop(db, producer, stop, log, batch=100):
    while not stop.is_set():
        try:
            if _relay_once(db, producer, log, batch) == 0:
                stop.wait(0.2)
        except Exception as exc:  # DB or Kafka down: rows stay in the outbox, retry later
            log.warning("outbox relay: %s - will retry", exc)
            stop.wait(2)


def outbox_stats(db) -> dict:
    with db() as conn:
        row = conn.execute(
            "SELECT count(*) FILTER (WHERE published_at IS NULL) AS pending, "
            "count(*) FILTER (WHERE published_at IS NOT NULL) AS published FROM outbox").fetchone()
    return {"pending": row["pending"], "published": row["published"]}
