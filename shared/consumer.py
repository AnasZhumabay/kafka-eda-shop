"""Kafka consumer loop used by every service.

* manual offset commit: the offset is committed only after the handler (and its DB
  transaction) succeeded -> at-least-once processing
* transient errors (database down): retry the SAME message forever, nothing is lost
* poison messages (cannot be decoded / handler bug): after `max_attempts` the message
  is moved to the dead-letter topic with the error in headers, and the partition moves on
"""
import time

from confluent_kafka import Consumer, Producer, TopicPartition

from .events import decode

DLQ_TOPIC = "dead-letters"


def _header(msg, name):
    for k, v in msg.headers() or []:
        if k == name:
            return v.decode()
    return None


def run_consumer(service, bootstrap, topics, handle, stop, log, transient=(), max_attempts=3):
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": service,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    dlq = Producer({"bootstrap.servers": bootstrap, "acks": "all", "message.timeout.ms": 15000})
    consumer.subscribe(topics)
    log.info("consumer group '%s' subscribed to %s", service, topics)
    attempts = 0

    def retry_same(delay):
        consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
        time.sleep(delay)

    while not stop.is_set():
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.warning("kafka error: %s", msg.error())
            continue
        etype = _header(msg, "event_type")
        try:
            event = decode(etype, msg.value())
            log.info("CONSUME %s from '%s' [p%s@%s] (order %s)", event["event_type"], msg.topic(),
                     msg.partition(), msg.offset(), event["data"].get("order_id"))
            handle(event)
        except transient as exc:
            log.warning("transient failure (%s) - retrying the same message", exc)
            retry_same(2)
            continue
        except Exception as exc:
            attempts += 1
            if attempts < max_attempts:
                log.warning("cannot process message (%s: %s), attempt %s/%s", type(exc).__name__, exc, attempts, max_attempts)
                retry_same(attempts)
                continue
            log.error("POISON MESSAGE -> '%s' (%s: %s)", DLQ_TOPIC, type(exc).__name__, exc)
            dlq.produce(DLQ_TOPIC, key=msg.key(), value=msg.value(), headers=[
                ("event_type", (etype or "").encode()),
                ("error", f"{type(exc).__name__}: {exc}"[:300].encode()),
                ("source_topic", msg.topic().encode()),
                ("service", service.encode()),
            ])
            if dlq.flush(15):
                retry_same(2)
                continue
        attempts = 0
        consumer.commit(message=msg, asynchronous=False)
    consumer.close()
