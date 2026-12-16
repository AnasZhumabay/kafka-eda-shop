# E-Shop Order Processing — Event-Driven Architecture with Apache Kafka

Final project: a data-intensive, event-driven system. Four independent microservices (Python / FastAPI) with a database each, talking **only** through a replicated Kafka cluster (choreography saga).

![architecture](docs/architecture.jpg)

## Services

| Service | Port | Own database | Produces → topic | Consumes ← topic |
|---|---|---|---|---|
| **Order** | 8001 | PostgreSQL `order_db` (:5436), `orders` hash-partitioned into 4 | `OrderCreated` → `orders` | `inventory`, `payments` |
| **Inventory** | 8002 | PostgreSQL primary `inventory_db` (:5434) + streaming replica (:5437) | `StockReserved`, `StockRejected`, `StockReleased` → `inventory` | `orders`, `payments` |
| **Payment** | 8003 | PostgreSQL `payment_db` (:5435) | `PaymentCompleted`, `PaymentFailed` → `payments` | `inventory` |
| **Notification** | 8004 | MongoDB `notification_db` (:27017) | — | `orders`, `inventory`, `payments` |

Kafka: 3 brokers in KRaft mode (Raft consensus, no ZooKeeper), replication factor 3, `min.insync.replicas=2`. Topics `orders`, `inventory`, `payments` (3 partitions, key = `order_id`) and `dead-letters`. Kafka UI: http://localhost:8085.

## What is implemented (maps to the exam topics)

| Topic | Implementation |
|---|---|
| Data models & query languages | Relational (PostgreSQL) for money/stock/orders, document model (MongoDB) for notifications. SQL aggregates and a window function (`/stats` on order service), Mongo aggregation pipeline (`/stats` on notification service) |
| Storage & retrieval | B-tree PKs, composite index `(customer_id, created_at DESC)`, partial index on unpublished outbox rows, unique Mongo index on `event_id`, `EXPLAIN` endpoint |
| Encoding | Events are **Avro** binary (`shared/events.py`): schema per event type, type in the `event_type` header, wrong field types fail at encode time. REST uses JSON |
| Replication | PostgreSQL asynchronous streaming replication (inventory primary → hot standby), reads served by the replica with fallback to primary; Kafka partitions replicated 3x with ISR |
| Partitioning | `orders` table HASH-partitioned by id (partition pruning, `/admin/partitions`, `/admin/explain/{id}`); Kafka topics partitioned by `order_id` (per-order ordering, parallel consumers) |
| Transactions | Local ACID transactions; **transactional outbox** (state change + event in one transaction); `SELECT … FOR UPDATE` row locks; saga with a compensating action; `Idempotency-Key` on `POST /orders` |
| Consistency & consensus | Strong consistency inside a service, eventual consistency between services; replica reads are eventually consistent (`?consistent=true` reads the primary); Raft (KRaft) elects the Kafka controller and partition leaders |
| Distributed systems | Failure scenarios in `scripts/chaos.sh`: broker down, whole Kafka down, service down, database down, poison message, duplicate delivery, replica lag |
| Event-driven architecture | 6 events, 3 producers, 4 consumer groups, manual offset commit, idempotent consumers, retry + dead-letter topic |

## Run

Requires Docker Desktop.

```bash
docker compose up -d --build     # first start takes 1-2 minutes
docker compose ps                # everything "healthy"/"running", kafka-init "exited (0)"
```

Stop: `docker compose down`. Reset all data (needed once after schema changes): `docker compose down -v`.

REST docs: http://localhost:8001/docs · :8002/docs · :8003/docs · :8004/docs.

## Demo

```bash
./demo.sh                          # 3 orders: confirmed / insufficient funds (compensation) / insufficient stock
python3 scripts/loadtest.py        # 55 concurrent orders on 25 items: checks no overselling and money consistency
./scripts/chaos.sh broker          # also: kafka-down | service-down | db-down | poison | duplicate | replica-lag
```

Expected results of the three orders:

| Body | Result |
|---|---|
| `{"customer_id":"alice","product_id":"P-100","quantity":1}` | **CONFIRMED**, stock 5→4, alice 5000→3800 |
| `{"customer_id":"bob","product_id":"P-100","quantity":1}` | **CANCELLED** (insufficient funds), stock reserved then **released** |
| `{"customer_id":"carol","product_id":"P-400","quantity":5}` | **CANCELLED** (insufficient stock), payment never attempted |

Useful endpoints:

* `GET :8001/orders` · `GET :8001/admin/partitions` · `GET :8001/admin/explain/{order_id}` · `GET :8001/stats` · `GET :8001/outbox`
* `GET :8002/products` (replica) · `GET :8002/products?consistent=true` (primary) · `GET :8002/replication`
* `GET :8003/wallets` · `GET :8003/payments` · `GET :8004/notifications` · `GET :8004/stats`
* SQL: `docker compose exec order-db psql -U order -d order_db` (same for `inventory-db`, `payment-db`); Mongo: `docker compose exec notification-db mongosh notification_db`

Full documentation of what was built and why: [`docs/DOCUMENTATION.md`](docs/DOCUMENTATION.md). Talking points and likely questions for the defense: [`docs/DEFENSE.md`](docs/DEFENSE.md).

## Seed data

Products: P-100 Laptop $1200 (5), P-200 Headphones $150 (20), P-300 Keyboard $80 (10), P-400 4K Monitor $300 (2).
Wallets: alice $5000, bob $100, carol $1500.

## Layout

```
docker-compose.yml          3 Kafka brokers + topic init + Kafka UI + 5 databases + 4 services
services/<name>-service/    main.py (REST API, business logic), Dockerfile, requirements.txt
shared/                     events.py (Avro schemas), outbox.py (transactional outbox), consumer.py (retry + DLQ)
infra/postgres/             replication setup for the inventory primary and replica
scripts/                    chaos.sh (failure scenarios), loadtest.py (concurrency test)
db/                         database schemas (SQL dumps, MongoDB collection and indexes)
docs/                       architecture.jpg/.svg (+ make_diagram.py), DEFENSE.md, screenshots/
demo.sh                     basic demo
```
