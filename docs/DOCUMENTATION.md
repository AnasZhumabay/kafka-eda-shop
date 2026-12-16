# Project documentation

Event-driven e-shop on Apache Kafka. This document explains **what was built, how it works, where it is in the code, and how to check it**. Short versions: [`README.md`](../README.md) (overview and run) and [`DEFENSE.md`](DEFENSE.md) (talking points for the defense).

## 1. What the system does

A customer places an order. Four independent services process it without calling each other:

1. **Order Service** accepts the order and keeps its status.
2. **Inventory Service** reserves stock.
3. **Payment Service** charges the customer's wallet.
4. **Notification Service** stores an e-mail/SMS message for every event.

If payment fails, Inventory gives the stock back (a *compensating action*). The services communicate only through **Apache Kafka** events. Every service owns its own database.

The goal of the project is not the shop itself but the data-intensive-application concepts around it: replication, partitioning, transactions, consistency, encoding, failure handling and event-driven design. Section 6 maps each exam topic to its implementation.

## 2. Architecture

![architecture](architecture.jpg)

| Component | Technology | Port | Role |
|---|---|---|---|
| Order Service | Python, FastAPI | 8001 | REST API, order lifecycle |
| Inventory Service | Python, FastAPI | 8002 | stock, reservations, compensation |
| Payment Service | Python, FastAPI | 8003 | wallets, payments |
| Notification Service | Python, FastAPI | 8004 | notification log |
| Kafka cluster | Apache Kafka 3.8, KRaft, 3 brokers | 9092, 9094, 9095 | message broker |
| Kafka UI | provectuslabs/kafka-ui | 8085 | inspect topics, messages, consumers |
| `order_db` | PostgreSQL 16 | 5436 | orders (hash-partitioned) |
| `inventory_db` | PostgreSQL 16 primary | 5434 | products, reservations |
| `inventory_db` replica | PostgreSQL 16 hot standby | 5437 | read-only copy |
| `payment_db` | PostgreSQL 16 | 5435 | wallets, payments |
| `notification_db` | MongoDB 7 | 27017 | notifications |

Everything starts with one command (`docker compose up -d --build`). `kafka-init` creates the topics and exits.

### Code layout

```
docker-compose.yml          the whole system
services/<name>-service/    main.py (API + business logic), Dockerfile, requirements.txt
shared/events.py            Avro schemas, encode/decode, event factory
shared/outbox.py            transactional outbox table, enqueue, relay thread
shared/consumer.py          consumer loop: manual commit, retry, dead-letter topic
infra/postgres/             primary and replica setup scripts
db/                         database schemas
scripts/                    chaos.sh (failures), loadtest.py (concurrency)
demo.sh                     basic demo
```

`shared/` is copied into every service image at build time (the Docker build context is the repository root). The shared code removes duplication; each service still has its own process, image and database.

## 3. Kafka

* **3 brokers**, each both broker and controller (**KRaft** mode, so no ZooKeeper). Controller metadata is replicated with the **Raft** consensus protocol, which needs a majority (2 of 3).
* **Topics** (created by `kafka-init`):

| Topic | Partitions | Replicas | Events |
|---|---|---|---|
| `orders` | 3 | 3 | `OrderCreated` |
| `inventory` | 3 | 3 | `StockReserved`, `StockRejected`, `StockReleased` |
| `payments` | 3 | 3 | `PaymentCompleted`, `PaymentFailed` |
| `dead-letters` | 1 | 3 | messages that could not be processed |

* `min.insync.replicas=2` on every topic and producers use `acks=all`: a write is confirmed only when at least 2 replicas have it. One broker can fail without data loss or downtime.
* **Message key** is `order_id`. Kafka hashes the key to choose a partition, so all events of one order share a partition and keep their order, while different orders are processed in parallel.
* Auto-creation of topics is off, so a typo in a topic name fails loudly.

### Who produces and consumes what

| Service | Produces | Consumes (consumer group = service name) |
|---|---|---|
| Order | `OrderCreated` → `orders` | `inventory`, `payments` |
| Inventory | `StockReserved`, `StockRejected`, `StockReleased` → `inventory` | `orders`, `payments` |
| Payment | `PaymentCompleted`, `PaymentFailed` → `payments` | `inventory` |
| Notification | nothing | `orders`, `inventory`, `payments` |

## 4. Events and encoding

All events share an envelope; the `data` part depends on the type.

```
event_id     uuid, unique per event (used for idempotency)
event_type   name of the event
occurred_at  ISO timestamp
source       service that produced it
data         payload (below)
```

| Event | `data` fields |
|---|---|
| `OrderCreated` | order_id, customer_id, product_id, quantity |
| `StockReserved` | order_id, customer_id, product_id, quantity, product_name, unit_price, total_amount |
| `StockRejected` | order_id, customer_id, product_id, quantity, reason |
| `StockReleased` | order_id, customer_id, product_id, quantity, reason |
| `PaymentCompleted` | payment_id, order_id, customer_id, amount |
| `PaymentFailed` | payment_id, order_id, customer_id, amount, reason |

**Encoding: Avro** (`shared/events.py`). There is one Avro schema per event type. A message on the wire is:

* key: `order_id` (string)
* header `event_type`: tells the consumer which schema to use
* value: Avro binary (schemaless encoding: only values, no field names)

Why Avro: binary and compact, an explicit schema, and a wrong field type fails when the event is **encoded**, so a malformed event never reaches Kafka. Schema evolution works by adding a field with a default value. The REST APIs use JSON. In production the schemas would live in a Schema Registry; here they are shared as code. Kafka UI shows the value as unreadable text, which is expected for a binary format.

## 5. How an order flows

```
Client ── POST /orders ──► Order Service
   1. one DB transaction: INSERT order (PENDING) + INSERT outbox row (OrderCreated)
   2. API answers 202 Accepted
   3. outbox relay publishes OrderCreated ──► topic orders

Inventory Service (consumes orders)
   4. one DB transaction: lock product row, check stock
        enough  → stock -= qty, reservation RESERVED, outbox row StockReserved
        not     → outbox row StockRejected
   5. relay publishes ──► topic inventory

Payment Service (consumes inventory, StockReserved only)
   6. one DB transaction: lock wallet, check balance
        enough  → balance -= amount, payment COMPLETED, outbox row PaymentCompleted
        not     → payment FAILED, outbox row PaymentFailed
   7. relay publishes ──► topic payments

Order Service (consumes inventory and payments)
   8. StockReserved → STOCK_RESERVED
      PaymentCompleted → CONFIRMED
      StockRejected or PaymentFailed → CANCELLED (with the reason)

Inventory Service (consumes payments)
   9. PaymentCompleted → reservation COMMITTED
      PaymentFailed    → compensation: stock += qty, reservation RELEASED, outbox row StockReleased

Notification Service (consumes all three topics)
  10. one message document per event in MongoDB
```

Order status machine: `PENDING → STOCK_RESERVED → CONFIRMED`, `PENDING → CANCELLED` (no stock), `STOCK_RESERVED → CANCELLED` (payment failed). Status updates are guarded with `WHERE status IN (...)`, so a late or repeated event cannot move an order backwards.

This is a **choreography saga**: there is no central coordinator, each service reacts to events and publishes new ones. The saga replaces a distributed transaction: each step is a local ACID transaction and a failure is repaired by a compensating step instead of a rollback across services.

The three demo orders and their results:

| Order | Result |
|---|---|
| alice buys 1 laptop ($1200, wallet $5000) | CONFIRMED |
| bob buys 1 laptop (wallet $100) | stock reserved, payment fails, stock **released**, CANCELLED |
| carol buys 5 monitors (only 2 in stock) | CANCELLED, payment never attempted |

## 6. The exam topics, one by one

### 6.1 Data models and query languages

* **Relational (PostgreSQL)** for data with relations and invariants: orders, products, reservations, wallets, payments. Constraints enforce rules in the database itself (`stock >= 0`, `balance >= 0`, `quantity > 0`, unique `payments.order_id`).
* **Document (MongoDB)** for notifications: self-contained documents with a flexible shape, append-heavy, no joins.
* **Queries:** SQL `GROUP BY` and a window function `RANK() OVER (ORDER BY sum(total_amount) DESC)` in `GET :8001/stats`; a MongoDB aggregation pipeline (`$group`, `$project`, `$sort`) in `GET :8004/stats`.
* Schemas: [`db/`](../db).

### 6.2 Storage and retrieval

| Index / structure | Where | Why |
|---|---|---|
| B-tree primary keys | all tables | lookup by id |
| `(customer_id, created_at DESC)` | `orders` | "orders of a customer, newest first" |
| partial index `outbox (id) WHERE published_at IS NULL` | every outbox | only pending rows are indexed, so it stays tiny |
| unique index `event_id` | MongoDB `notifications` | duplicate events are rejected |
| `(customer_id, created_at)` and `order_id` | MongoDB `notifications` | customer and order lookups |

Storage facts to know: PostgreSQL is a B-tree heap plus a **write-ahead log (WAL)**; the replica is fed from that same WAL. Kafka stores each partition as an append-only log split into segments. `GET :8001/admin/explain/{id}` shows a real query plan.

### 6.3 Replication

**PostgreSQL (inventory).** `inventory-db` is the primary, `inventory-db-replica` is a hot standby created with `pg_basebackup -R` and fed by **asynchronous streaming replication** (`infra/postgres/`). The Inventory Service writes and handles events on the primary and serves `GET /products` and `GET /reservations` from the replica (response header `X-Served-By` tells which node answered). If the replica is unreachable the read falls back to the primary (`read_query` in `services/inventory-service/main.py`). `GET :8002/replication` shows the WAL sender state on the primary and the replay position on the replica.

Because replication is asynchronous, the replica can be slightly behind: reads from it are **eventually consistent**. `?consistent=true` reads from the primary (read-your-writes). `./scripts/chaos.sh replica-lag` injects an 8-second replay delay (`recovery_min_apply_delay`) and shows the difference: after restocking +50, the replica still returns the old number, the primary returns the new one, then the replica catches up. Synchronous replication would remove the staleness at the cost of write latency and availability.

**Kafka.** Every partition has 3 replicas: one leader and followers; the **ISR** (in-sync replicas) is the set that is fully caught up. With `acks=all` and `min.insync.replicas=2` a message survives the loss of one broker. `./scripts/chaos.sh broker` stops a broker, shows leaders moving and the ISR shrinking to 2, creates an order that still completes, and shows the broker rejoining.

### 6.4 Partitioning

* **Kafka:** 3 partitions per topic, key `order_id`.
* **PostgreSQL:** `orders` is **HASH-partitioned** by `id` into 4 partitions (`orders_p0` to `orders_p3`, declared in `SCHEMA` of `services/order-service/main.py`). The primary key must contain the partition key, which it does. A lookup by id is routed to one partition (**partition pruning**): `GET :8001/admin/explain/{id}` shows `Index Scan using orders_pN_pkey on orders_pN`. `GET :8001/admin/partitions` shows how the rows are spread. Trade-off: a query by customer must check all partitions (each has its own local index).
* Hash was chosen because order ids are random UUIDs (even spread, no hotspot). Range partitioning by date would suit archiving better.
* This is partitioning inside one PostgreSQL server. True sharding would place partitions on different servers (for example with Citus or routing by `hash(order_id)` in the application).

### 6.5 Transactions

* **Local ACID transactions** in every handler (one `with db() as conn` block).
* **Transactional outbox** (`shared/outbox.py`). Publishing to Kafka after a DB commit is unsafe: if the process dies between the two steps, the event is lost. Instead the event is written to an `outbox` table **in the same transaction** as the business change. A relay thread then reads pending rows (`SELECT … FOR UPDATE SKIP LOCKED`), publishes them with `acks=all`, and only after Kafka confirms marks them published. If Kafka is down the rows wait. Delivery is **at-least-once**, so consumers must be idempotent.
* **Pessimistic locking:** `SELECT … FOR UPDATE` on the product row (Inventory) and the wallet row (Payment) serialises concurrent orders, so stock and balances cannot go negative.
* **Saga with compensation** (section 5) instead of two-phase commit, which blocks when the coordinator fails and couples availability of all participants.
* **Idempotency in two places:** the `Idempotency-Key` header on `POST /orders` makes a client retry return the original order instead of creating a second one; and every consumer records `event_id` in a `processed_events` table (MongoDB: unique index) inside the same transaction, so a redelivered event does nothing.

### 6.6 Consistency and consensus

* **Inside one service:** strong consistency (single-node ACID).
* **Between services:** eventual consistency. `POST /orders` returns **202 Accepted** because the final outcome is not known yet; the order is `PENDING` and becomes `CONFIRMED` or `CANCELLED` shortly after.
* **Delivery guarantee:** at-least-once delivery (outbox plus offsets committed only after processing) combined with idempotent consumers gives effectively-once processing.
* **Ordering:** guaranteed per key within one topic. Events of one order that travel through different topics can interleave, so handlers are written to tolerate that (status guards, see section 5).
* **Consensus:** Kafka KRaft uses Raft to elect the controller and keep metadata. It needs 2 of 3 nodes. This is used and demonstrated, not implemented by us.
* **CAP view:** Kafka with `acks=all` and `min.insync.replicas=2` prefers consistency (it refuses writes without enough replicas); the outbox keeps the API available for clients. Replica reads prefer availability and may be stale.

### 6.7 Distributed-systems failures

`shared/consumer.py` distinguishes two kinds of consumer errors:

* **Transient** (database unreachable): the **same message is retried** after a pause, forever. The offset is not committed, so nothing is skipped.
* **Poison message** (cannot be decoded, handler bug): retried 3 times, then copied to the **`dead-letters`** topic with the error, the source topic and the service in headers, and the offset is committed so the partition moves on.

| Failure | Behaviour | Command |
|---|---|---|
| One Kafka broker down | leaders move, ISR shrinks, writes continue | `./scripts/chaos.sh broker` |
| All Kafka unavailable | API still answers 202; events wait in the outbox (`GET :8001/outbox`) and are sent after recovery | `./scripts/chaos.sh kafka-down` |
| A service is down | its events wait in Kafka; it resumes from its committed offset | `./scripts/chaos.sh service-down` |
| A database is down | consumer retries the same message | `./scripts/chaos.sh db-down` |
| Malformed message | 3 attempts, then `dead-letters`; pipeline continues | `./scripts/chaos.sh poison` |
| Duplicate delivery | ignored by `processed_events` | `./scripts/chaos.sh duplicate` |
| Replica behind | stale read vs `?consistent=true` | `./scripts/chaos.sh replica-lag` |
| Hot-row contention | serialised by row lock, invariants hold | `python3 scripts/loadtest.py` |

### 6.8 Event-driven architecture

Six business events, three producers, four consumer groups, a dead-letter topic. Properties: loose coupling (a service can be added by subscribing to a topic), buffering (Kafka absorbs bursts and outages), replay (offsets can be reset), per-order ordering (key), idempotent consumers, atomic publication (outbox).

## 7. Results of the tests that were run

* **End-to-end saga** on a clean start: alice CONFIRMED, bob CANCELLED (compensation), carol CANCELLED.
* **Concurrency test** (`scripts/loadtest.py`): 55 simultaneous orders for a product with 25 in stock. Result: 25 CONFIRMED and 30 CANCELLED, stock went 25 → 0, money spent $7,500 = 25 × $300, every order reached a final state. Orders were accepted at about 356 per second (p95 latency 72 ms) and the whole saga finished in about 2.2 seconds. The script checks the invariants in the databases, not just the API replies.
* **All seven failure scenarios** completed as described in the table above.

## 8. REST API summary

| Service | Endpoints |
|---|---|
| Order (8001) | `POST /orders`, `GET /orders`, `GET /orders/{id}`, `GET /stats`, `GET /outbox`, `GET /admin/partitions`, `GET /admin/explain/{id}` |
| Inventory (8002) | `GET /products`, `POST /products/{id}/restock`, `GET /reservations`, `GET /replication`, `GET /outbox` |
| Payment (8003) | `GET /wallets`, `POST /wallets/{id}/topup`, `GET /payments`, `GET /outbox` |
| Notification (8004) | `GET /notifications`, `GET /stats` |

Interactive docs: `http://localhost:800X/docs`. Every service also has `GET /health`.

## 9. How to run and check

```bash
docker compose up -d --build        # start everything (about 1-2 minutes)
docker compose ps                   # all healthy, kafka-init exited (0)
./demo.sh                           # the three demo orders and the databases
python3 scripts/loadtest.py         # concurrency and consistency test
./scripts/chaos.sh broker           # and the other scenarios
docker compose down -v              # stop and delete all data
```

After a schema change, use `docker compose down -v` once, because existing volumes keep the old schema.

## 10. Design decisions and trade-offs

| Decision | Reason | Cost |
|---|---|---|
| Choreography saga | decoupled services, no coordinator to fail | the flow is spread over services; eventual consistency |
| Database per service | independent schemas and scaling | no cross-service joins or transactions |
| Outbox instead of publishing after commit | no lost events | extra table and relay thread, a small publish delay (about 0.2 s polling) |
| Avro instead of JSON | compact, schema-checked | not human-readable; schemas shared as code |
| Async replication | fast writes | stale replica reads (mitigated with `?consistent=true`) |
| Hash partitioning on `id` | even spread | queries by customer visit all partitions |
| One consumer thread per service | simple and ordered | throughput limited per instance; scaling means more instances (up to 3 per group, one per partition) |

## 11. Known limitations

* One PostgreSQL primary per service and manual failover (a production setup would use Patroni).
* MongoDB runs as a single node (a replica set would be the next step).
* Avro schemas are shared as code, not through a Schema Registry.
* One outbox relay thread per service; several relays would need care to preserve per-key order.
* The shop is simplified: one product per order, a mock wallet instead of a payment gateway, no authentication, development passwords.
* Partitioning is inside one PostgreSQL server, not sharding across servers.
