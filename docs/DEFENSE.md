# Defense guide

## 30-second pitch
An order goes through four services. Each service owns its database and they never call each other: they exchange events through Kafka. Order → Inventory (reserve stock) → Payment (charge wallet) → Order (confirm). If payment fails, Inventory releases the stock (compensation). Notification listens to everything. The system is built so that any single component can fail without losing an order.

## Architecture decisions (why this, not that)
| Decision | Why | Trade-off |
|---|---|---|
| Event-driven choreography instead of REST calls | Services are decoupled; a slow/dead service does not block the others; Kafka buffers | Harder to see the whole flow; eventual consistency |
| Database per service | Independent schemas and scaling; no shared-DB coupling | No cross-service joins/transactions → saga |
| PostgreSQL for orders/stock/money | ACID, constraints (`stock >= 0`, `balance >= 0`), row locks | Scales vertically; scale reads with replicas, writes by partitioning |
| MongoDB for notifications | Documents with a flexible shape, append-heavy, no relations | Weaker transactions (not needed here) |
| Kafka, not RabbitMQ | Durable replicated log, replay, per-key ordering, consumer groups | Heavier to run |
| Avro | Compact binary, explicit schema, rejects wrong types at the producer | Not human-readable in Kafka UI; needs the schema (here shared in `shared/events.py`; a Schema Registry is the production step) |

## Data models, query languages, storage
* Relational: `orders`, `products`, `reservations`, `wallets`, `payments`. Document: `notifications`.
* SQL: `GET :8001/stats` (GROUP BY + `RANK() OVER`). Mongo: `GET :8004/stats` (`$group`, `$sort`).
* Indexes: PKs (B-tree), `orders (customer_id, created_at DESC)` for "my orders", partial index `outbox (id) WHERE published_at IS NULL` (small, only pending rows), unique Mongo index on `event_id` (idempotency).
* Show a plan: `GET :8001/admin/explain/<order_id>` → the planner reads **one** partition (`orders_pN_pkey`).
* Storage engine facts: PostgreSQL = B-tree + WAL (write-ahead log, which is also what the replica streams); Kafka = append-only segment log; MongoDB = WiredTiger.

## Encoding
Events: Avro binary, one schema per event type, key = `order_id`, `event_type` in a header. Show with Kafka UI (http://localhost:8085 → topic → message: binary value, header `event_type`). REST: JSON. Schema evolution: add a field with a default (backward compatible); in production keep schemas in a registry.

## Replication
* **PostgreSQL**: inventory-db is a primary; `inventory-db-replica` streams its WAL (asynchronous streaming replication, `GET :8002/replication` shows `state=streaming`, lag).
* Reads go to the replica, writes and event handling to the primary. If the replica is down, reads fall back to the primary.
* Asynchronous means the replica can be behind: **eventual consistency**. Demo: `./scripts/chaos.sh replica-lag` (replica returns the old stock, `?consistent=true` returns the new one, then it catches up).
* Synchronous replication (`synchronous_standby_names`) would remove the lag at the cost of write latency and availability.
* **Kafka**: every partition has 3 replicas (one leader), `min.insync.replicas=2`, producers use `acks=all`. Show with `./scripts/chaos.sh broker`.
* MongoDB would use a replica set; Postgres automatic failover would need Patroni/repmgr (not implemented, but the replica can be promoted with `pg_promote()`).

## Partitioning
* **Kafka**: 3 partitions per topic, key = `order_id` → all events of one order go to one partition (ordering), different orders are processed in parallel by consumers in the same group.
* **PostgreSQL**: `orders` is HASH-partitioned by `id` into 4 partitions. `GET :8001/admin/partitions` shows how rows are spread. Lookup by id → partition pruning. A query by customer must check all partitions (local indexes). Hash is chosen because order ids are random UUIDs (even spread, no hotspot); range by date would be better for archiving.
* Real sharding across servers would put the partitions on different nodes (Citus or application-level routing by `hash(order_id)`).

## Transactions
* ACID inside one service: e.g. Payment does wallet check/debit + payment row + processed event + outbox event in **one** transaction.
* **Transactional outbox**: the order and its `OrderCreated` event are written in one transaction; a relay thread publishes pending rows and marks them. Without it, "DB commit then publish" can lose the event if the process dies between the two steps. Show: `./scripts/chaos.sh kafka-down` (API still answers 202, `GET :8001/outbox` shows `pending: 1`, drains after Kafka returns).
* Concurrency control: `SELECT … FOR UPDATE` on the product row serialises concurrent reservations → no overselling. Proof: `python3 scripts/loadtest.py`.
* **Saga** (distributed transaction without 2PC): each step is a local transaction; failure triggers a compensating action (`PaymentFailed` → `StockReleased`).
* Idempotency: `Idempotency-Key` header on `POST /orders` (client retries), `processed_events` table / unique `event_id` (event redelivery).

## Consistency and consensus
* Inside a service: strong consistency (single-node ACID, serialisable enough thanks to row locks).
* Between services: eventual consistency — an order is `PENDING` first and becomes `CONFIRMED` later. The API returns **202 Accepted**.
* Delivery semantics: at-least-once (outbox + manual offset commit) + idempotent consumers = effectively-once processing.
* Consensus: Kafka KRaft uses **Raft**; 3 controllers need a majority (2) to elect a leader and keep metadata. With 2 of 3 brokers down the cluster loses its quorum; `kafka-down` shows the system still accepts orders.
* CAP: Kafka with `acks=all` + `min.insync.replicas=2` prefers consistency (rejects writes without enough replicas); the outbox restores availability for the client. The replica read path prefers availability (stale reads allowed).

## Distributed-systems failures (each has a command)
| Failure | What happens | Command |
|---|---|---|
| One broker dies | Leaders move, ISR shrinks to 2, writes continue | `./scripts/chaos.sh broker` |
| All of Kafka unavailable | Orders accepted, events wait in the outbox | `./scripts/chaos.sh kafka-down` |
| A service is down | Its events wait in Kafka, it resumes from its committed offset | `./scripts/chaos.sh service-down` |
| A database is down | Consumer retries the same message, nothing skipped | `./scripts/chaos.sh db-down` |
| Malformed message | 3 attempts, then `dead-letters` with the error in headers | `./scripts/chaos.sh poison` |
| Duplicate delivery | Ignored by `processed_events` | `./scripts/chaos.sh duplicate` |
| Replica behind | Stale read vs `?consistent=true` | `./scripts/chaos.sh replica-lag` |
| Hot-row contention | Serialised by row lock, invariants hold | `python3 scripts/loadtest.py` |

## Known limitations (be honest, say how you would fix them)
* Single PostgreSQL primary per service; failover is manual (use Patroni).
* Notification MongoDB is a single node (use a replica set).
* The outbox relay is one thread per service; several relays would use `FOR UPDATE SKIP LOCKED` (already in the query) but per-key ordering needs care.
* Avro schemas are shared as code, not through a Schema Registry.
* Services run as one container each; scaling consumers needs more instances (up to 3 per group, one per partition).
* No authentication; passwords are development defaults.

## Likely questions
* *Why 202 and not 201?* The order is accepted, the outcome is not known yet.
* *What if the service crashes after the DB commit?* The event is already in the outbox; the relay sends it after restart.
* *What if Kafka delivers twice?* `processed_events` makes the handler a no-op.
* *Why key = order_id?* Ordering per order, same partition for all its events.
* *Why not 2PC?* It blocks on coordinator failure and couples availability; saga trades isolation for availability.
* *How to scale?* Add partitions and consumer instances, read replicas, partition/shard the order table, move to a Schema Registry.
