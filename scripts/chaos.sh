#!/usr/bin/env bash
# Failure scenarios for the defense. Usage: ./scripts/chaos.sh <scenario>
#   broker        one Kafka broker dies          -> cluster keeps working (replication + leader election)
#   kafka-down    whole Kafka unavailable        -> orders still accepted, outbox buffers, nothing lost
#   service-down  payment-service is down        -> order waits in Kafka, finishes after restart
#   db-down       payment database is down       -> consumer retries the same message, nothing lost
#   poison        a malformed message            -> retried 3x, then moved to the dead-letter topic
#   duplicate     an event is delivered twice    -> idempotent consumer applies it once
#   replica-lag   replica is behind the primary  -> eventual consistency vs ?consistent=true
set -u
cd "$(dirname "$0")/.."
ORDER=http://localhost:8001; INV=http://localhost:8002
dc() { docker compose "$@"; }
say() { printf '\n\033[1m>>> %s\033[0m\n' "$*"; }
new_order() {  # prints the order id
  curl -s -X POST $ORDER/orders -H 'Content-Type: application/json' \
    -d "{\"customer_id\":\"${1:-alice}\",\"product_id\":\"${2:-P-200}\",\"quantity\":1}" |
    python3 -I -c 'import json,sys;print(json.load(sys.stdin)["id"])'
}
status() { curl -s $ORDER/orders/$1 | python3 -I -c 'import json,sys;print(json.load(sys.stdin)["status"])'; }
wait_status() {  # wait_status <id> <status> [seconds]
  for _ in $(seq 1 "${3:-40}"); do [ "$(status "$1")" = "$2" ] && { echo "order $1 -> $2"; return 0; }; sleep 1; done
  echo "order $1 is still $(status "$1") (expected $2)"; return 1
}
describe() { dc exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --describe --topic "$1" | grep Partition:; }
wait_kafka() { for _ in $(seq 1 60); do dc exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --list >/dev/null 2>&1 && return 0; sleep 2; done; }

case "${1:-}" in
broker)
  say "Topic 'orders' before (Leader / Replicas / Isr per partition)"; describe orders
  say "Stopping broker kafka-2"; dc stop kafka-2 >/dev/null; sleep 8
  describe orders
  say "Creating an order while one broker is down (min.insync.replicas=2 is still satisfied)"
  ID=$(new_order); wait_status "$ID" CONFIRMED
  say "Starting kafka-2 again: it catches up and rejoins the ISR"; dc start kafka-2 >/dev/null; sleep 15; describe orders ;;
kafka-down)
  say "Stopping kafka-2 and kafka-3 (no Raft quorum, no leaders)"; dc stop kafka-2 kafka-3 >/dev/null
  say "Creating an order: the API still answers 202 because the event goes to the outbox table"
  ID=$(new_order); sleep 3
  echo "order status: $(status "$ID")   outbox: $(curl -s $ORDER/outbox)"
  say "Starting the brokers again: the relay drains the outbox"; dc start kafka-2 kafka-3 >/dev/null
  wait_kafka; wait_status "$ID" CONFIRMED 90; echo "outbox: $(curl -s $ORDER/outbox)" ;;
service-down)
  say "Stopping payment-service"; dc stop payment-service >/dev/null
  ID=$(new_order); sleep 5; echo "order status: $(status "$ID")  (StockReserved waits in Kafka)"
  say "Starting payment-service: it resumes from its committed offset"; dc start payment-service >/dev/null
  wait_status "$ID" CONFIRMED 60 ;;
db-down)
  say "Stopping payment-db"; dc stop payment-db >/dev/null
  ID=$(new_order); sleep 6; echo "order status: $(status "$ID")"
  dc logs --tail=3 payment-service 2>&1 | grep -i transient | tail -1
  say "Starting payment-db: the consumer retried the same message, so nothing was lost"; dc start payment-db >/dev/null
  wait_status "$ID" CONFIRMED 60 ;;
poison)
  say "Sending a malformed message (not Avro, no event_type header) to topic 'inventory'"
  echo "garbage-not-avro" | dc exec -T kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:29092 --topic inventory
  sleep 12
  dc logs --tail=60 order-service 2>&1 | grep -E "cannot process|POISON" | tail -4
  say "Dead-letter topic:"
  dc exec -T kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:29092 --topic dead-letters \
    --from-beginning --max-messages 1 --timeout-ms 15000 --property print.headers=true 2>&1 | grep -v "^Processed" | head -3
  say "The pipeline keeps working: new order"; ID=$(new_order); wait_status "$ID" CONFIRMED ;;
duplicate)
  say "Re-delivering the last OrderCreated event (same event_id) by un-marking it in the outbox"
  dc exec -T order-db psql -U order -d order_db -qc "UPDATE outbox SET published_at=NULL WHERE id=(SELECT max(id) FROM outbox)"
  sleep 4
  dc logs --tail=30 inventory-service 2>&1 | grep -E "duplicate" | tail -2
  echo "reservations: $(curl -s "$INV/reservations?consistent=true" | python3 -I -c 'import json,sys;print(len(json.load(sys.stdin)))') (unchanged: the duplicate was ignored)" ;;
replica-lag)
  dc exec -T inventory-db-replica psql -U inventory -d inventory_db -qc "ALTER SYSTEM SET recovery_min_apply_delay='8s'" -c "SELECT pg_reload_conf()" >/dev/null
  say "Replica now applies WAL 8 seconds late. Restock P-300 by +50 on the primary"
  before=$(curl -s "$INV/products?consistent=true" | python3 -I -c 'import json,sys;print([p["stock"] for p in json.load(sys.stdin) if p["id"]=="P-300"][0])')
  curl -s -X POST $INV/products/P-300/restock -H 'Content-Type: application/json' -d '{"quantity":50}' >/dev/null
  get() { curl -s "$INV/products$1" | python3 -I -c 'import json,sys;print([p["stock"] for p in json.load(sys.stdin) if p["id"]=="P-300"][0])'; }
  echo "stock before: $before"
  echo "read from replica (default)        : $(get '')   <- stale, eventual consistency"
  echo "read from primary (?consistent=true): $(get '?consistent=true')   <- read-your-writes"
  sleep 9; echo "replica after 9 s                  : $(get '')   <- caught up"
  dc exec -T inventory-db-replica psql -U inventory -d inventory_db -qc "ALTER SYSTEM RESET recovery_min_apply_delay" -c "SELECT pg_reload_conf()" >/dev/null ;;
*) sed -n '2,10p' "$0"; exit 1 ;;
esac
