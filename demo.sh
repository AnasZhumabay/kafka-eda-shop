#!/usr/bin/env bash
# Defense demo: creates 3 orders that exercise every event path and shows the DB changes.
# Usage: ./demo.sh          (run after `docker compose up -d --build`)
set -e
ORDER=http://localhost:8001; INV=http://localhost:8002; PAY=http://localhost:8003; NOTIF=http://localhost:8004
sql() { docker compose exec -T "$1" psql -U "$2" -d "$3" -c "$4"; }
pause() { echo; read -rp "--- press Enter to continue ---" _; echo; }

show_dbs() {
  echo "=== order_db.orders ==="
  sql order-db order order_db "SELECT left(id,8) AS id, customer_id, product_id, quantity, total_amount, status, reason FROM orders ORDER BY created_at;"
  echo "=== inventory_db.products / reservations ==="
  sql inventory-db inventory inventory_db "SELECT id, name, price, stock FROM products ORDER BY id;"
  sql inventory-db inventory inventory_db "SELECT left(order_id,8) AS order_id, product_id, quantity, amount, status FROM reservations ORDER BY created_at;"
  echo "=== payment_db.wallets / payments ==="
  sql payment-db payment payment_db "SELECT customer_id, balance FROM wallets ORDER BY customer_id;"
  sql payment-db payment payment_db "SELECT left(order_id,8) AS order_id, customer_id, amount, status, reason FROM payments ORDER BY created_at;"
  echo "=== notification_db.notifications (MongoDB) ==="
  docker compose exec -T notification-db mongosh notification_db --quiet --eval \
    'db.notifications.find({}, {_id:0, event_type:1, customer_id:1, channel:1, message:1}).sort({created_at:1}).forEach(d => print(JSON.stringify(d)))'
}

echo "########## INITIAL STATE ##########"; show_dbs; pause

echo "1) alice buys 1 Laptop  -> expected CONFIRMED (stock 5->4, alice 5000->3800)"
curl -s -X POST $ORDER/orders -H 'Content-Type: application/json' -d '{"customer_id":"alice","product_id":"P-100","quantity":1}'; echo
echo "2) bob buys 1 Laptop    -> expected CANCELLED: insufficient funds, stock reserved then RELEASED (compensation)"
curl -s -X POST $ORDER/orders -H 'Content-Type: application/json' -d '{"customer_id":"bob","product_id":"P-100","quantity":1}'; echo
echo "3) carol buys 5 Monitors -> expected CANCELLED: insufficient stock, payment never attempted"
curl -s -X POST $ORDER/orders -H 'Content-Type: application/json' -d '{"customer_id":"carol","product_id":"P-400","quantity":5}'; echo

echo; echo "(orders are accepted immediately with status PENDING - processing continues asynchronously via Kafka)"
sleep 4
echo; echo "########## STATE AFTER EVENT PROCESSING ##########"; show_dbs
