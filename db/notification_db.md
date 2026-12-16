# notification_db (MongoDB 7)

Collection `notifications`, one document per consumed event:

```json
{
  "event_id": "uuid of the event (unique)",
  "event_type": "OrderCreated | StockReserved | StockRejected | StockReleased | PaymentCompleted | PaymentFailed",
  "order_id": "uuid",
  "customer_id": "alice",
  "channel": "email | sms",
  "message": "text sent to the customer",
  "created_at": "ISODate"
}
```

Indexes (created by the service on startup):

| Index | Purpose |
|---|---|
| `event_id` unique | idempotent consumer: a redelivered event is rejected |
| `customer_id` + `created_at` descending | latest notifications of a customer |
| `order_id` | notifications of one order |
