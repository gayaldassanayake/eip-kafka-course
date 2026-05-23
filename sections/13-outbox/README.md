# Section 13 — Transactional Outbox

> Pattern (modern essential): **Transactional Outbox**

## Scenario

`POST /orders` must do two things:

1. Insert the order into Postgres
2. Publish `order-placed` to Kafka

If you do them in sequence, you have two failure modes:

- DB commits, Kafka publish fails → ghost order, no downstream knows
- Kafka publishes, DB rollback → downstream sees an order that never existed

The **Transactional Outbox** fixes this by writing the message to an `outbox` table *inside the same DB transaction* as the order. A separate **relay** polls the table, publishes to Kafka, and marks rows shipped. Atomicity now comes for free from Postgres.

```
HTTP -> [api] -BEGIN TX-> orders + outbox -COMMIT->
                                                 ↑
                                          [relay polls]
                                                 ↓
                                              Kafka
```

(In production, the relay is usually Debezium with the Postgres CDC connector. We write a tiny polling relay here to see how the wheels actually turn.)

## What you'll learn

- Why "write to DB then publish to Kafka" is broken
- Outbox table schema
- The role of `delivered_at` and the polling query
- Tradeoffs: latency (~poll interval) vs. operational simplicity vs. Debezium-style CDC

## Acceptance criteria

The test:

1. Calls `POST /orders` 10 times.
2. Asserts 10 rows in `orders`.
3. Asserts 10 messages on `order-placed`.
4. Asserts every outbox row is marked `delivered_at NOT NULL` within 5 seconds.

## Topics

```
order-placed  (3 partitions)
```

## Your task

- `internal/outbox/outbox.go` — schema, insert order + outbox in one tx, fetch undelivered, mark delivered
- `cmd/api/main.go` — tiny HTTP server
- `cmd/relay/main.go` — poll loop publishing undelivered rows

## Common pitfalls

- **Polling for `SELECT ... FOR UPDATE SKIP LOCKED`** if you run multiple relays — otherwise they double-publish.
- **Forgetting an index on `delivered_at`** — query gets slower as the table grows.
- **Trying to delete delivered rows immediately** — keeping them lets you retry or audit. A nightly archive job is the usual answer.
