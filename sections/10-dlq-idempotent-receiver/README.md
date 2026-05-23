# Section 10 — Dead Letter Channel + Idempotent Receiver

> EIPs: **Dead Letter Channel**, **Idempotent Receiver**

## Scenario

The payment service occasionally throws transient errors (gateway timeout, rate limit) and very occasionally re-delivers the same payment event because Kafka is at-least-once. You need:

- **Dead Letter Channel** — on transient failure, park the message on a `payments-dlq` topic with retry metadata. A separate retry worker drains it back to the main topic with backoff. Permanent failures (bad input) stay in the DLQ for human review.
- **Idempotent Receiver** — even if Kafka redelivers, charge the customer only once. Persist an idempotency record keyed by event ID.

## Setup

Uncomment the `postgres` service in the root `docker-compose.yml`, then:

```bash
make restart
# psql access: docker exec -it eip-postgres psql -U eip -d eip
```

The test creates the `idempotency` and `payments` tables.

## What you'll learn

- Difference between *transient* (retry) and *permanent* (DLQ-forever) errors
- Idempotency keys at the consumer
- The interplay: idempotency makes retry-with-DLQ safe

## Acceptance criteria

- Publish 20 payment events.
- Consumer is wired so that ~30% of attempts fail transiently the first time.
- Test asserts: every payment ends up with exactly **one** row in `payments`, even after retries.

## Topics

```
payments      (3 partitions)
payments-dlq  (3 partitions)
```

## Your task

- `internal/payments/store.go` — Postgres schema + `MarkProcessed(eventID)` / `IsProcessed(eventID)`
- `cmd/payments/main.go` — consume, check idempotency, "charge", commit
- `cmd/dlq-retry/main.go` — drain DLQ with backoff, republish to `payments`
