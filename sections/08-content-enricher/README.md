# Section 08 — Content Enricher

> EIP: **Content Enricher**

## Scenario

`order-placed` events carry only `{orderId, userId, amount}` — minimal, lightweight. But downstream needs the shipping address and the user's loyalty tier. Two design choices:

1. Make every consumer call the user-service synchronously per event → slow, fragile, doubles your traffic.
2. Stream the users table into Kafka as a **compacted topic** and keep a *local* cache in each enricher. Look up by `userId` synchronously from memory.

Option 2 is the Content Enricher pattern done the Kafka way. The compacted topic acts like a **KTable** (in Kafka Streams terminology) — Kafka guarantees only the latest value per key survives.

```
orders-thin     ──┐
                  ├──>  [enricher]  ──>  orders-enriched
users (compact)  ─┘    (local map)
```

## What you'll learn

- Log-compacted topics — Kafka's primitive for "current value per key"
- Two consumers in one process: one updates a cache, the other consumes the main stream and reads from the cache
- Why this is much cheaper at scale than per-event RPCs

## Acceptance criteria

- Publish 10 user records to `users` (compacted).
- Publish 10 thin orders to `orders-thin`.
- Enricher merges and publishes 10 enriched orders to `orders-enriched`, each containing the user's address and loyalty tier.

## Topics

```
users             (3 partitions, cleanup.policy=compact)
orders-thin       (3 partitions)
orders-enriched   (3 partitions)
```

The compaction settings are aggressive (low `segment.ms`) so the demo behaves the way the docs claim.

## Your task

- `internal/enrich/cache.go` — a thread-safe `UserCache` populated by a side consumer
- `cmd/enricher/main.go` — start the user consumer + the order consumer, enrich, publish

## Common pitfalls

- **Reading orders before the cache is warm** — your first batch of enrichments will have empty addresses. Solutions: bootstrap the cache to its current end-offset on startup, or buffer orders until the cache has caught up.
- **Forgetting to use `StartOffset: kafka.FirstOffset` for the users consumer** — you'll miss historical user records.
