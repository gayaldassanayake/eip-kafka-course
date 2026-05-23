# Section 01 — Kafka Foundations

> Pattern category: Foundations (not strictly an EIP — the substrate everything else stands on)

## Scenario

You're building the order pipeline for an e-commerce site. Orders flow into Kafka, and downstream services react: warehouse, analytics, email, fraud detection. Before any of that exists, you need the basic plumbing right:

- A **producer** that publishes `order-placed` events.
- A **consumer** that reads them and prints a summary.
- Events for the same `orderId` must always be processed in order.

## What you'll learn

- Topics, partitions, offsets, keys
- Why the message key matters for ordering
- Consumer groups and offset commits
- The difference between "latest" and "earliest" starting offsets

## Acceptance criteria

When `make test SECTION=01` passes, the test will have:

1. Published 50 order events across 10 distinct `orderId`s.
2. Started your consumer and verified that for every `orderId`, the events arrive in the same order they were published.
3. Verified that on consumer restart, processing resumes from the last committed offset (no duplicates, no skips for committed-then-re-read messages).

## Topics

```
order-placed   (3 partitions)
```

Run `./topics.sh` to create it.

## Your task

Fill in the `TODO:` blocks in:

- `internal/orders/orders.go` — the `Order` struct's JSON tags and the partitioning logic
- `cmd/producer/main.go` — wire up a `*kafka.Writer`, partition by `orderId`
- `cmd/consumer/main.go` — wire up a `*kafka.Reader` with a consumer group, commit offsets after processing

## Hints

- Use `github.com/segmentio/kafka-go`.
- For partitioning by key, set `Balancer: &kafka.Hash{}` on the writer and pass the key in `kafka.Message{Key: ...}`.
- For a consumer group, use `kafka.NewReader` with `GroupID` and `Topic` set. Don't set `Partition`.
- Default consumer group commit behavior auto-commits periodically. That's fine for this section. We'll explore manual commits in later sections.

## Common pitfalls

- **Not setting a key** → records round-robin across partitions, ordering across orderIds is lost.
- **Setting `Partition` *and* `GroupID`** → kafka-go panics. Use one or the other.
- **Starting from `kafka.LastOffset` when you wanted history** → consumer sees nothing. For a fresh group reading historical data, use `kafka.FirstOffset`.

## Running manually

```bash
./topics.sh

# Terminal 1 — start consumer
go run ./cmd/consumer

# Terminal 2 — publish a few orders
go run ./cmd/producer
```
