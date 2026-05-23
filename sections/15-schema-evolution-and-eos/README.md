# Section 15 — Schema Evolution + Exactly-Once (Capstone)

> Patterns (modern essentials): **Schema Evolution**, **Idempotent Producer + Transactions**

## Scenario

The order pipeline has been running for a while. Now product wants a `currency` field on `order-placed`. You need to add it without breaking the consumers running v1.

Then, you want to harden the pipeline so a downstream re-publish (read from topic A, write to topic B) is **exactly-once** end-to-end: no duplicates on the output topic even if the consumer crashes mid-batch.

## Part A — Schema Evolution

Schemas live in `schemas/`:

```
schemas/order-placed.v1.json   # original, no currency
schemas/order-placed.v2.json   # adds optional currency
```

Compatibility rules to follow:

- **Backward compatible** (new consumer can read old events) — required if you upgrade consumers first.
- **Forward compatible** (old consumer can read new events) — required if you upgrade producers first.
- **Fully compatible** = both.

For JSON Schema, the practical rules:

- Adding an *optional* field is fully compatible (consumers ignore unknown fields, producers don't have to send them).
- Adding a *required* field is **not** backward compatible — old events without it fail validation.
- Removing a field is **not** forward compatible — old consumers may rely on it.

We add `currency` as **optional** in v2.

## Part B — Exactly-Once

When you do "read from `order-placed`, write to `order-enriched`, commit offset":

- At-least-once: if the consumer crashes between writing and committing, you re-process and double-publish.
- Exactly-once: wrap the *write* and the *offset commit* in a Kafka transaction. With `isolation.level=read_committed` on downstream consumers, they never see the duplicates from aborted transactions.

`kafka-go` exposes this via `Writer.Transport` + `kafka.Transaction` primitives. We use the simpler `Writer` with `RequiredAcks: kafka.RequireAll` + idempotent producer enabled, and a manual offset commit *after* the write succeeds — a "close approximation" appropriate for learning. The README explains the leftover gap (the consumer's own offset write is not in the same transaction; full EOS in Go requires careful use of the lower-level transactional API).

## Acceptance criteria

- A producer publishes both v1 (no currency) and v2 (with currency) events.
- The consumer validates payloads against v2; both pass because `currency` is optional.
- The "exactly-once-ish" repuublisher reads `order-placed`, multiplies amount by tax, writes `order-enriched`. The test asserts that for the same input it produces exactly one output per input, even if you publish duplicates.

## Topics

```
order-placed     (3 partitions)
order-enriched   (3 partitions)
```

## Your task

- `internal/orders/orders.go` — typed order + validator using `santhosh-tekuri/jsonschema`
- `schemas/order-placed.v1.json`, `.v2.json` — the two schemas
- `cmd/producer/main.go` — publishes a mix of v1 and v2 payloads
- `cmd/consumer/main.go` — validates, transforms, re-publishes idempotently with manual offset commits
