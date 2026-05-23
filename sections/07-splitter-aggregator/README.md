# Section 07 — Splitter + Aggregator

> EIPs: **Splitter**, **Aggregator**

## Scenario

An order is a `{orderId, lineItems[]}` — and the warehouse picks each line item individually. We need to:

1. **Split** an `order-placed` event into one `pick-task` per line item.
2. After each pick is confirmed (`pick-confirmed`), **aggregate** confirmations and emit `order-ready-to-ship` only when *all* picks for that order are in.

Pipeline:

```
order-placed  →  [splitter]   →  pick-tasks
                                ↓
                          (warehouse pickers, simulated)
                                ↓
                              pick-confirmed
                                ↓
                            [aggregator]  →  order-ready-to-ship
```

Aggregation in Kafka is *always* about state: you need to remember "I've seen 3 of 5 picks for ORD-42." The state can live in memory (this section), a KTable (Kafka Streams in Java), Redis, or a database.

## What you'll learn

- Splitting one message into many
- Stateful aggregation keyed by correlation id (`orderId`)
- A "completion condition" — when do we emit the aggregate?
- Timeout handling — what if a pick never confirms?

## Acceptance criteria

- Publish 5 orders with line counts of `2, 3, 1, 4, 2`.
- Splitter emits `2+3+1+4+2 = 12` pick tasks.
- Test simulates pick confirmations.
- Aggregator emits exactly 5 `order-ready-to-ship` events, each carrying the full picked-line-count.

## Topics

```
order-placed         (3 partitions)
pick-tasks           (3 partitions)
pick-confirmed       (3 partitions)
order-ready-to-ship  (3 partitions)
```

## Your task

- `internal/orders/orders.go` — order, pick-task, pick-confirmed types
- `cmd/splitter/main.go` — split orders into pick-tasks
- `cmd/aggregator/main.go` — keep an in-memory map `orderId -> seenCount`, emit when complete

## Common pitfalls

- **Partitioning the confirmations by `taskId` rather than `orderId`** — your aggregator instances won't see all confirmations for a given order. Always partition aggregated streams by the *aggregation key*.
- **Forgetting expiry** — a missing confirmation will keep the order's state alive forever. Real aggregators use a wall-clock timeout (covered briefly).
