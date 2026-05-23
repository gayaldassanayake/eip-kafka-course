# Section 02 — Point-to-Point vs Publish-Subscribe Channel

> EIPs covered: **Point-to-Point Channel**, **Publish-Subscribe Channel**

## Scenario

The order event from section 01 needs to trigger three downstream things:

1. **Warehouse** — pick the order. **Exactly one** warehouse worker should pick each order. If you have 4 warehouse workers, each order goes to one of them, not all four. This is **Point-to-Point**.
2. **Analytics** — log every order in the warehouse. **Every** order. This is **Publish-Subscribe**.
3. **Email** — send the customer a confirmation. Independent of warehouse and analytics.

In Hohpe & Woolf, these are two distinct channel types. In Kafka, both fall out of one mechanic: **consumer groups**.

- Multiple consumers in the **same** group → P2P (each partition assigned to one consumer in the group)
- Consumers in **different** groups → Pub-Sub (each group sees every message independently)

This is one of Kafka's deepest design choices. Once you see it, a lot of other things click.

## What you'll learn

- Consumer groups
- Why two groups receive the *same* events but two consumers in one group don't
- That topics in Kafka are *log streams*, not queues — multiple groups can replay independently

## Acceptance criteria

The test publishes N orders and asserts:

1. Across all warehouse workers (group `warehouse`, multiple instances), **each order appears exactly once**.
2. The analytics consumer (group `analytics`, one instance) sees **all N orders**.
3. The email consumer (group `email`, one instance) **also sees all N orders**, independently of analytics.

## Topics

```
order-placed   (3 partitions)
```

(Same topic as section 01 — Kafka topics are reused across consumers.)

## Your task

Fill in:

- `internal/orders/orders.go` — domain type (largely the same as section 01)
- `cmd/warehouse/main.go` — consumer in group `warehouse`
- `cmd/analytics/main.go` — consumer in group `analytics`
- `cmd/email/main.go` — consumer in group `email`

The producer is already provided in `cmd/producer/main.go`.

## Common pitfalls

- **Setting the same `GroupID` accidentally** on two consumers you wanted to be independent → they'll split partitions and you'll lose the fan-out.
- **Forgetting `StartOffset: kafka.FirstOffset` on a freshly-created group** → consumer "sees nothing" because by default new groups start at the latest offset.
