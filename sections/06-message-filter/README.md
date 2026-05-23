# Section 06 — Message Filter

> EIP: **Message Filter**

## Scenario

The analytics pipeline keeps choking on noise:

- internal QA accounts with email ending in `@test.example`
- sub-$1 promotional/throwaway orders

You don't want to teach every analytics job to skip these. Drop them once, at the edge, with a **Message Filter**.

```
orders-all  →  [filter]  →  orders-clean
```

## What you'll learn

- The difference between *routing* (which channel?) and *filtering* (drop entirely)
- Where Filter belongs vs. Content-Based Router: Filter has one output channel, Router has many
- A common alternative: filter inside the consumer (cheaper but couples logic to every consumer)

## Acceptance criteria

- Publish 20 orders: 12 legit, 5 test emails, 3 sub-$1.
- Filter must publish exactly **12** orders on `orders-clean`.
- None of the survivors are test emails or sub-$1.

## Topics

```
orders-all    (3 partitions)
orders-clean  (3 partitions)
```

## Your task

- `internal/filter/filter.go` — `KeepOrder(o) bool`
- `cmd/filter/main.go` — consume, filter, publish
