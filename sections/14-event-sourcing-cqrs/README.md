# Section 14 — Event Sourcing + CQRS

> Patterns (modern essentials): **Event Sourcing**, **Command Query Responsibility Segregation (CQRS)**

## Scenario

You're modeling a bank-account ledger.

- The **write side** accepts `Deposit` and `Withdraw` commands. It doesn't store the balance — it appends `MoneyDeposited` or `MoneyWithdrawn` events to the Kafka topic `ledger`.
- The **read side** is a separate process (the **projector**) that consumes `ledger` and maintains a `balances` table in Postgres for fast `GET /accounts/:id/balance`.

Event Sourcing: state = fold(events).
CQRS: writes go to one model, reads go to another. They evolve independently.

## What you'll learn

- Treating the event log as the source of truth, not the table
- Per-aggregate ordering and why partitioning by `accountId` matters
- Rebuilding state by replaying — what you get for free
- Read-after-write consistency caveats with CQRS

## Acceptance criteria

The test:

1. Deposits +$100, +$50 to account A; withdraws $30.
2. Deposits +$200 to account B.
3. Waits for the projector to catch up.
4. Asserts `balance(A) == 120` and `balance(B) == 200`.
5. Truncates the read model and re-runs the projector against the *same* event log — final balances are identical (idempotent replay).

## Topics

```
ledger  (3 partitions)
```

`ledger` is keyed by `accountId` so all events for one account end up in the same partition (per-aggregate ordering).

## Your task

- `internal/ledger/ledger.go` — event types, schema, projector logic
- `cmd/api/main.go` — accepts commands, appends events
- `cmd/projector/main.go` — consumes events, updates `balances`
