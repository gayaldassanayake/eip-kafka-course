# Section 12 — Process Manager / Saga

> EIP (modern essential): **Saga**

## Scenario

A trip booking consists of three reservations made against three independent services:

1. **Flight**
2. **Hotel**
3. **Car**

A distributed transaction is not an option — each service owns its own state. Instead, you write a **saga**: a sequence of local transactions, each with a **compensating action** that undoes its effect.

This section implements the *orchestration* variant — a single orchestrator that drives the saga. The other variant, *choreography* (services react to each other's events without a central brain), is discussed at the bottom.

### Happy path

```
orchestrator -> reserve-flight -> flight-reserved
            -> reserve-hotel  -> hotel-reserved
            -> reserve-car    -> car-reserved
            -> emit trip-confirmed
```

### Failure path (car unavailable)

```
orchestrator -> reserve-flight -> flight-reserved
            -> reserve-hotel  -> hotel-reserved
            -> reserve-car    -> car-failed
            -> compensate: cancel-hotel, cancel-flight
            -> emit trip-aborted
```

## What you'll learn

- The saga pattern and where it sits between "best effort" and "ACID-across-services"
- Why you write a compensation for every action that has external side-effects
- How an orchestrator-saga is just a state machine over Kafka topics
- Orchestration vs. choreography (and when each is better)

## Acceptance criteria

The test drives 2 trips:

- **Trip A** — all three reservations succeed → `trip-confirmed`
- **Trip B** — car booking is forced to fail → `trip-aborted`, with cancellations emitted to `hotel-cancelled` and `flight-cancelled`

## Topics

```
trip-requested        (1 partition — single orchestrator anyway)
reserve-flight        (1)
flight-reserved       (1)
flight-cancelled      (1)
reserve-hotel         (1)
hotel-reserved        (1)
hotel-cancelled       (1)
reserve-car           (1)
car-reserved          (1)
car-failed            (1)
trip-confirmed        (1)
trip-aborted          (1)
```

## Your task

- `internal/saga/saga.go` — message types, saga state
- `cmd/services/main.go` — three mock services in one binary (flag-selectable)
- `cmd/orchestrator/main.go` — the state machine

## Orchestration vs Choreography

Orchestration (this section): one process holds the saga state. Easier to reason about, easier to evolve. Single point of failure (mitigated by Kafka durability of state events).

Choreography: each service reacts directly to events (e.g., flight-service consumes `hotel-reserved` and reserves the flight). No central brain, but the *flow* lives in nobody's head — emergent behavior across services. Better at very large scale; worse at debugging.
