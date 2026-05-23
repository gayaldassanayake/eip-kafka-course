# Section 11 — Correlation Identifier + Scatter-Gather

> EIPs: **Correlation Identifier**, **Scatter-Gather**

## Scenario

When a customer is checking out, you need a shipping quote. You have 3 carriers (FedEx, UPS, DHL). Querying them one after another would take too long. You want to:

1. **Scatter** — fire a quote request to all three at once
2. **Gather** — collect responses (each tagged with a `correlationId` matching the request) for up to 2 seconds
3. Pick the cheapest reply and return it
4. Don't block forever on a slow carrier

Kafka does not have native request/reply. You build it from two topics and a correlation id.

```
                ┌──> [fedex-carrier]  ──┐
quote-requests ─┼──> [ups-carrier]    ──┼──> quote-responses
                └──> [dhl-carrier]    ──┘
```

## What you'll learn

- Async request/reply over Kafka
- Why correlation IDs (not Kafka keys) tie requests to responses
- Deadline-bounded aggregation — handling partial results
- The trade-off vs. synchronous HTTP

## Acceptance criteria

- Send 5 quote requests.
- Each request is fanned out to all 3 carriers (simulated, one of which is slow).
- Within a 2-second deadline per request, the gatherer returns the cheapest available quote, even if only 2 of 3 carriers responded.

## Topics

```
quote-requests   (3 partitions)
quote-responses  (3 partitions)
```

## Your task

- `internal/quote/quote.go` — request, response types
- `cmd/carrier/main.go` — a generic carrier simulator (run 3 with different `--name`)
- `cmd/requester/main.go` — fire request, wait on `quote-responses` for matching `correlationId`s up to a deadline, pick min
