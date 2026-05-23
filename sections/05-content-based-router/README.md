# Section 05 — Content-Based Router

> EIP: **Content-Based Router**

## Scenario

Orders are flowing into `orders-canonical`. You have three regional fulfillment systems:

- US warehouse — only wants `orders-us`
- EU warehouse — only wants `orders-eu`
- APAC warehouse — only wants `orders-apac`

A **Content-Based Router** reads the canonical stream, looks at each order's `region`, and re-publishes to one of three destination topics.

> "But couldn't each warehouse just consume the canonical topic and filter?" Yes — and that's a valid pattern (Message Filter, section 06). The router is preferred when:
> - You don't trust downstreams to filter correctly (compliance, data minimization)
> - You want partition/throughput isolation per region
> - You want to add/remove regions without redeploying every downstream

## What you'll learn

- Single-in / multi-out routing
- Why you prefer routers over downstream filtering in some scenarios
- Trade-offs (more topics, an extra hop) vs. centralized control

## Acceptance criteria

- Publish 30 orders distributed across 3 regions.
- Router emits exactly 10 messages on each regional topic.
- No order shows up on the wrong regional topic.

## Topics

```
orders-canonical  (3 partitions)
orders-us         (3 partitions)
orders-eu         (3 partitions)
orders-apac       (3 partitions)
```

## Your task

- `internal/routing/routing.go` — `Route(order) destinationTopic`
- `cmd/router/main.go` — read canonical, route, publish
