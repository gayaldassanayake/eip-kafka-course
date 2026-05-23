# Section 03 — Competing Consumers

> EIP: **Competing Consumers**

## Scenario

It's Black Friday. The warehouse-pick service from section 02 is way behind — one worker can process 10 orders/second, you're getting 200 orders/second. You need to scale horizontally: spin up more worker instances and let Kafka divide the work.

You'll also see what happens when:

- workers > partitions (some workers stay idle)
- a worker dies (rebalance redistributes its partitions)

## What you'll learn

- Partition count is the upper bound on consumer parallelism
- Rebalance protocol — what happens when consumers join/leave
- Why per-message processing time matters more than throughput in Kafka

## Acceptance criteria

The test:

1. Creates a topic with **6 partitions**.
2. Publishes 600 "pick tasks" (~100 per partition).
3. Starts **4 worker instances** in the same consumer group.
4. Each task simulates 20 ms of work.
5. Asserts:
   - all 600 tasks are processed exactly once across the 4 workers
   - work is distributed across the 4 workers (no single worker did >60% of the work)
   - total wall-clock time is significantly less than running sequentially (4× speedup target, tolerant lower bound)

## Topics

```
pick-tasks  (6 partitions)
```

## Your task

Fill in:

- `internal/work/work.go` — task struct + handler
- `cmd/worker/main.go` — a worker that processes tasks
- `cmd/producer/main.go` — bulk publish helper

The single worker binary can be launched multiple times (each gets a different process, all share the group).

## Common pitfalls

- **Not enough partitions** — if you have 2 partitions and start 4 workers, two of them sit idle forever.
- **Slow handlers** — Kafka calls your handler synchronously per partition. If your handler is slow, the *only* way to scale within one process is to fan out to goroutines yourself (covered briefly below).
- **Long-running rebalance** — `session.timeout.ms` controls how long Kafka waits before kicking an unresponsive consumer. kafka-go's defaults are sensible; don't lower them.

### Quick note on intra-process parallelism

A consumer instance reads from each assigned partition serially. If you want more than `numPartitions` worth of parallelism, you fan out *inside* your worker — read from Kafka, push to a worker pool, manage offset commits carefully (don't commit before processing finishes). This is out of scope here; the standard scaling lever is more *instances*.
