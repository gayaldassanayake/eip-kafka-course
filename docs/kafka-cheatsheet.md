# Kafka Cheatsheet

A 1-page refresher to keep next to you while working through the course.

## Core Concepts

- **Topic**: a named, append-only, partitioned log.
- **Partition**: ordered sub-log inside a topic. Order is guaranteed *within* a partition, not across.
- **Offset**: position of a message inside a partition. Monotonically increasing.
- **Record**: a message — `{key, value, headers, timestamp}`.
- **Key**: determines partitioning (`hash(key) % numPartitions`). Same key → same partition → preserved order.
- **Broker**: a Kafka server. A cluster has 1+ brokers. We run 1 broker in this course.
- **Producer**: writes records to topics.
- **Consumer**: reads records from topics.
- **Consumer Group**: a set of consumers that share work. Each partition is assigned to *exactly one* consumer in the group. Scaling up to more consumers than partitions leaves some idle.
- **Rebalance**: when a consumer joins/leaves the group, partitions are reassigned.
- **Offset commit**: a consumer tells the broker "I've processed up to here." On restart it resumes from the last committed offset.

## Delivery Semantics

| You want... | You configure... |
|---|---|
| At-most-once | Commit offsets *before* processing. Crash → message lost. |
| At-least-once (default) | Commit *after* processing. Crash → message reprocessed. **Plan for duplicates.** |
| Exactly-once | Idempotent producer + transactions + `isolation.level=read_committed` on consumers. Covered in section 15. |

> "Exactly-once delivery" doesn't exist. What Kafka gives you is "exactly-once *processing*" within the Kafka boundary, plus tools (idempotency keys, transactional outbox) for the edges.

## Quick Commands (inside the `eip-kafka` container)

```bash
# List topics
docker exec eip-kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# Create a topic with N partitions
docker exec eip-kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic order-placed --partitions 3

# Describe a topic
docker exec eip-kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic order-placed

# Consume from the beginning
docker exec eip-kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic order-placed --from-beginning --property print.key=true --property key.separator=" | "

# Produce one message
docker exec -i eip-kafka kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic order-placed --property "parse.key=true" --property "key.separator=:" <<< 'k1:{"foo":"bar"}'

# See consumer group lag
docker exec eip-kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group warehouse
```

Or just use the Redpanda Console at http://localhost:8080.

## Common Pitfalls

1. **Forgetting to set a key when order matters.** No key → round-robin → order lost across partitions.
2. **Too few partitions.** You can scale consumers only up to `numPartitions`. Pick generously (e.g. 6–12) for topics you expect to scale.
3. **Confusing consumer group with consumer.** Same group = work split. Different groups = full fan-out (Pub-Sub).
4. **Auto-commit pitfalls.** Default behavior commits periodically — your processing may complete *after* the commit, or the commit may happen while a batch is mid-process. Disable auto-commit when you need control.
5. **Treating Kafka like a queue with TTL.** Retention is by *time* or *size*, not consumption. Messages stay until retention; multiple groups can replay independently.
6. **Putting big payloads in Kafka.** Default max message size is 1 MB. Use the Claim Check pattern (section 09).
