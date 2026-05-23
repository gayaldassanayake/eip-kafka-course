# Glossary

Short definitions for terms you'll see in the course and in EIP / Kafka literature.

## EIP Terms

- **Channel** — a logical conduit between producer and consumer. In Kafka, a topic.
- **Endpoint** — code that connects an application to a channel. Producer or consumer.
- **Message** — `{header(s), body}`. In Kafka, a record.
- **Pipe and Filter** — composing processing as a chain of independent steps, each reading from one channel and writing to the next. Most of this course is this style.
- **Router** — directs a message to one of several channels based on its content.
- **Translator** — converts between message formats.
- **Aggregator** — collects related messages and emits a combined result when a completion condition is met.
- **Saga** — a multi-step business transaction split into local transactions, with compensating actions on failure.
- **CDC (Change Data Capture)** — emitting database changes as events. Debezium is the canonical implementation.

## Kafka Ecosystem (Not Covered)

- **Kafka Streams** — Java DSL for stateful stream processing on top of Kafka. Not available in Go.
- **ksqlDB** — SQL-on-Kafka, builds on Kafka Streams. Out of scope.
- **Kafka Connect** — pre-built source/sink connectors (e.g., Postgres ↔ Kafka). Out of scope; Debezium runs on it.
- **Schema Registry** — central, versioned store for Avro/Protobuf/JSON Schemas with compatibility enforcement. We teach evolution mechanics with file-based schemas in section 15.
- **MirrorMaker** — Kafka-to-Kafka replication across clusters/regions. Out of scope.

## Serialization Formats

- **JSON** — what we use. Human readable, no codegen, mediocre size/perf.
- **Avro** — compact binary, schema-required, strong evolution rules. Industry default in Confluent stacks.
- **Protobuf** — Google's schema-first binary format. Strong in gRPC ecosystems.

## Other Terms

- **At-least-once / Exactly-once / At-most-once** — see `kafka-cheatsheet.md`.
- **Outbox Pattern** — see section 13.
- **Idempotency Key** — a stable identifier that lets a consumer detect "I've already processed this." See section 10.
- **Correlation ID** — a stable identifier that ties a request to its response across async hops. See section 11.
