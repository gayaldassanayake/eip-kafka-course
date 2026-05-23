# Enterprise Integration Patterns with Kafka — A Hands-On Go Course

A self-paced course that teaches the most important Enterprise Integration Patterns (EIPs) — both the classics from Hohpe & Woolf and the modern essentials — by having you build each one against a real Kafka cluster in Go.

Each section is a self-contained scenario. You read the brief, scaffold code is provided with `TODO:` markers, and an integration test tells you when you've got it right.

## Prerequisites

- **Go 1.22+** (`go version`)
- **Docker Desktop** (or Docker Engine + Compose plugin)
- ~4 GB free RAM for Kafka + supporting services
- Basic Go familiarity. No prior Kafka knowledge required.

## Quick Start

```bash
# 1. Bring up Kafka + UI
make up

# 2. Open Redpanda Console (Kafka UI) at http://localhost:8080
make ui

# 3. Start with section 01
cd sections/01-kafka-foundations
cat README.md
./topics.sh
make test SECTION=01     # see the test fail — that's the goal
# ...edit code, implement the TODOs...
make test SECTION=01     # passes
git add . && git commit -m "section 01: kafka foundations"
```

Then move on to section 02, 03, ... 15.

## Course Map

| # | Pattern | What you'll learn |
|---|---|---|
| 01 | Kafka Foundations | Topics, partitions, offsets, consumer groups |
| 02 | Point-to-Point vs Pub-Sub Channel | How consumer groups unify two EIPs |
| 03 | Competing Consumers | Horizontal scaling, rebalance |
| 04 | Message Translator | Bridging incompatible formats (XML → JSON) |
| 05 | Content-Based Router | Topic-as-router |
| 06 | Message Filter | Dropping unwanted messages |
| 07 | Splitter + Aggregator | Fan-out work + collect results |
| 08 | Content Enricher | Joining a stream against a reference table |
| 09 | Claim Check | Keeping Kafka payloads small |
| 10 | DLQ + Idempotent Receiver | Reliability & exactly-once **delivery** illusions |
| 11 | Correlation ID + Scatter-Gather | Request/reply over an async transport |
| 12 | Process Manager / Saga | Multi-step workflows with compensation |
| 13 | Transactional Outbox | Atomic DB + Kafka writes |
| 14 | Event Sourcing + CQRS | State derived from event log |
| 15 | Schema Evolution + Exactly-Once | Capstone: hardening the pipeline |

## How Solutions Work

Each section has a reference implementation on the `solutions` branch.

- Work on `main` — commit your own solution per section.
- If you're stuck, peek: `git diff solutions -- sections/05-content-based-router`
- Or check out the reference for that section only:
  `git checkout solutions -- sections/05-content-based-router/internal`

The `main` branch is yours to make as messy as you like — this repo is the artifact of your learning.

## Repository Layout

```
.
├── docker-compose.yml      # Kafka (KRaft), Redpanda Console, optional MinIO/Postgres
├── Makefile                # up / down / topics / test / ui
├── go.work                 # ties section modules + shared helpers together
├── sections/
│   ├── 01-kafka-foundations/
│   ├── 02-channels/
│   ├── ...
│   └── 15-schema-evolution-and-eos/
├── shared/                 # tiny helper module used by all sections
└── docs/
    ├── kafka-cheatsheet.md
    └── glossary.md
```

## Library Choices

- Kafka client: [`segmentio/kafka-go`](https://github.com/segmentio/kafka-go) — pure-Go, no CGo, clean idiomatic API
- Postgres (sections 10, 13, 14): [`jackc/pgx/v5`](https://github.com/jackc/pgx)
- MinIO (section 09): [`minio-go/v7`](https://github.com/minio/minio-go)
- JSON Schema (section 15): [`santhosh-tekuri/jsonschema`](https://github.com/santhosh-tekuri/jsonschema)
- Tests: standard `testing` + `testify/require`

## Out of Scope (Deliberately)

- Kafka Streams DSL (not available in Go)
- Confluent Schema Registry (section 15 teaches evolution mechanics with file-based JSON Schemas)
- Avro / Protobuf (JSON keeps the focus on patterns)
- ksqlDB, Kafka Connect, MirrorMaker (mentioned in `docs/glossary.md` for orientation)

See `docs/glossary.md` for short explanations of each.
