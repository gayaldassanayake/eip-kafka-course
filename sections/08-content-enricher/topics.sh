#!/usr/bin/env bash
set -euo pipefail
KAFKA_CONTAINER="${KAFKA_CONTAINER:-eip-kafka}"
BROKER="${BROKER:-localhost:9092}"

docker exec "$KAFKA_CONTAINER" kafka-topics.sh --bootstrap-server "$BROKER" \
  --create --if-not-exists --topic users --partitions 3 --replication-factor 1 \
  --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.01 --config segment.ms=100

for t in orders-thin orders-enriched; do
  docker exec "$KAFKA_CONTAINER" kafka-topics.sh \
    --bootstrap-server "$BROKER" \
    --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1
done
echo "Section 08 topics ready."
