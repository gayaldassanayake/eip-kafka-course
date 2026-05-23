#!/usr/bin/env bash
# Create the topics this section needs. Idempotent.
set -euo pipefail

KAFKA_CONTAINER="${KAFKA_CONTAINER:-eip-kafka}"
BROKER="${BROKER:-localhost:9092}"

create() {
  local topic="$1" partitions="$2"
  docker exec "$KAFKA_CONTAINER" kafka-topics.sh \
    --bootstrap-server "$BROKER" \
    --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 1
}

create order-placed 3

echo "Section 01 topics ready."
