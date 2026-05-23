#!/usr/bin/env bash
set -euo pipefail
KAFKA_CONTAINER="${KAFKA_CONTAINER:-eip-kafka}"
BROKER="${BROKER:-localhost:9092}"
docker exec "$KAFKA_CONTAINER" kafka-topics.sh \
  --bootstrap-server "$BROKER" \
  --create --if-not-exists --topic pick-tasks --partitions 6 --replication-factor 1
echo "Section 03 topics ready."
