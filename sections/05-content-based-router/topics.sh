#!/usr/bin/env bash
set -euo pipefail
KAFKA_CONTAINER="${KAFKA_CONTAINER:-eip-kafka}"
BROKER="${BROKER:-localhost:9092}"
for t in orders-canonical orders-us orders-eu orders-apac; do
  docker exec "$KAFKA_CONTAINER" kafka-topics.sh \
    --bootstrap-server "$BROKER" \
    --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1
done
echo "Section 05 topics ready."
