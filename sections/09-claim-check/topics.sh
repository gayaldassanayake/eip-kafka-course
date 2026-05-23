#!/usr/bin/env bash
set -euo pipefail
KAFKA_CONTAINER="${KAFKA_CONTAINER:-eip-kafka}"
BROKER="${BROKER:-localhost:9092}"
docker exec "$KAFKA_CONTAINER" kafka-topics.sh \
  --bootstrap-server "$BROKER" \
  --create --if-not-exists --topic return-requests --partitions 3 --replication-factor 1
echo "Section 09 topics ready."
