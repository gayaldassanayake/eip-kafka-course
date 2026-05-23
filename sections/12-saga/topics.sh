#!/usr/bin/env bash
set -euo pipefail
KAFKA_CONTAINER="${KAFKA_CONTAINER:-eip-kafka}"
BROKER="${BROKER:-localhost:9092}"
for t in trip-requested reserve-flight flight-reserved flight-cancelled \
         reserve-hotel hotel-reserved hotel-cancelled \
         reserve-car car-reserved car-failed \
         trip-confirmed trip-aborted; do
  docker exec "$KAFKA_CONTAINER" kafka-topics.sh \
    --bootstrap-server "$BROKER" \
    --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
done
echo "Section 12 topics ready."
