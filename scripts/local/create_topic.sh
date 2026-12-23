#!/usr/bin/env bash
# Usage: scripts/local/create_topic.sh <topic> [partitions]
source "$(dirname "$0")/env.sh"
TOPIC="$1"; PARTITIONS="${2:-3}"
write_client_props kafka
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --command-config /tmp/client.properties \
  --create --if-not-exists --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor 1
