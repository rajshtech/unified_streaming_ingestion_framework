#!/usr/bin/env bash
# Produces one JSON message per input line.
# Usage: scripts/local/produce_json.sh <topic> < messages.jsonl
source "$(dirname "$0")/env.sh"
TOPIC="$1"
write_client_props kafka
docker exec -i kafka kafka-console-producer --bootstrap-server localhost:9092 \
  --producer.config /tmp/client.properties --topic "$TOPIC"
