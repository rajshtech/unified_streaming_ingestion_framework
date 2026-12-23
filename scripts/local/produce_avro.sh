#!/usr/bin/env bash
# Produces Confluent-framed Avro messages, registering the value schema in Schema Registry
# under the subject "<topic>-value" (TopicNameStrategy). Input lines are Avro-JSON encoded.
# Usage: scripts/local/produce_avro.sh <topic> <schema.avsc> < messages.jsonl
source "$(dirname "$0")/env.sh"
TOPIC="$1"; SCHEMA="$(tr -d '\n\r' < "$2")"
write_client_props schema-registry
docker exec -i schema-registry kafka-avro-console-producer --bootstrap-server kafka:29092 \
  --producer.config /tmp/client.properties --topic "$TOPIC" \
  --property schema.registry.url=http://localhost:8081 \
  --property value.schema="$SCHEMA"
