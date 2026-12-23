#!/usr/bin/env bash
# Runs one pipeline locally against the docker-compose stack.
# Usage: scripts/local/run_pipeline.sh <config_path> <pipeline_name> [extra key=value args]
source "$(dirname "$0")/env.sh"
CONFIG="$1"; NAME="$2"; shift 2
[ -f "$APP_JAR" ] || { echo "Build first: mvn clean package -DskipTests" >&2; exit 1; }
"$SPARK_SUBMIT" \
  --class com.unified_streaming_ingestion_framework.spark.pipelines.StreamingPipelineController \
  --master "local[*]" \
  --packages "$SPARK_PACKAGES" \
  --jars "$SPARK_JARS" \
  --conf spark.sql.shuffle.partitions="${SHUFFLE_PARTITIONS:-4}" \
  "$APP_JAR" \
  config_path="$CONFIG" pipeline_name="$NAME" app_name=local spark_master="local[*]" "$@"
