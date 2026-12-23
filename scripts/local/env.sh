#!/usr/bin/env bash
# Shared settings for the local helper scripts. Source it; don't run it.
# Run all scripts from the repository root.

set -euo pipefail
export MSYS_NO_PATHCONV=1   # stop Git Bash on Windows rewriting /tmp/... paths passed to docker

SECRETS_FILE="${SECRETS_FILE:-src/main/resources/config_secrets}"
[ -f "$SECRETS_FILE" ] || { echo "Missing $SECRETS_FILE - copy it from config_secrets.example" >&2; exit 1; }

secret() { grep -E "^$1:" "$SECRETS_FILE" | head -1 | sed -E 's/^[^:]+:[[:space:]]*"?([^"]*)"?[[:space:]]*$/\1/'; }

KAFKA_USER="$(secret kafka_user)"
KAFKA_PWD="$(secret kafka_pwd)"
JAAS="org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$KAFKA_USER\" password=\"$KAFKA_PWD\";"

# Writes a SASL client config inside a container so CLI tools can authenticate.
write_client_props() {
  docker exec -i "$1" bash -c "cat > /tmp/client.properties" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=$JAAS
EOF
}

SPARK_HOME="${SPARK_HOME:-$HOME/spark-3.5.2-bin-hadoop3}"
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXT=".cmd" ;; *) EXT="" ;; esac
SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit$EXT"
SPARK_SQL="$SPARK_HOME/bin/spark-sql$EXT"

M2="${M2_REPO:-$HOME/.m2/repository}"
command -v cygpath >/dev/null && M2="file:///$(cygpath -m "$M2")"   # Windows: file:///C:/... URIs for Spark
APP_JAR="target/unified_streaming_ingestion_framework-1.0.0-SNAPSHOT-uber.jar"
# The uber jar excludes io/delta/** and org/apache/hadoop/**, so supply Delta and hadoop-aws here.
SPARK_PACKAGES="io.delta:delta-spark_2.12:3.2.0"
SPARK_JARS="$M2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
# Optional connectors: WITH_AZURE=1 for abfss:// paths, WITH_GCS=1 for gs:// paths.
if [ -n "${WITH_AZURE:-}" ]; then SPARK_PACKAGES="$SPARK_PACKAGES,org.apache.hadoop:hadoop-azure:3.3.4"; fi
if [ -n "${WITH_GCS:-}" ]; then
  SPARK_JARS="$SPARK_JARS,$M2/com/google/cloud/bigdataoss/gcs-connector/hadoop3-2.2.36/gcs-connector-hadoop3-2.2.36-shaded.jar"
fi
