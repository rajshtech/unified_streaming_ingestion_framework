#!/usr/bin/env bash
# Reconciles a Delta table written by a JSON pipeline against its Kafka topic, row by row.
# Reads the topic directly (batch, earliest -> latest), parses it with the same schema, and compares
# on (topic, partition, offset) + payload columns. Requires the table to keep topic/partition/offset.
#
# Usage: scripts/local/reconcile.sh <topic> <delta_path> '<payload schema DDL>'
#   scripts/local/reconcile.sh orders_json s3a://lake/orders_json/data \
#     'order_id string, customer_id string, amount double, status string, event_ts bigint'
source "$(dirname "$0")/env.sh"
TOPIC="$1"; TABLE="$2"; SCHEMA="$3"
COLS="$(echo "$SCHEMA" | sed -E 's/[[:space:]]+[a-zA-Z0-9(),]+[[:space:]]*(,|$)/\1/g')"   # column names only

SQL="
CREATE TEMPORARY VIEW src USING kafka OPTIONS (
  kafka.bootstrap.servers '$(secret kafka_sasl_bootstrap_servers)', subscribe '$TOPIC',
  startingOffsets 'earliest', endingOffsets 'latest',
  kafka.security.protocol 'SASL_PLAINTEXT', kafka.sasl.mechanism 'PLAIN',
  kafka.sasl.jaas.config '$JAAS');
CREATE TEMPORARY VIEW expected AS
  SELECT topic, partition, offset, r.* FROM (
    SELECT topic, partition, offset, from_json(CAST(value AS STRING), '$SCHEMA') AS r FROM src);
CREATE TEMPORARY VIEW actual AS
  SELECT topic, partition, offset, $COLS FROM delta.\`$TABLE\` WHERE topic = '$TOPIC';

SELECT '1. per-partition coverage (kafka vs table)' AS check, '' AS detail;
SELECT e.partition, e.kafka_msgs, e.kafka_min, e.kafka_max,
       coalesce(a.table_rows, 0) AS table_rows, a.table_min, a.table_max
FROM (SELECT partition, count(*) kafka_msgs, min(offset) kafka_min, max(offset) kafka_max FROM expected GROUP BY partition) e
LEFT JOIN (SELECT partition, count(*) table_rows, min(offset) table_min, max(offset) table_max FROM actual GROUP BY partition) a
  ON e.partition = a.partition ORDER BY e.partition;

SELECT '2. duplicates in table (same topic/partition/offset)' AS check, count(*) - count(DISTINCT partition, offset) AS detail FROM actual;
SELECT '3. in kafka, missing from table' AS check, count(*) AS detail FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual);
SELECT '4. in table, not in kafka or values differ' AS check, count(*) AS detail FROM (SELECT * FROM actual EXCEPT SELECT * FROM expected);
SELECT '5. messages that failed to parse (all payload fields null)' AS check, count(*) AS detail FROM actual WHERE coalesce($COLS) IS NULL;
SELECT '-- missing rows (first 20) --' AS check, '' AS detail;
SELECT * FROM (SELECT * FROM expected EXCEPT SELECT * FROM actual) ORDER BY partition, offset LIMIT 20;
"

# Pass the SQL as a file: multi-line -e arguments break spark-sql.cmd on Windows.
SQL_FILE="$(mktemp "${TMPDIR:-/tmp}/reconcile_XXXX.sql")"; trap 'rm -f "$SQL_FILE"' EXIT
printf '%s\n' "$SQL" > "$SQL_FILE"
SQL_FILE_ARG="$SQL_FILE"; command -v cygpath >/dev/null && SQL_FILE_ARG="$(cygpath -m "$SQL_FILE")"

"$SPARK_SQL" --master "local[2]" \
  --packages "$SPARK_PACKAGES,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.2" \
  --jars "$SPARK_JARS,$M2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.hadoop.fs.s3a.endpoint="$(secret s3_endpoint)" \
  --conf spark.hadoop.fs.s3a.access.key="$(secret s3_access_key)" \
  --conf spark.hadoop.fs.s3a.secret.key="$(secret s3_secret_key)" \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.ui.enabled=false \
  -S -f "$SQL_FILE_ARG" 2>/dev/null
