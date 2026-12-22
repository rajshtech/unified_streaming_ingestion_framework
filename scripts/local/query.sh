#!/usr/bin/env bash
# Runs Spark SQL against the local S3 (SeaweedFS) store, e.g.
#   scripts/local/query.sh 'SELECT count(*) FROM delta.`s3a://lake/orders_json/data`'
#   scripts/local/query.sh 'SELECT * FROM parquet.`s3a://lake/orders_parquet/data`'
source "$(dirname "$0")/env.sh"
"$SPARK_SQL" --master "local[2]" \
  --packages "$SPARK_PACKAGES" --jars "$SPARK_JARS,$M2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar" \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.hadoop.fs.s3a.endpoint="$(secret s3_endpoint)" \
  --conf spark.hadoop.fs.s3a.access.key="$(secret s3_access_key)" \
  --conf spark.hadoop.fs.s3a.secret.key="$(secret s3_secret_key)" \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.ui.enabled=false \
  -S -e "$1" 2>/dev/null
