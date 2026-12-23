# Onboard a pipeline

A new pipeline is one config file, its secrets and a schedule; no Scala code is needed. For how the framework works, see [Design and architecture](architecture.md).

## Before you start

Have these ready; most delays come from missing access, not from the config.

| You need | Example |
| --- | --- |
| Source topic or path, and read access | `orders_json`; a Kafka user allowed to read it and to use the consumer group |
| Payload format and schema | JSON with field names and types, or the Avro subject in Schema Registry |
| Target path and write access | `s3a://lake/orders/data` |
| A separate checkpoint path | `s3a://lake/orders/_checkpoint` |
| Append or upsert, and the key columns for upsert | Append |
| How fresh the data must be | Every 60 seconds, or once an hour |
| An owner and an address for failure emails | Your team’s mailbox |

## Step 1: Pick a template

Copy the closest config from `src/main/resources/pipelines/` and rename it after your pipeline.

| Flow | Template |
| --- | --- |
| Kafka JSON → Delta, append | `local/kafka_json_to_delta_s3.conf` |
| Kafka JSON → Delta, upsert | `local/kafka_json_upsert_delta_s3.conf` |
| Kafka Avro → Delta | `local/kafka_avro_to_delta_s3.conf` |
| Kafka JSON → Parquet | `local/kafka_json_to_parquet_s3.conf` |
| Kafka JSON → Delta on ADLS | `cloud/kafka_json_to_delta_adls.conf` |
| Kafka JSON → Parquet on GCS | `cloud/kafka_json_to_parquet_gcs.conf` |
| Kafka → Kafka, filtered or converted | `local/kafka_json_to_kafka.conf` |
| Kafka → Kafka, exact copy | `local/kafka_to_kafka_mirror.conf` |
| Files → Kafka | `local/s3_json_to_kafka.conf` |
| Delta → Kafka | `local/delta_to_kafka.conf` |
| Kafka JSON → tumbling windows → Delta | `local/kafka_json_tumbling_window_to_delta_s3.conf` |
| Kafka JSON → sliding windows → Delta, upsert | `local/kafka_json_sliding_window_upsert_delta_s3.conf` |
| Kafka JSON → session windows → Kafka | `local/kafka_json_session_window_to_kafka.conf` |
| Files → tumbling windows → Parquet | `local/s3_json_tumbling_window_to_parquet_s3.conf` |
| API → Kafka | `local/api_wikipedia_to_kafka.conf`; only changes: `local/api_github_issues_to_kafka.conf` |
| API → Delta, upsert | `local/api_characters_to_delta_s3.conf`; with an API key: `local/api_asteroids_to_delta_s3.conf` |
| API → Parquet | `local/api_breweries_to_parquet_s3.conf` |
| API → Delta on ADLS | `cloud/api_earthquakes_to_delta_adls.conf` |
| API → Parquet on GCS | `cloud/api_breweries_to_parquet_gcs.conf` |

For a new API, find these in its documentation first: how to log in, how paging works, where the records are in the response, the request limit, and whether it can return only what changed. Each one is a setting in the [README](../README.md#setting-up-an-api-source).

## Step 2: Write the config

This complete example appends JSON orders from Kafka to a Delta table. It was run on 2026-12-22 against the local stack, writing to a local folder: 13 messages in, 12 rows out, and the one malformed message filtered.

```hocon
{
  "appControlConfig": {
    "stop_flagPath": "target_lo/stop_flags",
    "stop_jobType": "streamingJob",
    "stop_applicationName": "orders_delta"
  },
  "email": { "email_to_address": "", "email_from_address": "", "email_hostname": "", "environment": "LOCAL" },
  "envConfig": {
    "file": { "fetch_creds": [
      { "type": "kafka", "path": "src/main/resources/config_secrets", "keys": ["username:kafka_user", "password:kafka_pwd"] },
      { "type": "kafka_configs", "path": "src/main/resources/config_secrets", "keys": ["kafka_sasl_bootstrap_servers"] },
      { "type": "s3", "path": "src/main/resources/config_secrets", "keys": ["access_key:s3_access_key", "secret_key:s3_secret_key", "endpoint:s3_endpoint"] }
    ]},
    "s3_enabled": "true",
    "s3_ssl_enabled": "false"            # local stack only; leave out for real S3
  },
  "source": {
    "source_type": "kafka",
    "topics": ["orders_json"],
    "kafka_ssl_enabled": "true",         # means "use SASL"; must be true
    "kafka_security_protocol": "SASL_PLAINTEXT",   # SASL_SSL outside local
    "sasl_mechanism": "PLAIN",
    "groupId_prefix": "orders",
    "group_id": "orders_delta",
    "starting_offsets": "earliest",      # first run only
    "max_offsets_per_trigger": "100000",
    "kafka_payload_format": "json",
    "json_schema_inference_type": "infer_as_value"
  },
  "transform": { "type": "chain", "chain": [
    { "type": "select", "selectExpr": [
      "from_json(cast(value as string), 'order_id STRING, amount DOUBLE, status STRING') as r",
      "topic", "partition", "offset", "timestamp as kafka_ts" ] },
    { "type": "select", "selectExpr": ["r.*", "topic", "partition", "offset", "kafka_ts", "date_format(kafka_ts, 'yyyyMMdd') as batchid"] },
    { "type": "filter", "filters": ["order_id IS NOT NULL"] }   # drops malformed messages
  ]},
  "target": {
    "sink_type": "delta",
    "write_operation_type": "insert",
    "target_path": "s3a://lake/orders/data",
    "checkpoint_path": "s3a://lake/orders/_checkpoint",
    "partitionBy": "batchid",
    "trigger_once": "true",              # false = keep running
    "trigger_seconds": "60"
  }
}
```

- **Keep `topic`, `partition` and `offset`** in the table. They make every row traceable and let you check for gaps.
- **All `appControlConfig` and `email` keys must be present**, even when blank.
- **Give each pipeline its own** `group_id`, `stop_applicationName`, target and checkpoint.
- **To write files instead:** set `sink_type` to `file` and add `"format": "parquet"`.
- **To upsert:** set `write_operation_type` to `upsert`, add `"mergeMatchFields": ["order_id"]`, and read [Known limitations](architecture.md#known-limitations) first.

## Step 3: Add the secrets

Locally, copy `config_secrets.example` to `config_secrets` and fill it in; git ignores that file. A key written `username:kafka_user` reads `kafka_user` from the store and exposes it as `username`.

| `type` | Keys the framework reads | Needed for |
| --- | --- | --- |
| `kafka` | `username`, `password` | Kafka login |
| `kafka_configs` | `kafka_sasl_bootstrap_servers`; `kafka_schema_registry` for Avro | Broker and registry addresses |
| `s3` | `access_key`, `secret_key`, `endpoint` | S3 paths |
| `adls` | `account_key`, or `tenant_id`, `client_id`, `client_secret` | ADLS paths |
| `gcs` | `keyfile` | GCS paths |
| Your name for the API, not `api` | `api_key`; `username`, `password`; `token`; or `client_id`, `client_secret` | API login; `auth.credentials` refers to this name |

In shared environments, use a `vault` or `env` block in place of `file`. Neither has been tested yet, so try them in a non-production environment first.

## Step 4: Run it locally and check the data

Run from the repository root in Git Bash or any POSIX shell. This needs Docker, JDK 17, Maven and Spark 3.5.2.

```bash
docker compose up -d
mvn clean package -DskipTests
scripts/local/create_topic.sh orders_json
scripts/local/produce_json.sh orders_json < scripts/local/data/orders_batch1.jsonl
scripts/local/run_pipeline.sh path/to/orders_delta.conf orders_delta
scripts/local/query.sh 'SELECT * FROM delta.`s3a://lake/orders/data`'
```

For ADLS or GCS paths, put `WITH_AZURE=1` or `WITH_GCS=1` in front of `run_pipeline.sh`.

The pipeline is ready to deploy when all three checks pass:

1. **Complete:** the row count matches the messages sent, minus those your filter drops.
2. **No duplicates:** run it again without new messages; the count stays the same.
3. **Resumes:** send `orders_batch2.jsonl` and run again; only the new messages are added.

For Delta tables that keep `topic`, `partition` and `offset`, `scripts/local/reconcile.sh` compares the table with the topic row by row.

## Step 5: Deploy and operate

Submit the same jar with your config. Leave out `spark_master` on a cluster, and set the two Delta options yourself.

```bash
spark-submit \
  --class com.unified_streaming_ingestion_framework.spark.pipelines.StreamingPipelineController \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  unified_streaming_ingestion_framework-1.0.0-SNAPSHOT-uber.jar \
  config_path=<path to config> pipeline_name=orders_delta app_name=prod
```

| Task | How |
| --- | --- |
| Run on a schedule | `trigger_once: "true"`, started by your scheduler |
| Run continuously | `trigger_once: "false"`; the platform restarts it on failure |
| Stop cleanly | Create an empty `_STOP_FLAG` file in `<stop_flagPath>/<stop_applicationName>/`; allow about a minute, and delete it before the next start |
| Watch lag | Monitor the consumer group in `group_id`; the first batch of a run is not reported |
| Change a transform | Stop, deploy, restart with the same checkpoint |
| Add a topic (Delta or Kafka target) | Set `auto_offset_toggle: "true"`, add the topic, restart |
| Reload everything | New `target_path` and new `checkpoint_path`, with `starting_offsets: "earliest"` |

## Go-live checklist

- [ ] The three checks in Step 4 pass
- [ ] Target, checkpoint, `group_id` and `stop_applicationName` are not used by another pipeline
- [ ] No secret is written in the config file
- [ ] `kafka_security_protocol` is `SASL_SSL`, and `s3_ssl_enabled` is removed
- [ ] `failOnDataLoss` is `"true"`, or the team accepts silent gaps
- [ ] Malformed messages are filtered, and someone watches how many are dropped
- [ ] `auto_offset_toggle` is off for file targets
- [ ] For an API: `requests_per_second` is within its limit, and someone checks the quarantine folder
- [ ] `trigger_seconds` and `partitionBy` do not create thousands of small files
- [ ] A failure email reaches the owner
- [ ] A stop and restart was tried in the target environment

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| “Missing required argument” | `config_path`, `pipeline_name` or `app_name` not passed | Add it to the arguments |
| “A master URL must be set” | Running outside `spark-submit` | Pass `spark_master=local[*]` |
| Job ends at once with code 0 and writes nothing | The config file could not be read | Check the path and access to it |
| “No configuration setting found for key” | A required key is missing | Compare with the example in Step 2 |
| Restart ignores `starting_offsets` | A checkpoint exists and takes priority | Expected; use a new target and checkpoint to reload |
| Rows are all NULL | JSON does not match the schema | Fix field names and types; add a filter |
| “target_path … already contains batch” | The checkpoint was replaced but the file target was not | Restore the checkpoint, or use a new `target_path` with a new checkpoint |
| “is not on the classpath” for hadoop-azure or gcs-connector | Cloud connector not supplied | Add it with `--packages` or `--jars` |
| `NoClassDefFoundError: Options$OpenFileOptions` on GCS | Connector 3.x on Hadoop 3.3.4 | Use hadoop3-2.2.36 |
| The latest windows are missing | They are still open; newer data has not moved the watermark past them | Expected; send newer data or shorten `watermark_delay` |
| “record_path … is not in the response” | Wrong path, or the API sent an error with status 200 | Compare with the top-level fields listed in the message |
| “format may have changed” | More than `max_percent` of the records failed the checks | Read the quarantine files, fix `schema`, restart |
| “The API points to …, but base_url is …” | Its next-page links use another host or `http` | Use that address as `base_url`, or `page` or `cursor` paging |
| “Staged API data … is missing” | Files under the checkpoint were deleted | Use a new checkpoint, and a new target for files |
| Log warns about rows older than the watermark | Rows arrived later than `watermark_delay`, or one row has a future timestamp | Raise the delay; filter future timestamps |
| Run-once job waits about a minute before exiting | Shutdown is checked every 60 seconds | Expected |
