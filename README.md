# Unified Streaming Ingestion Framework

A config-driven Spark Structured Streaming framework for moving data between systems without writing new Spark code for every pipeline. A pipeline is defined entirely by a HOCON config file: pick a **source**, a chain of **transforms**, and a **sink**, and the framework wires them together.

Currently implemented and tested end-to-end: **Kafka → Delta Lake**, **Kafka → Parquet files**, **Kafka → Kafka**, **S3 files → Kafka** and **Delta → Kafka**.

## How it works

```
Source (readStream)  ──▶  Transform chain  ──▶  Sink (writeStream)
     KafkaStreamSource        ChainTransform          DeltalakeStreamSink
     S3StreamSource            ├─ SqlSelectTransform  FileStreamSink
     (files / Delta)           ├─ CustomTransform     KafkaStreamSink
                               ├─ FilterTransform
                               ├─ SqlTransform
                               ├─ WatermarkTransform
                               └─ WindowTransform
```

Every pipeline runs through the same entry point, [`UnifiedStreamingManager`](src/main/scala/com/unified_streaming_ingestion_framework/spark/pipelines/UnifiedStreamingManager.scala):

1. Parse CLI args and load the HOCON config file
2. Resolve secrets (file / env / Vault / API) and merge them into the config
3. Build a `SparkSession`, register a shutdown hook and a Kafka-lag listener
4. `readStream()` → build the configured source and load a streaming `DataFrame`
5. `applyTransformations()` → run the configured transform chain
6. `writeStream()` → build the configured sink and start the streaming query

Source, transform, and sink types are each resolved through a small factory/builder (`StreamingSourceBuilder`, `StreamingTransformFactory`, `StreamingSinkBuilder`) based on a `"type"` / `"source_type"` / `"sink_type"` field in the config, so adding a new implementation doesn't require touching the pipeline driver.

## Status

| Component | Status |
|---|---|
| Kafka source (Avro via Schema Registry, or JSON — value-as-string / struct-with-explicit-schema) | ✅ Implemented |
| S3 / file / Delta source (json, csv, parquet, orc, avro, text, delta) | ✅ Implemented |
| REST API source (JSON over GET; login, paging, retries, rate limits, quarantine, incremental loads) | ✅ Implemented |
| Delta Lake sink (insert and merge/upsert) | ✅ Implemented |
| Kafka sink (JSON, raw passthrough, Avro / Confluent Avro with Schema Registry, keys, headers, SASL) | ✅ Implemented |
| `select` / `custom` / `filter` / `sql` / `chain` transforms | ✅ Implemented |
| Late data: watermarks with tumbling, sliding and session windows | ✅ Implemented |
| File-based secrets | ✅ Implemented |
| HashiCorp Vault secrets | ⚠️ Implemented, untested here |
| Env-var secrets | ⚠️ Implemented, untested here |
| API/HTTPS-based secrets | ❌ Not implemented |
| File sink (parquet, orc, avro, json, csv, text; append only) | ✅ Implemented |
| Google Cloud Storage (`gs://`) | ✅ Delta and Parquet tested against an emulator, not a real bucket |
| ADLS Gen2 (`abfss://`) | ⚠️ Implemented; the connector accepts the settings, but no real storage account has been tested |
| SQL/Greenplum sinks | ❌ Not implemented |
| Auto-offset-toggle (detect newly-added topics on restart) | ⚠️ Implemented, lightly tested — only exercised once a checkpoint already exists |

Unimplemented sink/source types fail fast with a clear `UnsupportedOperationException` / `IllegalArgumentException` rather than doing something silently wrong.

## Prerequisites

- JDK 17 (the build targets Java 8 bytecode via `maven-compiler-plugin`, but compiles and runs fine under JDK 17)
- Maven 3.9+
- Docker Desktop (for the local Kafka broker via `docker-compose.yml`)
- A local [Apache Spark 3.5.2](https://spark.apache.org/downloads.html) distribution (matching `spark.version` in `pom.xml`) if you want to run the pipeline with `spark-submit` rather than in an existing cluster
- On Windows: [`winutils.exe`](https://github.com/cdarlint/winutils) for Hadoop 3.3.x, with `HADOOP_HOME` pointing at the folder containing `bin/winutils.exe`

## Project layout

```
src/main/scala/.../spark/
├── pipelines/            # Entry point: UnifiedStreamingManager, StreamingPipelineController
└── components/
    ├── sources/          # StreamingSource + StreamingSourceBuilder, KafkaStreamSource, ApiStreamSource
    │   └── api/          # API client, logins, paging, staging, quarantine
    ├── sinks/             # StreamingSink + StreamingSinkBuilder, Delta/File/Kafka sinks
    ├── transformers/      # StreamingTransform + StreamingTransformFactory, Chain/SqlSelect/Custom
    ├── secret_manager/    # SecretsEngine + File/Env/Vault/Https IO clients
    ├── listeners/         # KafkaLagListener - offset tracking & commit-back-to-Kafka
    ├── shutdown_manager/  # Graceful shutdown hook
    ├── spark_utils/       # Filesystem helpers, email notifications
    └── utils/             # Shared config/Kafka-param helpers

src/main/resources/
├── kafka2delta.conf        # Sample Kafka → Delta pipeline config (local filesystem)
├── pipelines/local/        # Validated local pipeline configs, one per flow (see catalog below)
├── pipelines/cloud/        # Templates for ADLS and GCS targets
└── config_secrets.example  # Template for local file-based secrets (copy to config_secrets)

docker-compose.yml           # Local Kafka (KRaft, SASL), Schema Registry, S3 (SeaweedFS)
docker/secrets/broker_jaas.conf.example  # Template broker credentials (copy to broker_jaas.conf)
scripts/local/               # Helper scripts: create topics, produce JSON/Avro, run pipelines, query S3
```

## Running the sample pipeline locally

### 1. Set up local secrets (not committed to git)

```bash
cp src/main/resources/config_secrets.example src/main/resources/config_secrets
cp docker/secrets/broker_jaas.conf.example docker/secrets/broker_jaas.conf
```

Edit both files and replace `CHANGEME_USERNAME` / `CHANGEME_PASSWORD` with matching values — the username/password in `config_secrets` (what the pipeline authenticates with) must match a `user_<username>="<password>"` entry in `broker_jaas.conf` (what the broker accepts). Keep the `admin` / `admin-secret` entry in `broker_jaas.conf` as-is; the broker uses it for its own inter-broker auth.

### 2. Point the config at your checkout

`src/main/resources/kafka2delta.conf` currently uses absolute paths. Update these to match your machine:

- `envConfig.file.fetch_creds[].path` → path to your local `config_secrets`
- `target.checkpoint_path` / `target.target_path` → where you want the checkpoint and Delta table written locally

### 3. Start Kafka

```bash
docker compose up -d
```

This brings up a single-node Kafka broker (KRaft mode, no Zookeeper) on `localhost:9092`, secured with SASL_PLAINTEXT using the credentials from `broker_jaas.conf`.

### 4. Build

```bash
mvn clean package -DskipTests
```

This produces `target/unified_streaming_ingestion_framework-1.0.0-SNAPSHOT-uber.jar`. Spark, Hadoop, and Delta are deliberately excluded from the shaded jar (see the `maven-shade-plugin` filters in `pom.xml`) since a real cluster already provides them — for local runs, supply Delta via `--packages`.

### 5. Produce a test message

The sample config expects JSON messages on a topic named `user_activity` matching the schema in `source.infer_as_struct`. From inside the Kafka container:

```bash
docker exec -it kafka bash -c '
cat > /tmp/client.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="<CHANGEME_USERNAME>" password="<CHANGEME_PASSWORD>";
EOF
echo "{\"article_id\":\"a1\",\"article_version_id\":\"v1\",\"client_code\":\"c1\",\"eecode\":\"e1\",\"id\":\"1\",\"module_id\":\"m1\",\"origin\":\"web\",\"proc_city\":\"nyc\",\"user_device\":\"mobile\",\"view_timestamp\":1700000000}" | kafka-console-producer --bootstrap-server localhost:9092 --producer.config /tmp/client.properties --topic user_activity
'
```

### 6. Run the pipeline

```bash
spark-submit \
  --class com.unified_streaming_ingestion_framework.spark.pipelines.StreamingPipelineController \
  --master "local[*]" \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  target/unified_streaming_ingestion_framework-1.0.0-SNAPSHOT-uber.jar \
  config_path=/absolute/path/to/src/main/resources/kafka2delta.conf \
  pipeline_name=kafka2delta \
  app_name=local_test \
  spark_master=local[*]
```

`trigger_once` is `true` in the sample config, so this processes everything currently available on the topic and exits (`Trigger.AvailableNow`). Set it to `"false"` and adjust `trigger_seconds` for continuous processing.

Query the result:

```bash
spark-sql \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
  -e "SELECT * FROM delta.\`/absolute/path/to/target_lo/data\`"
```

## Local end-to-end stack and pipeline catalog

`docker compose up -d` starts everything the pipelines need locally:

| Service | Address | Purpose |
|---|---|---|
| `kafka` | `localhost:9092` (SASL_PLAINTEXT) | Broker for the pipeline; `kafka:29092` for other containers |
| `schema-registry` | `http://localhost:8081` | Confluent Schema Registry for Avro topics |
| `s3` | `http://localhost:9000` | S3-compatible object store ([SeaweedFS](https://github.com/seaweedfs/seaweedfs)); `s3-init` creates the `lake` bucket |
| `s3` file browser | `http://localhost:8888/buckets/lake/` | Browse folders and download files in a web browser (no login; this machine only) |

MinIO's container images are no longer published, so SeaweedFS is used instead. The pipeline talks to it over `s3a://`, through the same code path it uses for real S3. S3 credentials default to `localadmin` / `localadmin-secret` (override with `S3_ACCESS_KEY` / `S3_SECRET_KEY`) and must match `s3_*` in `config_secrets`.

### Helper scripts (`scripts/local/`, run from the repo root in Git Bash or any POSIX shell)

| Script | What it does |
|---|---|
| `create_topic.sh <topic> [partitions]` | Creates a topic (SASL auth from `config_secrets`) |
| `produce_json.sh <topic> < file.jsonl` | One JSON message per line |
| `produce_avro.sh <topic> <schema.avsc> < file.jsonl` | Confluent Avro; registers `<topic>-value` in Schema Registry |
| `run_pipeline.sh <config> <pipeline_name>` | `spark-submit` with Delta + hadoop-aws on the classpath; prefix with `WITH_AZURE=1` / `WITH_GCS=1` for `abfss://` / `gs://` paths |
| `query.sh '<sql>'` | Spark SQL against the local S3, e.g. ``SELECT * FROM delta.`s3a://lake/orders_json/data` `` |

They need `SPARK_HOME` pointing at Spark **3.5.x** (Delta 3.2 does not run on 3.4) and the uber jar built (`mvn clean package -DskipTests`). Sample data lives in `scripts/local/data/`.

### Pipeline configs (`src/main/resources/pipelines/local/`)

| Config | Flow | Status (validated locally) |
|---|---|---|
| `kafka_json_to_delta_s3.conf` | JSON + explicit schema → Delta on S3, append | ✅ Works. Malformed messages become all-NULL rows |
| `kafka_json_value_to_delta_s3.conf` | JSON kept as raw string → Delta on S3 | ✅ Works |
| `kafka_json_dynamic_to_delta_s3.conf` | JSON, schema inferred per batch → Delta on S3 | ✅ Works (bad lines go to `_corrupt_record`). Reads each batch 3× |
| `kafka_json_upsert_delta_s3.conf` | JSON → Delta on S3, MERGE on `order_id` | ⚠️ Runs, but duplicate keys within a batch keep an arbitrary row (not the latest); malformed messages add NULL-key rows |
| `kafka_avro_to_delta_s3.conf` | Confluent Avro via Schema Registry → Delta on S3 | ✅ Works |
| `kafka_json_to_parquet_s3.conf` | JSON → Parquet on S3 | ✅ Works |
| `kafka_json_to_kafka.conf` | JSON → filter + SQL transforms → Kafka `orders_enriched`, keyed by `order_id` | ✅ Works; restart sends only new messages |
| `kafka_to_kafka_mirror.conf` | Kafka → Kafka byte-for-byte copy (any payload) | ✅ Works, also into a topic with fewer partitions |
| `s3_json_to_kafka.conf` | JSON files under `s3a://lake/landing/orders/` → Kafka `orders_from_s3` | ✅ Works; new files picked up on the next run/batch |
| `delta_to_kafka.conf` | Delta table on S3 → Kafka `orders_from_delta` | ✅ Works |
| `kafka_json_to_kafka_avro.conf` | JSON → filter + SQL → Confluent Avro `orders_enriched_avro`, schema from `src/main/resources/schemas/orders_enriched.avsc` | ✅ Works; decoded with Confluent's `kafka-avro-console-consumer` |
| `s3_json_to_kafka_avro.conf` | JSON files → Confluent Avro key and value `orders_from_s3_avro`, schemas generated and registered | ✅ Works |
| `kafka_json_tumbling_window_to_delta_s3.conf` | JSON → 5-minute tumbling windows → Delta on S3, append | ✅ Works; late rows counted, too-late rows dropped, no duplicates across restarts |
| `kafka_json_sliding_window_upsert_delta_s3.conf` | JSON → 10-minute windows every 5 minutes → Delta on S3, MERGE | ✅ Works; late rows counted, too-late rows dropped, no duplicates across restarts |
| `kafka_json_session_window_to_kafka.conf` | JSON → session windows → Kafka `orders_sessions` | ✅ Works; late rows counted, too-late rows dropped, no duplicates across restarts |
| `s3_json_tumbling_window_to_parquet_s3.conf` | JSON files under `s3a://lake/landing/orders_windows/` → tumbling windows → Parquet on S3 | ✅ Works; late rows counted, too-late rows dropped, no duplicates across restarts |
| `api_breweries_to_parquet_s3.conf` | Open Brewery DB, page numbers → Parquet on S3 | ✅ Works against the real API |
| `api_characters_to_delta_s3.conf` | Rick and Morty API, next-page URLs → Delta on S3, MERGE | ✅ Works against the real API |
| `api_wikipedia_to_kafka.conf` | Wikipedia, cursor → Kafka `wikipedia_pages` | ✅ Works against the real API |
| `api_github_issues_to_kafka.conf` | GitHub issues, `Link` header, incremental → Kafka `github_issues` | ✅ Works without a login; the second run loads only changes. The optional token has not been tried |
| `api_asteroids_to_delta_s3.conf` | NASA near-Earth objects, API key, limited requests per run → Delta on S3, MERGE | ✅ Works with NASA's `DEMO_KEY`; each run continues where the last one stopped |

To drop a file into the local S3 landing path: `curl -F "file=@scripts/local/data/orders_batch1.jsonl" http://localhost:8888/buckets/lake/landing/orders/`. Read a topic back with `docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --consumer.config /tmp/client.properties --topic <topic> --from-beginning` (after any helper script has written `/tmp/client.properties`).

Example, end to end:

```bash
docker compose up -d
mvn clean package -DskipTests
scripts/local/create_topic.sh orders_json
scripts/local/produce_json.sh orders_json < scripts/local/data/orders_batch1.jsonl
scripts/local/run_pipeline.sh src/main/resources/pipelines/local/kafka_json_to_delta_s3.conf orders_json_delta
scripts/local/query.sh 'SELECT * FROM delta.`s3a://lake/orders_json/data`'
```

### Running from an IDE (IntelliJ / PyCharm)

IntelliJ picks up the shared run configuration **`streaming_run (local)`** from `.run/streaming_run_local.run.xml`; change its `config_path` / `pipeline_name` to run another pipeline. To create one by hand, use an **Application** configuration with the settings below. The VM options field is hidden by default: **Modify options → Add VM options**.

| Setting | Value |
|---|---|
| Main class | `com.unified_streaming_ingestion_framework.spark.pipelines.StreamingPipelineController` |
| Program arguments | `config_path=src/main/resources/pipelines/local/kafka_json_to_delta_s3.conf pipeline_name=orders_json_delta app_name=ide spark_master=local[*]` |
| Working directory | the repository root (config and secret paths are relative) |
| Classpath | the project module, with **"Add dependencies with 'provided' scope to classpath"** ticked (Spark is `provided`) |
| VM options (JDK 17) | `--add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED` |

`spark_master` is required when not using `spark-submit`; without it Spark fails with "A master URL must be set". After changing `pom.xml`, reload the Maven project in the IDE so it picks up the pinned Scala (2.12.18) and SLF4J (2.0.7) versions.

## Setting up a Kafka source

A Kafka source is configured in two places: **secrets** (where to connect and as whom) and the **`source`** block (what to read and how to decode it). `kafka_json_to_delta_s3.conf` is the commented reference.

**1. Secrets** (`envConfig`). Resolved from `file`, `env` or `vault` into `envConfig.<type>.<key>`:

```hocon
"envConfig": {
  "file": { "fetch_creds": [
    { "type": "kafka",         "path": "src/main/resources/config_secrets", "keys": ["username:kafka_user", "password:kafka_pwd"] },
    { "type": "kafka_configs", "path": "src/main/resources/config_secrets", "keys": ["kafka_sasl_bootstrap_servers"] }
  ]}
}
```

- `kafka.username` / `kafka.password`: SASL credentials (`"<name in config>:<name in secret store>"`).
- `kafka_configs.kafka_sasl_bootstrap_servers`: the brokers (required). Add `kafka_schema_registry` for Avro.
- List keys explicitly: `"keys": []` loads every key in the file, and all of them are passed to Spark as Kafka options (passwords and S3 keys included).
- For `env`, the same structure without `path`; values come from environment variables. For `vault`, add `url`, `port`, `nameSpace`; AppRole credentials come from the `vault_role_id` / `vault_secret_id` env vars.

**2. Connection and auth** (`source`):

| Key | Value | Notes |
|---|---|---|
| `source_type` | `kafka` | |
| `topics` / `topic_pattern` | list / regex | A pattern is resolved to a topic list once, at start-up |
| `kafka_ssl_enabled` | `"true"` | Means "SASL on". Must be `true` today; `false` crashes at start-up |
| `kafka_security_protocol` | `SASL_PLAINTEXT` / `SASL_SSL` | |
| `sasl_mechanism` | `PLAIN` | Only PLAIN works; SCRAM, mTLS and IAM are not supported yet |
| `groupId_prefix` | e.g. `orders` | Spark consumes as `<prefix>-<uuid>` |
| `group_id` | e.g. `orders_delta` | Group the framework commits processed offsets to after each batch (lag monitoring only; the checkpoint is the source of truth) |

**3. Reading position and throughput**: `starting_offsets` (`earliest` / `latest` / JSON; first run only), `max_offsets_per_trigger`, and `target.auto_offset_toggle: "true"` to start topics added later from `earliest` on restart.

**4. Payload decoding**:

| `kafka_payload_format` | `json_schema_inference_type` | Result |
|---|---|---|
| `json` | `infer_as_struct` + `infer_as_struct: "<Spark StructType JSON>"` | Parsed into `recordValue`; select `recordValue.*` in a transform |
| `json` | `infer_as_value` | `value` stays binary; `cast(value as string)` in a transform |
| `json` | `infer_schema_dynamically` | Schema inferred per micro-batch (Delta insert only); keep `value` as a string column |
| `avro` (default) | — | Decoded into `recordValue` with the latest `<first topic>-value` schema. Needs `envConfig.vault_schema_registry_enabled: "true"` (means "use Schema Registry"), `basic_auth_credentials_source: "USER_INFO"`, and `kafka_configs.kafka_schema_registry`. For an https registry with a private CA, set `envConfig.schema_registry_truststore_location` / `_password` |

Every message also carries the Kafka columns `key`, `value`, `topic`, `partition`, `offset`, `timestamp`, which you can select in the transform.

## Transforms

`transform` is either one transform or a `chain` of them, applied in order. All of them work on streaming DataFrames.

| `type` | Keys | Does |
|---|---|---|
| `select` | `selectExpr: [...]` | `df.selectExpr(...)` |
| `custom` | `custom_transform: { name: "<expr> as name" }` | Adds derived columns |
| `filter` | `filters: ["status = 'NEW'", "amount > 100"]` | Keeps rows matching **all** expressions |
| `sql` | `table`, `query` | Registers the DataFrame as temp view `table` and runs `query` on it |
| `watermark` | `event_time_column`, `watermark_delay` | Sets how late rows may arrive, for a later `sql` aggregation or `window` |
| `window` | See [Late data and windows](#late-data-and-windows) | Aggregates into tumbling, sliding or session windows |

`sql` on a stream supports projections, filters, functions, CASE and joins with static tables. Aggregations need a `watermark` step first, and the Kafka and file sinks only accept append output; give each `sql` step its own `table` name.

## Late data and windows

Add a `window` step to `transform` to aggregate by event time and wait for late rows. It works with every source and sink.

```hocon
{ "type": "window",
  "event_time_column": "event_time",
  "event_time_expr": "timestamp_millis(event_ts)",   # optional: builds event_time_column
  "watermark_delay": "10 minutes",                   # how late a row may arrive

  "window_type": "tumbling",                         # tumbling | sliding | session
  "window_duration": "5 minutes",

  "group_by": ["customer_id"],                       # optional: columns or expressions
  "aggregations": ["count(*) as order_count", "sum(amount) as total_amount"] }
```

| `window_type` | Required | Optional | Windows |
|---|---|---|---|
| `tumbling` | `window_duration` | `window_offset` | Fixed size, no overlap |
| `sliding` | `window_duration`, `slide_duration` | `window_offset` | Fixed size, overlapping; a row counts in several windows |
| `session` | `gap_duration` | — | One per burst of activity; closes after `gap_duration` without a row |

The output has `window_start`, `window_end`, the `group_by` columns and the aggregations; other columns are gone. Windows align to UTC, so a daily window for another time zone needs `window_offset`.

**How late rows are treated.** The watermark is the latest event time seen, minus `watermark_delay`.

- A row for a window that is still open is counted, however late it is.
- A row whose windows have all closed is dropped. The job logs a warning with the count (`LateDataListener`); the rows themselves are not saved.
- Rows with a NULL event time are dropped without a warning.
- A window closes only when newer data moves the watermark past its end. The last windows stay open until then, also between `trigger_once` runs.

**When results are written**

| Sink | Behaviour |
|---|---|
| Delta insert, files, Kafka | Each window once, after it closes |
| Delta upsert (`output_mode: "update"`, the default) | At once, then corrected as rows arrive. Put `window_start` and every `group_by` column in `mergeMatchFields`, and filter out NULL keys |
| Delta upsert with `output_mode: "append"` | Once, after it closes. Required for session windows |

**Rules**

- Set `auto_offset_toggle: "false"`. The checkpoint holds the open windows, so replacing it would lose them; the job refuses to start otherwise.
- Use a new checkpoint and target when you change the window, `group_by` or aggregations.
- Filter out future timestamps, as the templates do. One wrong date in the future closes every window and makes normal rows too late.
- `spark.sql.shuffle.partitions` is fixed by the first run of a checkpoint; choose it before going live.
- `infer_schema_dynamically` cannot be combined with a window.

For aggregations written in SQL, put a `watermark` step (`event_time_column`, `watermark_delay`) before the `sql` step. A watermark without an aggregation after it has no effect: pipelines that only append rows already keep every late row.

## Setting up an S3 / file / Delta source

```hocon
"source": {
  "source_type": "s3",                 # s3 | adls | gcs | file | delta (delta implies format delta)
  "format": "json",                    # json | csv | parquet | orc | avro | text | delta
  "path": "s3a://lake/landing/orders/",
  "schema": "order_id STRING, amount DOUBLE",   # DDL or StructType JSON
  "read_options": { "maxFilesPerTrigger": "10", "header": "true" }
}
```

File streams need a schema. Without `schema`, it is inferred once at start-up from the files already at `path` (start-up fails with a hint if the path is empty). Delta and text sources don't need one. S3 credentials come from `envConfig.s3_enabled` / `envConfig.s3.*`, as for the Delta sink.

## Setting up an API source

Loads JSON from any REST API that answers GET requests. A new API is a new config file, not new code.

```hocon
"envConfig": {
  "file": { "fetch_creds": [ { "type": "orders_api", "path": "src/main/resources/config_secrets", "keys": ["api_key:orders_api_key"] } ] }
},
"source": {
  "source_type": "api",
  "base_url": "https://api.example.com",
  "endpoint": "/v1/orders",
  "query_params": { "status": "all" },
  "record_path": "/data/items",        # where the records are in the response; omit if the response is the list
  "schema": "id STRING, amount DOUBLE, updated_at TIMESTAMP",
  "required_fields": ["/id"],
  "auth": { "type": "api_key", "credentials": "orders_api", "in": "header", "name": "X-API-Key" },
  "pagination": { "type": "cursor", "cursor_path": "/meta/next", "cursor_param": "cursor", "page_size_param": "limit", "page_size": "200" },
  "incremental": { "field": "/updated_at", "param": "updated_since", "initial_value": "2026-01-01T00:00:00Z", "lookback": "10 minutes" },
  "rate_limit": { "requests_per_second": "5", "burst": "10", "max_requests_per_run": "1000" },
  "retry": { "max_attempts": "6", "initial_delay": "1 second", "max_delay": "2 minutes", "max_wait": "5 minutes" },
  "quarantine": { "path": "s3a://lake/quarantine/orders_api", "max_percent": "10" },
  "poll_interval": "5 minutes"         # time between loads when trigger_once is "false"
}
```

Only `source_type`, `base_url` and `endpoint` are required. The output columns are `value` (the record as JSON text), `endpoint`, `page`, `record_index`, `fetched_at`, and `recordValue` (the parsed record) when `schema` is set.

**Login (`auth.type`).** The secrets come from `envConfig.<credentials>`. Any name works except `api`, which is reserved.

| Type | Secrets | Other settings |
|---|---|---|
| `none` (default) | | |
| `api_key` | `api_key` | `name`; `in`: `header` (default) or `query`; optional `prefix`, for example `"Token "` |
| `basic` | `username`, `password` | |
| `bearer` | `token` | |
| `oauth2_client_credentials` | `client_id`, `client_secret` | `token_url`; optional `scope`; `client_auth`: `body` (default) or `basic` |

**Paging (`pagination.type`).** `page_size_param` and `page_size` work with all of them.

| Type | Settings | Ends when |
|---|---|---|
| `none` (default) | | After one request |
| `page` | `page_param`, `start_page`; optional `total_pages_path` | The last page is reached, or a page is empty |
| `offset` | `offset_param`, `start_offset` | A page is empty |
| `cursor` | `cursor_path`, `cursor_param`; optional `initial_cursor`, `stop_on_empty` | The response has no cursor |
| `next_url` | `next_url_path` | The response has no next URL |
| `link_header` | | The `Link` header has no `rel="next"` |

`has_more_path` points to a true/false field, for `page`, `offset` and `cursor`. `end_on_status: ["404"]` is for APIs that answer past the last page with an error. `max_pages` (default 100,000) stops a load that never ends.

**When something fails**

| Problem | What happens |
|---|---|
| Timeout, connection error, 408, 425, 500, 502, 503, 504, or a response that is not JSON | Retried with growing, randomised waits, up to `max_attempts`; then the job stops and keeps its position |
| 429, or 403 with a used-up quota | Waits as long as the API asks, and halves the request rate for a while. If the wait is longer than `max_wait`, the position is saved: a run-once job ends normally, a continuous job carries on later |
| 401 | One new OAuth2 token is requested; other logins stop the job |
| Other 4xx | The job stops at once |
| A record does not match `schema`, or lacks a `required_fields` value | Goes to quarantine and the load continues. Without `quarantine.path`, the job stops |
| More than `max_percent` of a batch is bad (and at least `min_count`, default 10) | The job stops, because the API's format has probably changed |

Quarantine files are JSON lines under `<path>/reason=<reason>/date=<date>/`, with the record, the reason and the URL. With `on_request_failure: "quarantine"`, a page that keeps failing is recorded there and skipped. This is only allowed for `page` and `offset`, because the other styles need each response to find the next page. Read quarantine with `spark.read.json`; nothing deletes these files.

**Good to know**

- **Use a Delta upsert unless each load is meant to be a full copy.** Without `incremental`, every load reads the whole API again. With it, records inside the `lookback` are loaded again.
- **Sort incremental loads newest first** if the API lets you. If records change while pages are being read, oldest first can shift one past a page boundary and miss it.
- **Deleted records are not noticed**, unless the API reports them.
- Links and redirects to another host are refused, so the login never leaves `base_url`. HTTP without TLS is refused when a login is set.
- Secrets are removed from logs, error messages, the checkpoint, quarantine and the loaded records.
- Requests are made one at a time from the Spark driver. POST, XML and CSV are not supported yet.

## Setting up a file sink

```hocon
"target": {
  "sink_type": "file",                 # file | s3 | adls | gcs - the same sink; the path decides the storage
  "format": "parquet",                 # parquet (default) | orc | avro | json | csv | text
  "target_path": "s3a://lake/orders/data",
  "checkpoint_path": "s3a://lake/orders/_checkpoint",
  "partitionBy": "batchid",            # optional, ';'-separated
  "trigger_once": "false", "trigger_seconds": "10",
  "write_options": { "compression": "snappy", "maxRecordsPerFile": "1000000" }
}
```

Append only: use `sink_type: "delta"` for upserts, and for `infer_schema_dynamically`. Spark tracks committed files in `<target_path>/_spark_metadata`; Spark readers use it to skip files from failed batches, but other engines don't. Every micro-batch writes at least one file per partition, so choose `trigger_seconds` accordingly.

A file target must keep its checkpoint. With a new one, Spark would silently skip new data, so the job refuses to start; `auto_offset_toggle: "true"` is refused for the same reason. To reload, use a new `target_path` and a new `checkpoint_path`.

## Cloud storage: S3, ADLS Gen2, GCS

The Delta and file sinks, the file/Delta source, and checkpoints work with any of these paths. Credentials go in `envConfig`; without the `*_enabled` flag the cluster's own settings are used.

| Storage | Path | `envConfig` |
|---|---|---|
| S3 | `s3a://bucket/...` | `s3_enabled: "true"`, `s3.access_key` / `secret_key` / `endpoint` |
| ADLS Gen2 | `abfss://container@account.dfs.core.windows.net/...` | `adls_enabled: "true"`, `adls.storage_account`, `adls.auth_type`: `account_key` (`account_key`), `service_principal` (`tenant_id`, `client_id`, `client_secret`) or `managed_identity` (optional `tenant_id`, `client_id`) |
| GCS | `gs://bucket/...` | `gcs_enabled: "true"`, `gcs.auth_type`: `service_account` (`keyfile`, a JSON key path present on every node), `application_default` (`GOOGLE_APPLICATION_CREDENTIALS`, otherwise the VM's service account) or `none` |

Load secrets with `fetch_creds` entries of `type` `adls` / `gcs`; see `pipelines/cloud/` for complete examples. One ADLS account can be configured per pipeline.

The connectors are not in the uber jar. Clusters on Azure and Google Cloud usually provide them; otherwise add `--packages org.apache.hadoop:hadoop-azure:3.3.4`, or `--jars` with `gcs-connector-hadoop3-2.2.36-shaded.jar`. GCS connector 3.x needs Hadoop 3.3.5 or newer and fails on Spark 3.5's bundled 3.3.4.

## Setting up a Kafka sink

```hocon
"target": {
  "sink_type": "kafka",
  "topic": "orders_out",
  "checkpoint_path": "s3a://lake/orders_out/_checkpoint",
  "trigger_once": "false", "trigger_seconds": "10",
  "value_format": "auto",              # auto | json | raw
  "key_expr": "order_id",              # optional SQL expression
  "value_columns": ["order_id", "amount"],   # optional, json only
  "include_headers": "false",
  "kafka_ssl_enabled": "true", "kafka_security_protocol": "SASL_SSL", "sasl_mechanism": "PLAIN",
  "credentials_key": "kafka",          # envConfig.<key>.username / password
  "bootstrap_servers": "host:9092",    # optional; default envConfig.kafka_configs.kafka_sasl_bootstrap_servers
  "max_request_size": "10485760",
  "write_options": { "kafka.acks": "all", "kafka.compression.type": "lz4" }
}
```

- **Value**: `json` serializes the row (or `value_columns`) with `to_json`; `raw` sends an existing `value` column as it is; `auto` picks `raw` when there is a `value` column (Kafka → Kafka copy) and `json` otherwise (any other source); `avro_confluent` / `avro`: see below.
- **Key**: `key_expr`, or in raw mode the existing `key` column; none means Kafka's default partitioner.
- Only `key`, `value` and (optionally) `headers` are sent. The source's `topic`/`partition` columns are dropped, so a Kafka → Kafka job never writes to the source's partition numbers.
- Use a different `credentials_key` (and `bootstrap_servers`) to write to a different cluster than the one you read from.

### Avro and Schema Registry

```hocon
"value_format": "avro_confluent",      # Confluent wire format: magic byte + schema id + Avro
"schema_registry_url": "http://registry:8081",   # default envConfig.kafka_configs.kafka_schema_registry
"avro_schema": "src/main/resources/schemas/orders_enriched.avsc",   # inline JSON or a path (local, s3a://)
# "schema_version": "latest",          # instead: write with an existing version, register nothing
"avro_record_name": "Order", "avro_record_namespace": "com.acme",  # generated schemas only
"key_format": "avro_confluent",        # string (default) | avro_confluent
"key_columns": ["order_id"]            # Avro key record; or key_expr for a single value
```

| Writer schema | Set | Registry |
|---|---|---|
| Generated from the DataFrame (default) | nothing | Registered under `<topic>-value` / `<topic>-key` (topic-name strategy) |
| Supplied `.avsc` | `avro_schema` / `key_avro_schema` | Registered the same way |
| Existing version | `schema_version` / `key_schema_version` = `latest` or a number | Downloaded; nothing registered (needs only read access) |

- Registration happens once, when the query starts; the same schema again reuses its version. The registry's compatibility rule applies, and an incompatible schema stops the job at start-up with the subject name in the error.
- Generated schemas make nullable columns `["type","null"]` unions **without a default**. Under the default BACKWARD rule, dropping a column is accepted but **adding one is rejected**. For a topic whose schema will grow, supply an `.avsc` whose fields are `["null", ...]` with `"default": null` (as `orders_enriched.avsc` does), or use `schema_version`.
- Column names must be valid Avro names (`[A-Za-z_][A-Za-z0-9_]*`); rename others in a transform.
- Registry basic auth is added when `envConfig.basic_auth_credentials_source` is set (user/password from `envConfig.<credentials_key>`), and a truststore from `envConfig.schema_registry_truststore_location` / `_password`.
- `value_format: "avro"` writes plain Avro (no registry, no schema id in the message) with `avro_schema` or a generated schema; readers must be given the same schema.

## Tests

```bash
mvn test -DskipTests=false                                   # all suites
mvn test -DskipTests=false -DtagsToExclude=IntegrationTest   # without the docker stack
```

Unit suites cover the transforms, the Kafka sink's config parsing and record shaping, the S3/file/Delta source, the API source (against a local test server), the file sink and the cloud credentials. `GcsSinkIntegrationSpec` needs the GCS emulator (command in the file) and is cancelled without it. `KafkaStreamSinkIntegrationSpec` (tag `IntegrationTest`) writes to the docker-compose broker and reads the topics back; it is cancelled when the broker isn't reachable and deletes the topics it creates.

## Configuration reference

Pipelines are configured via a single HOCON file, passed with `config_path=...`. Top-level sections:

| Section | Purpose |
|---|---|
| `appControlConfig` | Stop-flag file paths for external graceful shutdown |
| `email` | SMTP settings for failure notifications (optional — skipped if `email_to_address` is blank) |
| `envConfig` | Where to resolve secrets from (`file`, `env`, `vault`, `api`) and S3/ADLS/GCS/schema-registry settings |
| `source` | `source_type` (`kafka`, `s3`, `adls`, `gcs`, `file`, `delta`, `api`) and its settings |
| `target` | `sink_type` (`delta`, `file` / `s3` / `adls` / `gcs`, `kafka`), path or topic, checkpoint path, trigger, sink-specific options |
| `transform` | A `chain` of `select` / `custom` / `filter` / `sql` / `watermark` / `window` steps applied to the source `DataFrame` |

See the inline comments in [`kafka2delta.conf`](src/main/resources/kafka2delta.conf) for the full set of options — most of the interesting behavior (JSON schema inference mode, SASL toggles, merge vs. insert) is driven from there.

## License

No license file is currently included — until one is added, default copyright applies (all rights reserved). Add a `LICENSE` file before relying on this being open source in practice.
