# Unified streaming ingestion framework: design and architecture

One framework jar runs every streaming pipeline; a team adds a pipeline by writing a config file, not code.

To add a pipeline, see [Onboard a pipeline](onboarding.md).

## Architecture at a glance

```mermaid
flowchart TB
    config["<b>Pipeline config</b><br/>HOCON file, one per pipeline"]
    secrets["<b>Secrets</b><br/>File, environment or Vault"]
    registry["<b>Schema Registry</b><br/>Avro schemas for Kafka"]
    subgraph app["Spark application (UnifiedStreamingManager)"]
        direction LR
        source["<b>Source</b><br/>KafkaStreamSource<br/>S3StreamSource<br/>ApiStreamSource"]
        transform["<b>Transform (optional)</b><br/>select, custom, filter, sql,<br/>watermark, window, chain"]
        sink["<b>Sink</b><br/>DeltalakeStreamSink<br/>FileStreamSink<br/>KafkaStreamSink"]
        source --> transform --> sink
    end
    input["<b>Reads from</b><br/>Kafka topics<br/>Files: S3, ADLS, GCS, HDFS<br/>Delta tables<br/>REST APIs"]
    checkpoint["<b>Checkpoint</b><br/>Decides where a restart resumes"]
    output["<b>Writes to</b><br/>Delta tables<br/>Files: S3, ADLS, GCS, HDFS<br/>Kafka topics"]
    config --> app
    secrets --> app
    registry <--> app
    input --> source
    app <--> checkpoint
    sink --> output
```

The application also runs a Kafka offset listener, a stop-flag check and failure emails.

Each pipeline is its own Spark application running the same jar. The source, transform and sink are picked from the config by `source_type`, `type` and `sink_type`, so one pipeline’s failure or release does not touch another.

## Supported pipelines

Any source can feed any target; the config picks one of each.

| From | To Delta Lake | To files | To Kafka |
| --- | --- | --- | --- |
| **Kafka** (JSON, Avro) | Tested | Tested | Tested |
| **Files** (json, csv, parquet, orc, avro, text) | Tested | Tested | Tested |
| **Delta table** | Supported, not tested | Supported, not tested | Tested |
| **REST API** (JSON) | Tested | Tested | Tested |

"Tested" means the route has run with at least one format, on the local stack or in the automated tests. Files and Delta tables can be on S3, ADLS, GCS, HDFS or local disk. S3 was tested on a local S3-compatible store and GCS on an emulator; ADLS has not been tested on a real account.

### Ready-made templates

Each template in `src/main/resources/pipelines/` is a complete config to copy.

| Pipeline | Template | Status |
| --- | --- | --- |
| Kafka JSON → Delta, append | `local/kafka_json_to_delta_s3.conf` | Tested |
| Kafka JSON kept as text → Delta | `local/kafka_json_value_to_delta_s3.conf` | Tested |
| Kafka JSON, schema inferred per batch → Delta | `local/kafka_json_dynamic_to_delta_s3.conf` | Tested |
| Kafka JSON → Delta, upsert | `local/kafka_json_upsert_delta_s3.conf` | Runs; see [Known limitations](#known-limitations) |
| Kafka Avro → Delta | `local/kafka_avro_to_delta_s3.conf` | Tested |
| Kafka JSON → Parquet | `local/kafka_json_to_parquet_s3.conf` | Tested |
| Kafka JSON → Kafka, filtered and enriched | `local/kafka_json_to_kafka.conf` | Tested |
| Kafka JSON → Kafka Avro | `local/kafka_json_to_kafka_avro.conf` | Tested |
| Kafka → Kafka, exact copy | `local/kafka_to_kafka_mirror.conf` | Tested |
| JSON files → Kafka | `local/s3_json_to_kafka.conf` | Tested |
| JSON files → Kafka Avro | `local/s3_json_to_kafka_avro.conf` | Tested |
| Delta → Kafka | `local/delta_to_kafka.conf` | Tested |
| Kafka JSON → tumbling windows → Delta | `local/kafka_json_tumbling_window_to_delta_s3.conf` | Tested |
| Kafka JSON → sliding windows → Delta, upsert | `local/kafka_json_sliding_window_upsert_delta_s3.conf` | Tested |
| Kafka JSON → session windows → Kafka | `local/kafka_json_session_window_to_kafka.conf` | Tested |
| JSON files → tumbling windows → Parquet | `local/s3_json_tumbling_window_to_parquet_s3.conf` | Tested |
| Kafka JSON → Delta on ADLS | `cloud/kafka_json_to_delta_adls.conf` | Not run on a real account |
| Kafka JSON → Parquet on GCS | `cloud/kafka_json_to_parquet_gcs.conf` | Sink tested on an emulator |
| API, page numbers → Parquet | `local/api_breweries_to_parquet_s3.conf` | Tested on the real API |
| API, next-page URLs → Delta, upsert | `local/api_characters_to_delta_s3.conf` | Tested on the real API |
| API, cursor → Kafka | `local/api_wikipedia_to_kafka.conf` | Tested on the real API |
| API, `Link` header, incremental → Kafka | `local/api_github_issues_to_kafka.conf` | Tested on the real API, without a login |
| API with a key → Delta, upsert | `local/api_asteroids_to_delta_s3.conf` | Tested on the real API |
| API, offset, incremental → Delta on ADLS, upsert | `cloud/api_earthquakes_to_delta_adls.conf` | Tested on the real API with S3 as the target; not on a real Azure account |
| API, page numbers → Parquet on GCS | `cloud/api_breweries_to_parquet_gcs.conf` | Tested on the real API with a GCS emulator |

## Supported features

| Area | What you can configure |
| --- | --- |
| Kafka source | Topic list or name pattern; JSON with a fixed schema, as raw text, or inferred per batch; Confluent Avro; start position; maximum messages per batch; minimum Spark partitions |
| File and Delta source | New files or rows picked up as they arrive; schema given or inferred at start-up; files per batch |
| API source | API key, basic, bearer or OAuth2 login; six paging styles; full or incremental loads; retries, rate limits and throttling; quarantine for bad records |
| Transforms | Select, derived columns, filters, full SQL, and chains of these |
| Late data and windows | Watermarks; tumbling, sliding and session windows; a log of rows dropped for being too late |
| Delta target | Append, with new columns added automatically; upsert (MERGE) on key columns; partitioning |
| File target | Append parquet, orc, avro, json, csv or text; partitioning; compression |
| Kafka target | JSON, raw copy, Avro or Confluent Avro; message keys and headers; Schema Registry; producer settings |
| Triggers | Continuous, every N seconds; or run once over the available data and stop |
| Recovery | Restart from the checkpoint; optional pick-up of newly added Kafka topics |
| Security | Kafka SASL PLAIN over TLS; Schema Registry basic auth; S3, ADLS and GCS credentials; secrets from a file, environment variables or Vault |
| Operations | Stop flag for a clean shutdown; failure emails; offsets committed to a consumer group for lag monitoring |

**Not supported yet:** SQL database targets, joining two streams, a dead-letter output for bad Kafka messages and files, Kafka SCRAM, mTLS or IAM login, and secrets from an HTTP API.

## Pipeline lifecycle

Every pipeline goes through the same eight steps, driven by `UnifiedStreamingManager`.

1. **Parse arguments.** `config_path`, `pipeline_name` and `app_name` are required; `spark_master` is for local runs.
2. **Load config and secrets.** The HOCON file is read, then secrets are merged into `envConfig`.
3. **Set storage credentials.** S3, ADLS and GCS settings are applied when their `*_enabled` flag is on.
4. **Register the shutdown hook.** It watches for a stop-flag file.
5. **Build the source.** For Kafka, this also detects newly added topics when `auto_offset_toggle` is on, and registers the offset listener.
6. **Apply transforms**, in the order listed.
7. **Start the sink.** The query runs once over the available data (`trigger_once: "true"`) or every `trigger_seconds`.
8. **Stop.** The job ends when a run-once query finishes, a stop flag appears, or a batch fails. Failures exit with code 1 and send an email if one is configured.

## Components

A new source, transform or sink is one class plus one line in its builder; the pipeline driver does not change.

| Component | Config value | What it supports |
| --- | --- | --- |
| `KafkaStreamSource` | `source_type: kafka` | JSON (fixed schema, raw value, or schema inferred per batch) and Confluent Avro; topic list or pattern |
| `S3StreamSource` | `s3`, `adls`, `gcs`, `file`, `delta` | json, csv, parquet, orc, avro, text and Delta, from any storage |
| `ApiStreamSource` | `source_type: api` | JSON from REST APIs; see [API source](#api-source) |
| Transforms | `select`, `custom`, `filter`, `sql`, `chain` | Spark SQL expressions; `sql` runs a full query on the stream |
| `WatermarkTransform`, `WindowTransform` | `watermark`, `window` | Late data; tumbling, sliding and session windows |
| `LateDataListener` | Always on | Logs how many rows were dropped for arriving too late |
| `DeltalakeStreamSink` | `sink_type: delta` | Append, or MERGE on key columns |
| `FileStreamSink` | `file`, `s3`, `adls`, `gcs` | Append parquet, orc, avro, json, csv or text |
| `KafkaStreamSink` | `sink_type: kafka` | JSON, raw copy, Avro or Confluent Avro; keys and headers |
| `SecretsEngine` | `envConfig.file`, `env`, `vault` | Resolves secrets into `envConfig` |
| `CloudStorageConfig` | `adls_enabled`, `gcs_enabled` | ADLS and GCS credentials; S3 is set in `CommonUtils` |
| `KafkaLagListener` | Always on for Kafka sources | Commits processed offsets to the consumer group, for lag monitoring |

## Delivery guarantees and recovery

The checkpoint is the source of truth for progress. A restart resumes from it, and the last unfinished batch is run again; what that means for duplicates depends on the sink.

| Sink and mode | Guarantee | After a failed batch |
| --- | --- | --- |
| Delta, append | Exactly once | Delta recognises a repeated batch and skips it |
| Delta, append with `infer_schema_dynamically` | At least once | A repeated batch can add duplicate rows |
| Delta, upsert | Repeats merge onto the same keys | No duplicates, but see the ordering limitation below |
| Files | Exactly once for Spark readers | Other engines may also see files left by the failed batch |
| Kafka | At least once | Messages can be sent again |

- **Never share or delete a checkpoint.** One checkpoint belongs to one pipeline and one target.
- **Consumer group offsets are for monitoring only.** Changing them does not move the pipeline.
- **Adding a topic:** with `auto_offset_toggle: "true"`, the next restart archives the checkpoint and starts the new topic from its earliest message. The file sink refuses this setting, because Spark would silently skip new data.

## API source

The Spark driver calls the API and saves each batch of records under the checkpoint. Executors then read the saved files, never the API. Settings are in the [README](../README.md#setting-up-an-api-source).

```mermaid
flowchart LR
    api["REST API"]
    subgraph driver["Spark driver"]
        direction LR
        client["<b>ApiClient</b><br/>login, rate limit,<br/>retries"]
        fetcher["<b>ApiFetcher</b><br/>paging, record checks"]
        client --> fetcher
    end
    staged["<b>Staged batch</b><br/>under the checkpoint"]
    bad["<b>Quarantine</b><br/>bad records, by reason"]
    rest["Executors:<br/>transforms and sink"]
    api --> client
    fetcher --> staged --> rest
    fetcher --> bad
```

| Decision | Reason |
| --- | --- |
| Records are staged before Spark sees them | An API can answer differently the second time. A repeated batch reads the staged copy, so the guarantees of each sink still hold |
| Only the driver calls the API | One place keeps the rate limit; the cost is that one page is requested at a time |
| The checkpoint stores the next page and the newest change loaded | A restart continues mid-load. The newest change only moves forward when a load is complete, so an interrupted load misses nothing |
| A request that keeps failing stops the job by default | Skipping it would lose data silently, and with cursors everything after it |
| Bad records are quarantined, up to a limit | One bad record should not stop a pipeline, but a changed format should |
| Secrets stay in driver memory and are removed from stored URLs, records and errors | Some APIs send the caller's key back in their links |

A stop in the middle of a batch discards that batch and requests its pages again. Lower `max_pages_per_batch` (default 100) to repeat less.

## Late data and windows

A `window` step aggregates by event time and waits for late rows until the watermark passes the end of the window. Because it is a transform, it works with every source and sink. Settings and examples are in the [README](../README.md#late-data-and-windows).

| Decision | Reason |
| --- | --- |
| Windows are opt-in; existing pipelines are unchanged | A window replaces rows with aggregates, and append pipelines already keep late rows |
| `auto_offset_toggle` is refused with windows | The checkpoint holds the open windows; replacing it would lose them |
| Session upserts must use `output_mode: "append"` | A late row can join two sessions and change `window_start`, leaving old rows in the table |
| Too-late rows are counted in the log, not saved | Spark drops them inside the aggregation and does not expose them |

## Security and secrets

Config files name secrets but never contain them. Each `fetch_creds` entry maps a stored secret to `envConfig.<type>.<key>` at start-up.

| Secret source | Use for | State |
| --- | --- | --- |
| `file` | Local development | Tested |
| `env` | Containers and schedulers | Implemented, not tested |
| `vault` | Shared environments; AppRole login from `vault_role_id` and `vault_secret_id` | Implemented, not tested |
| `api` | — | Not implemented |

| System | Authentication |
| --- | --- |
| Kafka | SASL PLAIN, over `SASL_SSL` or `SASL_PLAINTEXT` |
| Schema Registry | Basic auth; optional truststore for a private CA |
| S3 | Access key and secret key |
| ADLS Gen2 | Account key, service principal or managed identity |
| GCS | Service account key file, or the machine’s default credentials |
| REST APIs | API key, basic, bearer token or OAuth2 client credentials |

Without a storage `*_enabled` flag, the cluster’s own credentials are used. List secret keys explicitly: `"keys": []` loads the whole file and passes every value to Kafka’s options.

## Deployment

One uber jar serves every pipeline; only the arguments differ. The runtime platform (EMR, Databricks, Kubernetes or standalone) is still to be decided.

| Part | Version | Supplied by |
| --- | --- | --- |
| Spark | 3.5.2, Scala 2.12.18 | Cluster |
| Java | 17 (tested) | Cluster |
| Delta Lake | 3.2.0 | Cluster or `--packages` |
| Hadoop, `hadoop-aws`, `hadoop-azure` | 3.3.4 | Cluster, `--packages` or `--jars` |
| GCS connector | hadoop3-2.2.36, shaded | Cluster or `--jars` |
| Kafka and Avro libraries | Kafka clients 3.6.1, Confluent 7.7.3 | Uber jar |

- **Continuous pipelines** run as long-lived jobs that the platform restarts on failure.
- **Run-once pipelines** are started by a scheduler and exit when they have caught up.
- Outside local runs, the cluster must set `spark.sql.extensions` and `spark.sql.catalog.spark_catalog` for Delta; the framework sets them only when `spark_master` is passed.

## Design decisions

| Decision | What it gives | What it costs |
| --- | --- | --- |
| Pipelines are config, not code | Teams onboard without Scala; one code path to test | Unknown or misspelled keys are ignored today |
| One Spark application per pipeline | Failures, releases and sizing stay separate | More running applications than a shared job |
| Spark checkpoint owns progress; Kafka offsets are a copy | Restarts are consistent with the sink | Offsets cannot be rewound from Kafka tools |
| Storage is chosen by the path alone | One Delta sink and one file sink cover S3, ADLS and GCS | Connectors must match the cluster’s Hadoop version |
| File sink only appends | Simple, and readable by any engine | Upserts need Delta |
| Spark, Hadoop, Delta and cloud connectors are supplied by the cluster | Fewer version clashes | Each cluster must provide the right versions |

## Known limitations

The framework is a working prototype. The first three rows can lose or corrupt data and should be fixed before production.

| Limitation | Effect | Until it is fixed |
| --- | --- | --- |
| Upsert has no ordering | When a key repeats in a batch, an arbitrary row wins | Use append, and pick the latest row when reading |
| Malformed JSON becomes a row of NULLs | Bad rows reach the table; no dead-letter output | Filter on a required column |
| `failOnDataLoss` defaults to `false` | Messages expired from Kafka before being read are skipped without an error | Set `failOnDataLoss: "true"` in `source` |
| Config is not validated | A misspelled key is ignored; an unreadable config file exits with code 0 | Check the start-up log on the first run |
| Kafka auth is SASL PLAIN only | No SCRAM, mTLS or IAM; `kafka_ssl_enabled` must be `"true"` | — |
| API source is GET and JSON only, one request at a time | No POST, XML or CSV; large APIs load slowly | Raise `page_size` |
| Avro uses the first topic’s schema | Other topics in the same pipeline may fail to decode | One Avro topic per pipeline |
| Cloud testing is incomplete | GCS was tested on an emulator; ADLS has not written to a real account | Test on a real account first |
