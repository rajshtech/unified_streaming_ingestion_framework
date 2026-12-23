package com.unified_streaming_ingestion_framework.spark.components.sources

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.sources.api.{ApiSourceConfig, ApiSourceProvider}
import org.apache.spark.sql.functions.{col, from_json}
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Streams records from a REST API that returns JSON. Pages are saved under the checkpoint before Spark processes
 * them, so a restart reads the saved pages instead of calling the API again.
 *
 * Columns: `value` (the record as JSON text), `endpoint`, `page`, `record_index`, `fetched_at`, and `recordValue`
 * (the parsed record) when `schema` is set.
 *
 * Config (the `source` block); only source_type, base_url and endpoint are required:
 * {{{
 * "source": {
 *   "source_type": "api",
 *   "base_url": "https://api.example.com",
 *   "endpoint": "/v1/orders",
 *   "query_params": { "status": "all" },
 *   "headers": { "X-Api-Version": "2" },               # not for secrets
 *   "record_path": "/data/items",                       # JSON Pointer to the records; omit if the response is the list
 *   "schema": "id STRING, amount DOUBLE",               # optional; records that do not match are quarantined
 *   "required_fields": ["/id"],                         # optional; records without them are quarantined
 *
 *   "auth": { "type": "api_key", "credentials": "orders_api", "name": "X-API-Key", "in": "header" },
 *                                                       # none | api_key | basic | bearer | oauth2_client_credentials
 *   "pagination": { "type": "cursor", "cursor_path": "/meta/next", "cursor_param": "cursor",
 *                   "page_size_param": "limit", "page_size": "200" },
 *                                                       # none | page | offset | cursor | next_url | link_header
 *   "incremental": { "field": "/updated_at", "param": "updated_since",
 *                    "initial_value": "2026-01-01T00:00:00Z", "lookback": "10 minutes" },
 *   "rate_limit": { "requests_per_second": "5", "burst": "10", "max_requests_per_run": "1000" },
 *   "retry": { "max_attempts": "6", "initial_delay": "1 second", "max_delay": "2 minutes", "max_wait": "5 minutes" },
 *   "on_request_failure": "fail",                       # fail | quarantine (page and offset pagination only)
 *   "quarantine": { "path": "s3a://lake/quarantine/orders_api", "max_percent": "10" },
 *   "poll_interval": "5 minutes",                       # between loads when trigger_once is false
 *   "max_pages_per_batch": "100"
 * }
 * }}}
 */
class ApiStreamSource(val config: ApiSourceConfig) extends StreamingSource {
  override def sourceFormat: String = classOf[ApiSourceProvider].getName

  override lazy val readStreamOptions: Map[String, String] = Map(ApiSourceProvider.IdOption -> ApiSourceProvider.register(config))

  override def read(spark: SparkSession): DataFrame = {
    val df = super.read(spark)
    config.schema.fold(df)(schema => df.withColumn("recordValue", from_json(col("value"), schema)))
  }
}

object ApiStreamSource {
  def apply(sourceConfig: Config, envConfig: Config): ApiStreamSource = new ApiStreamSource(ApiSourceConfig(sourceConfig, envConfig))
}
