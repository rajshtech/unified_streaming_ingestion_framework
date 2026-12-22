package com.unified_streaming_ingestion_framework.spark.components.transformers

import org.apache.spark.sql.DataFrame

/**
 * A transformation step applied to the source DataFrame before it reaches the sink.
 *
 * Implementations must work on streaming DataFrames: only use operations Structured Streaming
 * supports (select, filter, SQL on a temp view, ...). Built from config by [[StreamingTransformFactory]]
 * using the `type` key, which must match the implementation's [[key]].
 */
trait StreamingTransform {
  /** The `type` value that selects this transform in config. */
  def key: String

  def transform(dataFrame: DataFrame): DataFrame
}
