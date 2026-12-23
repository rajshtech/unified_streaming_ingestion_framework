package com.unified_streaming_ingestion_framework.spark.components.transformers

import com.typesafe.config.Config
import org.apache.spark.sql.DataFrame

import scala.collection.JavaConverters.asScalaBufferConverter

/**
 * Keeps only the rows that match every filter. Each filter is a Spark SQL boolean expression,
 * e.g. "status = 'NEW'" or "amount > 100"; they are applied in order and combined with AND.
 *
 * Config:
 * {{{
 *   { "type": "filter", "filters": ["status = 'NEW'", "amount > 100"] }
 * }}}
 */
class FilterTransform(val filters: Seq[String]) extends StreamingTransform {
  require(filters.nonEmpty, "FilterTransform needs at least one filter expression")
  require(filters.forall(_.trim.nonEmpty), "FilterTransform filter expressions must not be blank")

  override def key: String = FilterTransform.KEY

  override def transform(dataFrame: DataFrame): DataFrame =
    filters.foldLeft(dataFrame)((df, condition) => df.filter(condition))
}

object FilterTransform {
  val KEY = "filter"

  def apply(filters: Seq[String]): FilterTransform = new FilterTransform(filters)

  def apply(config: Config): FilterTransform =
    FilterTransform(config.getStringList("filters").asScala.toList)
}
