package com.unified_streaming_ingestion_framework.spark.components.transformers

import com.typesafe.config.Config
import org.apache.spark.sql.DataFrame

/**
 * Runs a SQL query over the incoming DataFrame, which is registered as a temporary view
 * named `table` first.
 *
 * On a streaming DataFrame the result is also streaming, so the query must be one Structured
 * Streaming supports: projections, filters, CASE/functions, joins with static tables, and
 * aggregations only with a watermark (and an output mode the sink accepts - Kafka and file
 * sinks are append-only). The temp view is session-wide, so give each SqlTransform in a chain
 * its own `table` name.
 *
 * Config:
 * {{{
 *   { "type": "sql", "table": "orders", "query": "SELECT order_id, amount * 100 AS cents FROM orders" }
 * }}}
 */
class SqlTransform(val table: String, val query: String) extends StreamingTransform {
  require(table != null && table.trim.nonEmpty, "SqlTransform needs a 'table' name")
  require(query != null && query.trim.nonEmpty, "SqlTransform needs a 'query'")

  override def key: String = SqlTransform.KEY

  override def transform(dataFrame: DataFrame): DataFrame = {
    dataFrame.createOrReplaceTempView(table)
    dataFrame.sparkSession.sql(query)
  }
}

object SqlTransform {
  val KEY = "sql"

  def apply(table: String, query: String): SqlTransform = new SqlTransform(table, query)

  def apply(config: Config): SqlTransform =
    SqlTransform(config.getString("table"), config.getString("query"))
}
