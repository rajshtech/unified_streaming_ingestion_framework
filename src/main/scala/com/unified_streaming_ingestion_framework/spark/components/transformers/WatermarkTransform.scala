package com.unified_streaming_ingestion_framework.spark.components.transformers

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.EventTimeWatermark
import org.apache.spark.sql.catalyst.util.IntervalUtils
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.types.{TimestampNTZType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String

import scala.util.Try

/**
 * Declares the event-time column and how late data may arrive (Structured Streaming's watermark).
 *
 * The watermark is `max(event time seen so far) - delay`. A row older than that may be dropped by a
 * later stateful step. On its own a watermark changes nothing: it only matters to an aggregation after it,
 * either a `window` step or a `sql` step with GROUP BY. A pipeline that only appends rows keeps every late row.
 *
 * Config:
 * {{{
 *   { "type": "watermark",
 *     "event_time_column": "event_time",
 *     "event_time_expr": "timestamp_millis(event_ts)",   # optional: creates / replaces event_time_column
 *     "watermark_delay": "10 minutes" }
 * }}}
 */
class WatermarkTransform(val eventTimeColumn: String, val delay: String, val eventTimeExpr: Option[String] = None)
  extends StreamingTransform {
  require(eventTimeColumn.trim.nonEmpty, "event_time_column must not be blank")
  EventTime.micros(delay, "watermark_delay", allowZero = true)

  override def key: String = WatermarkTransform.KEY

  override def transform(dataFrame: DataFrame): DataFrame = {
    val df = EventTime.prepare(dataFrame, eventTimeColumn, eventTimeExpr)
    require(!EventTime.hasWatermark(df),
      "The stream already has a watermark; set watermark_delay in one transform only")
    df.withWatermark(eventTimeColumn, delay)
  }
}

object WatermarkTransform {
  val KEY = "watermark"

  def apply(config: Config): WatermarkTransform =
    new WatermarkTransform(
      config.getString("event_time_column"),
      config.getString("watermark_delay"),
      config.getStringOpt("event_time_expr"))
}

/** Event-time helpers shared by the watermark and window transforms. */
private[transformers] object EventTime {

  /** Length of an interval string such as "10 minutes" in microseconds. Months and years have no fixed length. */
  def micros(value: String, setting: String, allowZero: Boolean = false): Long = {
    val interval = Try(Option(IntervalUtils.safeStringToInterval(UTF8String.fromString(value)))).toOption.flatten
      .getOrElse(throw new IllegalArgumentException(
        s"$setting '$value' is not a valid duration; use for example '30 seconds', '10 minutes' or '1 day'"))
    require(interval.months == 0, s"$setting '$value' must not use months or years; use days or shorter")
    val total = interval.days * 86400000000L + interval.microseconds
    require(total > 0 || (allowZero && total == 0), s"$setting '$value' must be ${if (allowZero) "zero or more" else "positive"}")
    total
  }

  /** Adds the event-time column if an expression is given, and checks that it is a timestamp. */
  def prepare(dataFrame: DataFrame, column: String, expression: Option[String]): DataFrame = {
    val df = expression.fold(dataFrame)(e => dataFrame.withColumn(column, expr(e)))
    val field = df.schema.fields.find(_.name.equalsIgnoreCase(column)).getOrElse(throw new IllegalArgumentException(
      s"event_time_column '$column' not found; available: ${df.columns.mkString(", ")}. " +
        "Set event_time_expr to create it"))
    require(field.dataType == TimestampType || field.dataType == TimestampNTZType,
      s"event_time_column '$column' is ${field.dataType.simpleString}, not a timestamp. Set event_time_expr, " +
        "for example \"timestamp_millis(event_ts)\" for epoch milliseconds or \"to_timestamp(event_ts)\" for text")
    df
  }

  def hasWatermark(dataFrame: DataFrame): Boolean =
    dataFrame.schema.exists(_.metadata.contains(EventTimeWatermark.delayKey))

  def hasWatermark(dataFrame: DataFrame, column: String): Boolean =
    dataFrame.schema.exists(f => f.name.equalsIgnoreCase(column) && f.metadata.contains(EventTimeWatermark.delayKey))
}
