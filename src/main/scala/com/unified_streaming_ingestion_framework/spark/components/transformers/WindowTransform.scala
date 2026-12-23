package com.unified_streaming_ingestion_framework.spark.components.transformers

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{col, expr, session_window, window}
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.JavaConverters.asScalaBufferConverter

/** How rows are assigned to windows. */
sealed trait WindowSpec {
  def column(eventTime: Column): Column
}

/** Fixed-size windows. `slide` equal to `duration` gives tumbling windows; shorter gives overlapping (sliding) ones. */
case class FixedWindow(duration: String, slide: String, offset: String) extends WindowSpec {
  override def column(eventTime: Column): Column = window(eventTime, duration, slide, offset)
}

/** A window per burst of activity: it closes after `gap` without a new row for the same group. */
case class SessionWindow(gap: String) extends WindowSpec {
  override def column(eventTime: Column): Column = session_window(eventTime, gap)
}

/**
 * Aggregates rows into event-time windows, waiting for late rows up to the watermark delay.
 * Works with every source and sink, because it is an ordinary transform.
 *
 * Output columns: `window_start`, `window_end`, the `group_by` columns, then the aggregations.
 *
 * Config:
 * {{{
 *   { "type": "window",
 *     "event_time_column": "event_time",
 *     "event_time_expr": "timestamp_millis(event_ts)",  # optional: creates / replaces event_time_column
 *     "watermark_delay": "10 minutes",                  # omit only after a `watermark` step
 *
 *     "window_type": "tumbling",                        # tumbling | sliding | session
 *     "window_duration": "5 minutes",                   # tumbling, sliding
 *     "slide_duration": "1 minute",                     # sliding
 *     "window_offset": "0 seconds",                     # optional; tumbling, sliding. Windows align to UTC
 *     "gap_duration": "10 minutes",                     # session
 *
 *     "group_by": ["customer_id"],                      # optional: columns or expressions
 *     "aggregations": ["count(*) as order_count", "sum(amount) as total_amount"] }
 * }}}
 *
 * Rows later than the watermark are dropped by Spark; rows with a NULL event time are dropped too.
 */
class WindowTransform(
                       val eventTimeColumn: String,
                       val watermarkDelay: Option[String],
                       val spec: WindowSpec,
                       val groupBy: Seq[String],
                       val aggregations: Seq[String],
                       val eventTimeExpr: Option[String] = None
                     ) extends StreamingTransform {
  require(aggregations.nonEmpty && aggregations.forall(_.trim.nonEmpty),
    "A window needs 'aggregations', for example [\"count(*) as row_count\"]")
  require(groupBy.forall(_.trim.nonEmpty), "group_by entries must not be blank")

  private val watermark = watermarkDelay.map(new WatermarkTransform(eventTimeColumn, _, eventTimeExpr))

  override def key: String = WindowTransform.KEY

  override def transform(dataFrame: DataFrame): DataFrame = {
    val df = watermark match {
      case Some(w) => w.transform(dataFrame)
      case None =>
        // Replacing the column here would discard the watermark set on it by the earlier step.
        require(eventTimeExpr.isEmpty, "event_time_expr needs watermark_delay in the same window step")
        val prepared = EventTime.prepare(dataFrame, eventTimeColumn, None)
        require(!prepared.isStreaming || EventTime.hasWatermark(prepared, eventTimeColumn),
          s"A window on a stream needs watermark_delay (or an earlier 'watermark' step on '$eventTimeColumn'); " +
            "without it windows never close and state grows forever")
        prepared
    }

    val keys = spec.column(col(s"`$eventTimeColumn`")).as(WindowTransform.WindowColumn) +: groupBy.map(expr)
    val aggregated = df.groupBy(keys: _*).agg(expr(aggregations.head), aggregations.tail.map(expr): _*)
    val bounds = Seq("start", "end").map(b => col(s"${WindowTransform.WindowColumn}.$b").as(s"window_$b"))
    val rest = aggregated.columns.filterNot(_ == WindowTransform.WindowColumn).map(c => col(s"`$c`"))
    aggregated.select(bounds ++ rest: _*)
  }
}

object WindowTransform {
  val KEY = "window"
  private val WindowColumn = "__window"

  val logger: Logger = LoggerFactory.getLogger(this.getClass)

  def apply(config: Config): WindowTransform = {
    def strings(path: String): Seq[String] =
      if (config.hasPath(path)) config.getStringList(path).asScala.toList else Nil

    new WindowTransform(
      config.getString("event_time_column"),
      config.getStringOpt("watermark_delay"),
      windowSpec(config),
      strings("group_by"),
      strings("aggregations"),
      config.getStringOpt("event_time_expr"))
  }

  private def windowType(config: Config): String = config.getString("window_type").trim.toLowerCase

  private[transformers] def windowSpec(config: Config): WindowSpec = {
    val kind = windowType(config)

    def duration(setting: String): String = {
      val value = config.getStringOpt(setting).getOrElse(
        throw new IllegalArgumentException(s"A $kind window needs '$setting'"))
      EventTime.micros(value, setting)
      value
    }

    // Unknown keys are otherwise ignored, which would silently give a different window than intended.
    def reject(settings: String*): Unit = settings.filter(config.hasPath).foreach { s =>
      throw new IllegalArgumentException(s"'$s' does not apply to a $kind window")
    }

    def offset: String = {
      val value = config.getStringOpt("window_offset").getOrElse("0 seconds")
      EventTime.micros(value, "window_offset", allowZero = true)
      value
    }

    kind match {
      case "tumbling" =>
        reject("slide_duration", "gap_duration")
        val size = duration("window_duration")
        FixedWindow(size, size, offset)
      case "sliding" =>
        reject("gap_duration")
        val (size, slide) = (duration("window_duration"), duration("slide_duration"))
        require(EventTime.micros(slide, "slide_duration") <= EventTime.micros(size, "window_duration"),
          s"slide_duration '$slide' must not be longer than window_duration '$size'; rows between windows would be lost")
        FixedWindow(size, slide, offset)
      case "session" =>
        reject("window_duration", "slide_duration", "window_offset")
        SessionWindow(duration("gap_duration"))
      case other =>
        throw new IllegalArgumentException(s"Unknown window_type '$other'; expected tumbling, sliding or session")
    }
  }

  /**
   * Checks the settings outside the `transform` block that would lose or duplicate windowed results.
   * Runs before the source is created, because creating it can already archive the checkpoint.
   */
  def validatePipeline(transform: Config, source: Config, target: Config): Unit = {
    val steps = flatten(transform)
    val windows = steps.filter(typeOf(_) == KEY)

    if (windows.nonEmpty || steps.exists(typeOf(_) == WatermarkTransform.KEY)) {
      require(!target.getStringOpt("auto_offset_toggle").exists(_.trim.equalsIgnoreCase("true")),
        "auto_offset_toggle must be \"false\" with a watermark or window transform: it replaces the checkpoint, " +
          "which also holds the rows of windows that are still open")
    }

    if (windows.nonEmpty) {
      require(!source.getStringOpt("json_schema_inference_type").exists(_.equalsIgnoreCase("infer_schema_dynamically")),
        "json_schema_inference_type 'infer_schema_dynamically' cannot be used with a window transform; " +
          "parse the message with from_json or infer_as_struct instead")

      val upsert = target.getString("sink_type").equalsIgnoreCase("delta") &&
        target.getStringOpt("write_operation_type").contains("upsert")
      if (upsert) {
        val mergeKeys = target.getListOpt("mergeMatchFields").getOrElse(Nil).map(_.trim.toLowerCase)
        require(mergeKeys.contains("window_start"),
          "mergeMatchFields must include window_start (and every group_by column) when upserting windows; " +
            "otherwise each window overwrites the previous one")
        // A late row can extend or join sessions, which changes window_start and would leave stale rows behind.
        require(!windows.exists(windowType(_) == "session") ||
          target.getStringOpt("output_mode").exists(_.trim.equalsIgnoreCase("append")),
          "Upserting session windows needs target.output_mode \"append\", which writes each session once, when it closes")
      }
    }
  }

  private def typeOf(step: Config): String = step.getString("type").trim.toLowerCase

  private def flatten(transform: Config): Seq[Config] =
    if (typeOf(transform) == ChainTransform.KEY) transform.getConfigList("chain").asScala.toList.flatMap(flatten)
    else Seq(transform)
}
