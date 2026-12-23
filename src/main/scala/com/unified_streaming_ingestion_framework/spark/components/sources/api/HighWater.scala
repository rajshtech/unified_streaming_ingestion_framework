package com.unified_streaming_ingestion_framework.spark.components.sources.api

import com.fasterxml.jackson.databind.JsonNode

import java.time.{Instant, LocalDate, LocalDateTime, OffsetDateTime, ZoneOffset}
import scala.util.Try

/** The largest `incremental.field` value loaded so far: a plain number, or epoch milliseconds for timestamps. */
object HighWater {
  val formats: Seq[String] = Seq("iso", "date", "epoch_seconds", "epoch_millis")

  /** Timestamps may be ISO-8601 (UTC when no zone is given), a date, or epoch seconds / milliseconds. */
  def parse(text: String, numeric: Boolean): Option[BigDecimal] = {
    val value = text.trim
    val number = Try(BigDecimal(value)).toOption
    if (numeric) number
    else number.map(n => if (n.abs < 100000000000L) n * 1000 else n).map(_.setScale(0, BigDecimal.RoundingMode.DOWN))
      .orElse(instant(value).map(i => BigDecimal(i.toEpochMilli)))
  }

  def of(record: JsonNode, config: IncrementalConfig): Option[BigDecimal] = {
    val node = record.at(config.field)
    if (node.isMissingNode || node.isNull || node.isContainerNode) None else parse(node.asText(), config.numeric)
  }

  /** The query parameter value: the high-water mark minus the lookback, but never before `initial_value`. */
  def param(highWater: Option[BigDecimal], config: IncrementalConfig): String = {
    val initial = parse(config.initialValue, config.numeric).get
    val from = highWater.map(h => (h - config.lookbackMs).max(initial)).getOrElse(initial)
    if (config.numeric) from.bigDecimal.toPlainString
    else {
      val at = Instant.ofEpochMilli(from.toLong)
      config.paramFormat match {
        // Whole seconds, rounded down: many APIs reject fractions, and an earlier start only re-reads a little.
        case "iso" => Instant.ofEpochSecond(at.getEpochSecond).toString
        case "date" => at.atZone(ZoneOffset.UTC).toLocalDate.toString
        case "epoch_seconds" => at.getEpochSecond.toString
        case "epoch_millis" => at.toEpochMilli.toString
      }
    }
  }

  private def instant(value: String): Option[Instant] =
    Try(OffsetDateTime.parse(value).toInstant)
      .orElse(Try(LocalDateTime.parse(value.replace(' ', 'T')).toInstant(ZoneOffset.UTC)))
      .orElse(Try(LocalDate.parse(value).atStartOfDay(ZoneOffset.UTC).toInstant)).toOption
}
