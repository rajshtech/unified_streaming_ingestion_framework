package com.unified_streaming_ingestion_framework.spark.components.listeners

import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener._
import org.slf4j.{Logger, LoggerFactory}

import java.util.concurrent.atomic.AtomicLong

/**
 * Logs a warning when Spark drops rows that arrived later than the watermark; Spark itself drops them silently.
 * Spark counts them after partial aggregation, so one counted row can stand for several input rows.
 */
class LateDataListener extends StreamingQueryListener {
  private val logger: Logger = LoggerFactory.getLogger(this.getClass)
  private val dropped = new AtomicLong()

  /** Rows dropped since the application started. */
  def totalDropped: Long = dropped.get()

  override def onQueryStarted(event: QueryStartedEvent): Unit = {}

  override def onQueryProgress(event: QueryProgressEvent): Unit = {
    val late = event.progress.stateOperators.map(_.numRowsDroppedByWatermark).sum
    if (late > 0) {
      val total = dropped.addAndGet(late)
      logger.warn(s"Batch ${event.progress.batchId}: dropped at least $late row(s) older than the watermark " +
        s"${event.progress.eventTime.get("watermark")} ($total since start). Raise watermark_delay to keep them")
    }
  }

  override def onQueryTerminated(event: QueryTerminatedEvent): Unit = {}
}
