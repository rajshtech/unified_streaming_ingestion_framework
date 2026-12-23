package com.unified_streaming_ingestion_framework.spark.components.sources.api

import org.apache.spark.sql.connector.read.streaming.Offset

/**
 * Progress of an API source, kept in Spark's checkpoint. A "sweep" is one walk through all pages.
 *
 * @param id        identifies this checkpoint in quarantine file names, so a new checkpoint does not overwrite old files.
 * @param batch     number of the last staged batch.
 * @param inSweep   true between the first and the last page of a sweep.
 * @param position  where the next page starts (see [[Paginator]]); None is the first page.
 * @param pages     pages read in this sweep.
 * @param highWater largest incremental value of the completed sweeps; used for the whole of the next sweep.
 * @param maxSeen   largest incremental value seen in this sweep.
 */
case class ApiOffset(id: String, batch: Long, inSweep: Boolean = false, position: Option[String] = None, pages: Long = 0,
                     highWater: Option[BigDecimal] = None, maxSeen: Option[BigDecimal] = None) extends Offset {
  override def json(): String = {
    val node = ApiClient.json.createObjectNode()
    node.put("id", id).put("batch", batch).put("inSweep", inSweep).put("pages", pages)
    position.foreach(node.put("position", _))
    highWater.foreach(v => node.put("highWater", v.bigDecimal.toPlainString))
    maxSeen.foreach(v => node.put("maxSeen", v.bigDecimal.toPlainString))
    node.toString
  }
}

object ApiOffset {
  def fromJson(json: String): ApiOffset = {
    val node = ApiClient.json.readTree(json)
    def text(field: String): Option[String] = Option(node.get(field)).filterNot(_.isNull).map(_.asText())
    ApiOffset(node.get("id").asText(), node.get("batch").asLong(), node.get("inSweep").asBoolean(), text("position"),
      node.get("pages").asLong(), text("highWater").map(BigDecimal(_)), text("maxSeen").map(BigDecimal(_)))
  }
}
