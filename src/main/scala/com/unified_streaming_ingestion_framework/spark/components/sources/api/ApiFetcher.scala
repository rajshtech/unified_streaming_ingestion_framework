package com.unified_streaming_ingestion_framework.spark.components.sources.api

import com.fasterxml.jackson.databind.JsonNode
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.catalyst.expressions.JsonToStructs
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructType}
import org.apache.spark.unsafe.types.UTF8String
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.JavaConverters._
import scala.util.Try

/**
 * Loads pages from the API into the staging area, one batch at a time. Runs on the driver, so the rate limit holds
 * for the whole pipeline.
 */
class ApiFetcher(config: ApiSourceConfig, staging: ApiStaging, conf: Configuration, metrics: ApiMetrics,
                 clock: () => Long = () => System.currentTimeMillis()) extends AutoCloseable {
  private val logger: Logger = LoggerFactory.getLogger(this.getClass)
  private val client = new ApiClient(config, metrics)
  private val quarantine = config.quarantine.map(q => new QuarantineWriter(q.path, conf))
  private val validator = config.schema.map(new RecordValidator(_))

  private val MaxFailedInARow = 3

  // Kept in memory only: after a restart the API is simply polled at once.
  private var runOnce = false
  private var sweepFinished = false
  private var waitUntil = 0L
  private var requestsAtStart = 0L

  /** trigger_once: finish the current sweep, then stop. */
  def prepareRunOnce(): Unit = { runOnce = true; sweepFinished = false }

  /** Stages the next batch and returns its offset, or returns `start` when there is nothing to load now. */
  def next(start: ApiOffset): ApiOffset = {
    val now = clock()
    if ((runOnce && (sweepFinished || waitUntil > 0)) || now < waitUntil) return start
    if (waitUntil > 0 || !start.inSweep) requestsAtStart = metrics.requests.get
    waitUntil = 0

    val batch = start.batch + 1
    val writer = staging.begin(batch)
    val bad = quarantine.map(_.begin(f"${start.id}-$batch%08d"))
    try {
      val (end, records, quarantined) = loadPages(start.copy(batch = batch, inSweep = true), writer, bad)
      checkQuarantine(records, quarantined)
      bad.foreach(_.close())
      // An empty poll that changes nothing must not create a batch.
      if (records == 0 && end.copy(batch = start.batch) == start) { writer.abort(); start }
      else {
        writer.commit()
        logger.info(s"API batch $batch: $records record(s), $quarantined quarantined" +
          (if (end.inSweep) s", ${end.pages} page(s) of this load read so far" else ", load complete") + s"; totals ${metrics.toMap.mkString(", ")}")
        end
      }
    } catch {
      case e: Throwable =>
        Try(bad.foreach(_.close()))
        Try(writer.abort())
        throw e
    }
  }

  private def loadPages(from: ApiOffset, writer: ApiStaging#Writer, bad: Option[QuarantineWriter#Batch]): (ApiOffset, Long, Long) = {
    var at = from
    var records, quarantined = 0L
    var pages, failedInARow = 0
    val since = config.incremental.map(i => i.param -> HighWater.param(from.highWater, i)).toSeq

    def reject(reason: String, detail: String, payload: String, url: String, index: Option[Int], status: Option[Int], attempts: Int): Unit = {
      val out = bad.getOrElse(throw new IllegalStateException(
        s"Bad record from the API ($reason: $detail) and no source.quarantine.path is set. Set it to continue past bad records. " +
          s"Record: ${client.redact(payload.take(300))}"))
      out.write(reason, client.redact(detail), client.redact(payload), url, at.pages + 1, index, status, attempts)
    }

    while (at.inSweep && pages < config.maxPagesPerBatch && !budgetUsed) {
      if (at.pages >= config.maxPages) throw new IllegalStateException(
        s"The API returned more than ${config.maxPages} pages in one load. Raise pagination.max_pages, or check that paging ends")

      val request = config.paginator.request(at.position)
      val outcome = try Some(client.get(request, since)) catch {
        case e: ApiPausedException =>
          logger.warn(s"${e.getMessage}. Saving the position; loading continues " + (if (runOnce) "in the next run" else "after that"))
          waitUntil = clock() + e.waitMs
          return (at, records, quarantined)
        case e: ApiRequestException if config.quarantineFailedRequests && e.skippable =>
          failedInARow += 1
          if (failedInARow >= MaxFailedInARow) throw e
          logger.warn(s"Quarantining a failed request: ${e.getMessage}")
          reject("request_failed", e.getMessage, e.body, e.url, None, e.status, e.attempts)
          metrics.failedRequests.incrementAndGet()
          None
      }
      val following = outcome match {
        case None => config.paginator.skip(at.position)
        case Some(response) if response.end => None
        case Some(response) =>
          failedInARow = 0
          val items = extract(response.body)
          val fetchedAt = clock()
          items.zipWithIndex.foreach { case (item, index) =>
            val text = maskSecrets(item.toString)
            problem(item, text) match {
              case Some((reason, detail)) =>
                reject(reason, detail, text, client.redactUrl(config.url.toString), Some(index), Some(response.status), 1)
                quarantined += 1
                metrics.quarantined.incrementAndGet()
              case None =>
                writer.write(StagedRecord(text, at.pages + 1, index, fetchedAt))
                records += 1
                metrics.records.incrementAndGet()
                // A wrong date in the future must not make later loads skip everything up to that date.
                config.incremental.foreach(i => HighWater.of(item, i).filter(v => i.numeric || v <= fetchedAt)
                  .foreach(v => at = at.copy(maxSeen = Some(at.maxSeen.fold(v)(_ max v)))))
            }
          }
          config.paginator.next(at.position, response.body, response.linkNext, items.size)
            .map(p => if (config.paginator.positionIsUrl) client.withoutSecrets(p) else p)
      }
      if (following.isDefined && following == at.position) throw new IllegalStateException(
        s"The API returned the same next page twice (${client.redactUrl(following.get)}); stopping instead of looping")

      pages += 1
      at = at.copy(position = following, pages = at.pages + 1, inSweep = following.isDefined)
    }

    if (!at.inSweep) {
      sweepFinished = true
      waitUntil = if (runOnce) 0 else clock() + config.pollIntervalMs
      val highWater = (at.highWater ++ at.maxSeen).reduceOption(_ max _)
      at = at.copy(position = None, pages = 0, highWater = highWater, maxSeen = None)
    } else if (budgetUsed) {
      logger.info(s"max_requests_per_run (${config.rateLimit.maxRequestsPerRun.get}) reached at page ${at.pages}; the next run continues from here")
      waitUntil = clock() + config.pollIntervalMs
    }
    (at, records, quarantined)
  }

  private def budgetUsed: Boolean = config.rateLimit.maxRequestsPerRun.exists(metrics.requests.get - requestsAtStart >= _)

  private def extract(body: JsonNode): Seq[JsonNode] = {
    val node = if (config.recordPath.isEmpty) body else body.at(config.recordPath)
    if (node.isMissingNode && !body.isNull) throw new IllegalStateException(
      s"record_path '${config.recordPath}' is not in the response. Its top-level fields are: " +
        s"${body.fieldNames().asScala.take(20).mkString(", ")}")
    if (node.isArray) node.elements().asScala.toList
    else if (node.isNull || node.isMissingNode) Nil
    else List(node)
  }

  /** Why a record must be quarantined, if so. */
  private def problem(item: JsonNode, text: String): Option[(String, String)] = {
    val missing = config.requiredFields.filter { field => val n = item.at(field); n.isMissingNode || n.isNull }
    if (!item.isObject && (config.schema.isDefined || config.requiredFields.nonEmpty)) Some("not_an_object" -> s"Expected a JSON object, got ${item.getNodeType}")
    else if (missing.nonEmpty) Some("missing_field" -> s"Missing required field(s): ${missing.mkString(", ")}")
    else validator.flatMap(_.error(text)).map("schema_mismatch" -> _)
  }

  /** Some APIs put the caller's key into links inside each record. Short values are left alone: they could be real data. */
  private def maskSecrets(text: String): String =
    config.auth.secrets.filter(_.length >= 8).foldLeft(text)((t, secret) => t.replace(secret, "***"))

  private def checkQuarantine(good: Long, bad: Long): Unit = config.quarantine.foreach { q =>
    val percent = if (bad == 0) 0.0 else bad * 100.0 / (good + bad)
    if (bad >= q.minCount && percent > q.maxPercent) throw new IllegalStateException(
      f"$bad of ${good + bad} records ($percent%.1f%%) failed validation, more than quarantine.max_percent (${q.maxPercent}%.1f%%). " +
        s"The API's format may have changed. The bad records are in ${q.path}; the position was not moved")
  }

  override def close(): Unit = client.close()
}

/** Checks a record against the schema with the same parser from_json uses, so what passes here also parses there. */
private[api] class RecordValidator(schema: StructType) {
  private val parser = JsonToStructs(schema, Map("mode" -> "FAILFAST"), Literal.create(null, StringType), Some(SQLConf.get.sessionLocalTimeZone))

  def error(record: String): Option[String] =
    try { parser.nullSafeEval(UTF8String.fromString(record)); None }
    catch {
      case e: Exception =>
        val root = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toList.last
        Some(Option(root.getMessage).getOrElse(root.toString).split("\n").head.take(500))
    }
}
