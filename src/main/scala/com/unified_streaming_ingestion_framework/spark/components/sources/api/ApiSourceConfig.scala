package com.unified_streaming_ingestion_framework.spark.components.sources.api

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil
import com.unified_streaming_ingestion_framework.spark.components.sources.S3StreamSource
import org.apache.spark.sql.types.StructType

import java.net.URI
import scala.collection.JavaConverters._

/** Loads only records changed since the last completed load. `param` is sent with the high-water mark minus `lookbackMs`. */
case class IncrementalConfig(field: String, param: String, initialValue: String, numeric: Boolean, paramFormat: String, lookbackMs: Long)

case class RateLimitConfig(requestsPerSecond: Double, burst: Int, maxRequestsPerRun: Option[Int],
                           remainingHeader: String, resetHeader: String)

case class RetryConfig(maxAttempts: Int, initialDelayMs: Long, maxDelayMs: Long, maxWaitMs: Long, retryStatuses: Set[Int])

/** @param maxPercent the job fails when more than this share of a batch is quarantined (and at least `minCount` records). */
case class QuarantineConfig(path: String, maxPercent: Double, minCount: Int)

/** Settings of an API source; see [[com.unified_streaming_ingestion_framework.spark.components.sources.ApiStreamSource]]. */
case class ApiSourceConfig(
                            baseUrl: URI,
                            endpoint: String,
                            queryParams: Seq[(String, String)],
                            headers: Seq[(String, String)],
                            recordPath: String,
                            requiredFields: Seq[String],
                            schema: Option[StructType],
                            auth: AuthProvider,
                            paginator: Paginator,
                            maxPages: Long,
                            endOnStatus: Set[Int],
                            incremental: Option[IncrementalConfig],
                            rateLimit: RateLimitConfig,
                            retry: RetryConfig,
                            quarantine: Option[QuarantineConfig],
                            quarantineFailedRequests: Boolean,
                            pollIntervalMs: Long,
                            maxPagesPerBatch: Int,
                            connectTimeoutMs: Int,
                            readTimeoutMs: Int,
                            maxResponseBytes: Long
                          ) {
  /** scheme://host[:port]/base/path + endpoint, without a query string. */
  val url: URI = new URI(baseUrl.toString.stripSuffix("/") + "/" + endpoint.stripPrefix("/"))
}

object ApiSourceConfig {

  private val localHosts = Set("localhost", "127.0.0.1", "[::1]")

  def apply(source: Config, envConfig: Config): ApiSourceConfig = {
    def positive(value: Double, setting: String): Double = { require(value > 0, s"source.$setting must be more than 0"); value }

    val method = source.getStringOpt("method").getOrElse("GET")
    require(method.equalsIgnoreCase("GET"), s"source.method '$method' is not supported yet; only GET is")

    val baseUrl = new URI(source.getString("base_url").trim)
    require(baseUrl.getHost != null && Set("http", "https").contains(baseUrl.getScheme) && baseUrl.getQuery == null,
      "source.base_url must be an http(s) URL without a query string, for example https://api.example.com")

    val auth = AuthProvider(section(source, "auth"), envConfig)
    require(baseUrl.getScheme == "https" || auth.secrets.isEmpty || localHosts.contains(baseUrl.getHost),
      "source.base_url must use https when auth is set, so credentials are not sent in clear text")

    val pagination = section(source, "pagination")
    val paginator = Paginator(pagination)
    val limits = section(source, "rate_limit")
    require(!limits.hasPath("max_concurrency"), "rate_limit.max_concurrency is not supported yet; pages are requested one at a time")
    val rate = positive(limits.getStringOpt("requests_per_second").getOrElse("1").toDouble, "rate_limit.requests_per_second")
    val retry = section(source, "retry")

    val quarantine = source.getConfigOption("quarantine").map(q => QuarantineConfig(
      q.getString("path").stripSuffix("/"),
      q.getStringOpt("max_percent").getOrElse("10").toDouble,
      q.getStringOpt("min_count").getOrElse("10").toInt))

    val onFailure = source.getStringOpt("on_request_failure").getOrElse("fail").trim.toLowerCase
    require(Set("fail", "quarantine").contains(onFailure), s"source.on_request_failure '$onFailure' must be fail or quarantine")
    if (onFailure == "quarantine") {
      require(quarantine.isDefined, "source.on_request_failure \"quarantine\" needs source.quarantine.path")
      require(paginator.canSkip,
        "source.on_request_failure \"quarantine\" needs page pagination, or offset pagination with page_size. " +
          "With other styles the next page is only known from the failed response, so skipping it would lose everything after it")
    }

    val incremental = source.getConfigOption("incremental").map { i =>
      val kind = i.getStringOpt("type").getOrElse("timestamp").trim.toLowerCase
      require(Set("timestamp", "number").contains(kind), s"incremental.type '$kind' must be timestamp or number")
      val format = i.getStringOpt("param_format").getOrElse("iso").trim.toLowerCase
      require(HighWater.formats.contains(format), s"incremental.param_format '$format' must be one of ${HighWater.formats.mkString(", ")}")
      require(kind == "timestamp" || !i.hasPath("lookback"), "incremental.lookback only applies to type timestamp")
      val config = IncrementalConfig(pointer(i.getString("field"), "incremental.field"), i.getString("param"),
        i.getString("initial_value"), kind == "number", format, duration(i, "lookback", 0))
      HighWater.parse(config.initialValue, config.numeric).getOrElse(
        throw new IllegalArgumentException(s"incremental.initial_value '${config.initialValue}' is not a valid $kind"))
      config
    }

    ApiSourceConfig(
      baseUrl = baseUrl,
      endpoint = source.getString("endpoint").trim,
      queryParams = pairs(source, "query_params"),
      headers = pairs(source, "headers"),
      recordPath = pointer(source.getStringOpt("record_path").getOrElse(""), "record_path"),
      requiredFields = source.getListOpt("required_fields").getOrElse(Nil).map(pointer(_, "required_fields")),
      schema = source.getStringOpt("schema").map(_.trim).filter(_.nonEmpty).map(S3StreamSource.parseSchema),
      auth = auth,
      paginator = paginator,
      maxPages = pagination.getStringOpt("max_pages").getOrElse("100000").toLong,
      endOnStatus = pagination.getListOpt("end_on_status").getOrElse(Nil).map(_.trim.toInt).toSet,
      incremental = incremental,
      rateLimit = RateLimitConfig(rate,
        positive(limits.getStringOpt("burst").getOrElse("1").toDouble, "rate_limit.burst").toInt,
        limits.getStringOpt("max_requests_per_run").map(v => positive(v.toDouble, "rate_limit.max_requests_per_run").toInt),
        limits.getStringOpt("remaining_header").getOrElse("X-RateLimit-Remaining"),
        limits.getStringOpt("reset_header").getOrElse("X-RateLimit-Reset")),
      retry = RetryConfig(
        positive(retry.getStringOpt("max_attempts").getOrElse("6").toDouble, "retry.max_attempts").toInt,
        duration(retry, "initial_delay", 1000), duration(retry, "max_delay", 120000), duration(retry, "max_wait", 300000),
        retry.getListOpt("retry_on_status").map(_.map(_.trim.toInt).toSet).getOrElse(Set(408, 425, 500, 502, 503, 504))),
      quarantine = quarantine,
      quarantineFailedRequests = onFailure == "quarantine",
      pollIntervalMs = duration(source, "poll_interval", 300000),
      maxPagesPerBatch = positive(source.getStringOpt("max_pages_per_batch").getOrElse("100").toDouble, "max_pages_per_batch").toInt,
      connectTimeoutMs = duration(source, "connect_timeout", 10000).toInt,
      readTimeoutMs = duration(source, "read_timeout", 60000).toInt,
      maxResponseBytes = source.getStringOpt("max_response_mb").getOrElse("64").toLong * 1024 * 1024
    )
  }

  private def section(config: Config, path: String): Config =
    config.getConfigOption(path).getOrElse(com.typesafe.config.ConfigFactory.empty())

  /** "30 seconds", "5 minutes", "1 hour"; a bare number is milliseconds. */
  private[api] def duration(config: Config, path: String, default: Long): Long =
    if (config.hasPath(path)) config.getDuration(path).toMillis else default

  /** A JSON Pointer: "" (the whole document) or "/data/items". */
  private[api] def pointer(value: String, setting: String): String = {
    val v = value.trim
    require(v.isEmpty || v.startsWith("/"), s"$setting '$value' must be a JSON Pointer that starts with '/', for example /data/items")
    if (v == "/") "" else v
  }

  private def pairs(config: Config, path: String): Seq[(String, String)] =
    if (config.hasPath(path)) config.getObject(path).asScala.toSeq.map { case (k, v) => k -> v.unwrapped().toString }.sortBy(_._1)
    else Nil

  private implicit class SectionOps(config: Config) {
    def getConfigOption(path: String): Option[Config] = if (config.hasPath(path)) Some(config.getConfig(path)) else None
  }
}
