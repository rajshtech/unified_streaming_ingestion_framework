package com.unified_streaming_ingestion_framework.spark.components.sources.api

import com.fasterxml.jackson.databind.node.{JsonNodeFactory, MissingNode}
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import org.apache.http.HttpResponse
import org.apache.http.client.config.{CookieSpecs, RequestConfig}
import org.apache.http.client.entity.UrlEncodedFormEntity
import org.apache.http.client.methods.{HttpGet, HttpPost, HttpUriRequest}
import org.apache.http.client.utils.{URIBuilder, URLEncodedUtils}
import org.apache.http.impl.client.{CloseableHttpClient, HttpClients}
import org.apache.http.message.BasicNameValuePair
import org.slf4j.{Logger, LoggerFactory}

import java.io.{ByteArrayOutputStream, IOException, InterruptedIOException}
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZonedDateTime}
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicLong
import scala.collection.JavaConverters._
import scala.util.Try

/** @param end true if the API used a status in `pagination.end_on_status` to say there are no more pages. */
case class ApiResponse(status: Int, body: JsonNode, linkNext: Option[String], end: Boolean)

/**
 * A request that failed for good. The message and URL hold no secrets.
 * @param skippable false for login and throttling failures, which would hit every later page too.
 */
class ApiRequestException(message: String, val url: String, val status: Option[Int], val attempts: Int,
                          val skippable: Boolean, val body: String, cause: Throwable = null) extends IOException(message, cause)

/** The API asks for a longer pause than `retry.max_wait`; the source saves its position and continues later. */
class ApiPausedException(val waitMs: Long) extends IOException(s"The API asked to wait ${waitMs / 1000} seconds")

/** Totals since the application started, reported in Spark's query progress and the log. */
class ApiMetrics {
  val requests, retries, throttled, throttledMs, records, quarantined, failedRequests = new AtomicLong()
  def toMap: Map[String, Long] = Map("requests" -> requests.get, "retries" -> retries.get, "throttled" -> throttled.get,
    "throttledMs" -> throttledMs.get, "records" -> records.get, "quarantinedRecords" -> quarantined.get,
    "quarantinedRequests" -> failedRequests.get)
}

/** Token bucket. After a 429 the rate halves (to no less than a tenth), then recovers by 5% per successful request. */
class RateLimiter(perSecond: Double, burst: Int, now: () => Long = () => System.nanoTime(), sleep: Long => Unit = Thread.sleep(_)) {
  private var tokens = burst.toDouble
  private var last = now()
  private var factor = 1.0

  def currentRate: Double = synchronized(perSecond * factor)

  def acquire(): Unit = synchronized {
    refill()
    if (tokens < 1) {
      sleep(math.ceil((1 - tokens) / (perSecond * factor) * 1000).toLong)
      refill()
    }
    tokens -= 1
  }

  def slowDown(): Unit = synchronized { factor = math.max(0.1, factor / 2); tokens = math.min(tokens, 0) }
  def speedUp(): Unit = synchronized { factor = math.min(1.0, factor + 0.05) }

  private def refill(): Unit = {
    val at = now()
    tokens = math.min(burst, tokens + (at - last) / 1e9 * perSecond * factor)
    last = at
  }
}

/** Sends GET requests with login, rate limit, retries and throttling. Used from the driver only. */
class ApiClient(config: ApiSourceConfig, val metrics: ApiMetrics) extends TokenHttp with AutoCloseable {
  private val logger: Logger = LoggerFactory.getLogger(this.getClass)
  private val limiter = new RateLimiter(config.rateLimit.requestsPerSecond, config.rateLimit.burst)

  /** Epoch milliseconds before which the API's own headers say no request will be accepted. */
  @volatile private var quotaResetAt = 0L

  // Redirects are followed by hand, and only on the same host: HttpClient would send the login to the new host.
  private val http: CloseableHttpClient = HttpClients.custom()
    .disableRedirectHandling().disableAutomaticRetries().disableAuthCaching()
    .setUserAgent("spark-api-source")
    .setDefaultRequestConfig(RequestConfig.custom().setCookieSpec(CookieSpecs.IGNORE_COOKIES)
      .setConnectTimeout(config.connectTimeoutMs).setConnectionRequestTimeout(config.connectTimeoutMs)
      .setSocketTimeout(config.readTimeoutMs).build())
    .useSystemProperties().build()

  /** Requests one page, retrying as configured. */
  def get(page: PageRequest, params: Seq[(String, String)]): ApiResponse = {
    val target = page.url match {
      case Some(url) => sameHost(url, config.url)
      case None => withParams(config.url, config.queryParams ++ params ++ page.params)
    }
    var attempt = 0
    var refreshed = false
    while (true) {
      attempt += 1
      waitForQuota()
      limiter.acquire()
      val failure: Failure = try {
        if (attempt > 1) metrics.retries.incrementAndGet()
        metrics.requests.incrementAndGet()
        send(target) match {
          case Right(response) => limiter.speedUp(); return response
          case Left(f) => f
        }
      } catch {
        case e: InterruptedIOException if Thread.currentThread().isInterrupted => throw e
        case e: ApiRequestException => throw e
        case e: IOException => Failure(None, s"${e.getClass.getSimpleName}: ${e.getMessage}", "", retry = true)
      }
      if (Thread.interrupted()) throw new InterruptedException("The API source was stopped")

      if (failure.status.contains(401) && !refreshed && config.auth.refresh()) {
        refreshed = true
        attempt -= 1
        logger.info("The API returned 401; requesting a new token")
      } else {
        if (failure.throttled) { metrics.throttled.incrementAndGet(); limiter.slowDown() }
        if (!failure.retry || attempt >= config.retry.maxAttempts) throw giveUp(target, failure, attempt)
        val wait = failure.waitMs.getOrElse(backoff(attempt))
        if (wait > config.retry.maxWaitMs) throw new ApiPausedException(wait)
        logger.warn(s"API request failed (attempt $attempt of ${config.retry.maxAttempts}), next try in $wait ms: " +
          s"${redact(failure.reason)} - ${redactUrl(target.toString)}")
        if (failure.throttled) metrics.throttledMs.addAndGet(wait)
        Thread.sleep(wait)
      }
    }
    throw new IllegalStateException("unreachable")
  }

  private case class Failure(status: Option[Int], reason: String, body: String, retry: Boolean,
                             throttled: Boolean = false, waitMs: Option[Long] = None)

  private def send(target: URI): Either[Failure, ApiResponse] = {
    val login = config.auth.credentials(this)
    var uri = withParams(target, login.params)
    var redirects = 0
    while (true) {
      val request = new HttpGet(uri)
      request.setHeader("Accept", "application/json")
      (config.headers ++ login.headers).foreach { case (k, v) => request.setHeader(k, v) }
      val result: Either[URI, Either[Failure, ApiResponse]] = execute(request) { (response, bytes) =>
        val status = response.getStatusLine.getStatusCode
        val location = header(response, "Location")
        if (Set(301, 302, 303, 307, 308).contains(status) && location.isDefined) Left(sameHost(location.get, uri))
        else Right(interpret(status, response, bytes))
      }
      result match {
        case Right(done) => return done
        case Left(next) =>
          redirects += 1
          if (redirects > 5) return Left(Failure(None, "Too many redirects", "", retry = false))
          uri = withParams(next, login.params)
      }
    }
    throw new IllegalStateException("unreachable")
  }

  private def interpret(status: Int, response: HttpResponse, bytes: Array[Byte]): Either[Failure, ApiResponse] = {
    val quotaWait = readQuota(response)
    def text = new String(bytes, 0, math.min(bytes.length, 100000), UTF_8)
    if (config.endOnStatus.contains(status)) Right(ApiResponse(status, MissingNode.getInstance(), None, end = true))
    else if (status == 204 || (status / 100 == 2 && bytes.forall(b => b == ' ' || b == '\n' || b == '\r')))
      Right(ApiResponse(status, JsonNodeFactory.instance.nullNode(), None, end = false))
    else if (status / 100 == 2)
      // A 200 with an HTML error page or a cut-off body is usually temporary, so it is retried.
      Try(ApiClient.json.readTree(bytes)).toOption.filter(_ != null).map(body =>
        Right(ApiResponse(status, body, nextLink(response), end = false)))
        .getOrElse(Left(Failure(Some(status), "The response is not valid JSON", text, retry = true)))
    else {
      val retryAfter = header(response, "Retry-After").flatMap(ApiClient.retryAfterMs(_, System.currentTimeMillis()))
      // Some APIs (GitHub) answer 403 instead of 429 when the quota is used up.
      val throttled = status == 429 || (status == 403 && (retryAfter.isDefined || quotaWait.isDefined))
      Left(Failure(Some(status), s"HTTP $status", text, retry = throttled || config.retry.retryStatuses.contains(status),
        throttled, if (throttled || status == 503) retryAfter.orElse(quotaWait) else None))
    }
  }

  private def giveUp(target: URI, f: Failure, attempts: Int): ApiRequestException = {
    val url = redactUrl(target.toString)
    val hint = f.status match {
      case Some(401) | Some(403) if !f.throttled => " Check source.auth and the secrets it names."
      case _ => ""
    }
    new ApiRequestException(s"API request failed after $attempts attempt(s): ${redact(f.reason)} - $url.$hint " +
      s"Response: ${redact(f.body.take(300))}", url, f.status, attempts,
      skippable = !f.throttled && !f.status.exists(s => s == 401 || s == 403), redact(f.body))
  }

  /** Exponential backoff with jitter: half fixed, half random, so many clients do not retry together. */
  private def backoff(attempt: Int): Long = {
    val delay = math.min(config.retry.maxDelayMs.toDouble, config.retry.initialDelayMs * math.pow(2, attempt - 1)).toLong
    delay / 2 + ThreadLocalRandom.current().nextLong(delay / 2 + 1)
  }

  /** Remembers when the quota resets if the API says none is left; returns the wait in milliseconds. */
  private def readQuota(response: HttpResponse): Option[Long] = {
    val remaining = header(response, config.rateLimit.remainingHeader).flatMap(v => Try(v.trim.toDouble).toOption)
    val reset = header(response, config.rateLimit.resetHeader).flatMap(v => Try(v.trim.toDouble.toLong).toOption)
    if (!remaining.exists(_ < 1)) None
    else reset.map { r =>
      // Epoch seconds or milliseconds, or seconds from now.
      val now = System.currentTimeMillis()
      val at = if (r > 100000000000L) r else if (r > 1000000000L) r * 1000 else now + r * 1000
      quotaResetAt = at + 1000
      math.max(0, quotaResetAt - now)
    }
  }

  private def waitForQuota(): Unit = {
    val wait = quotaResetAt - System.currentTimeMillis()
    if (wait > config.retry.maxWaitMs) throw new ApiPausedException(wait)
    if (wait > 0) {
      logger.info(s"The API's request quota is used up; waiting $wait ms")
      metrics.throttledMs.addAndGet(wait)
      Thread.sleep(wait)
    }
  }

  override def postForm(url: String, form: Seq[(String, String)], headers: Seq[(String, String)]): JsonNode = {
    val uri = new URI(url)
    require(uri.getScheme == "https" || Set("localhost", "127.0.0.1").contains(uri.getHost), "auth.token_url must use https")
    val request = new HttpPost(uri)
    headers.foreach { case (k, v) => request.setHeader(k, v) }
    request.setHeader("Accept", "application/json")
    request.setEntity(new UrlEncodedFormEntity(form.map { case (k, v) => new BasicNameValuePair(k, v) }.asJava, UTF_8))
    execute(request) { (response, bytes) =>
      val status = response.getStatusLine.getStatusCode
      if (status / 100 == 2) ApiClient.json.readTree(bytes)
      else if (status == 429 || status >= 500) throw new IOException(s"The token request to $url returned HTTP $status")
      else throw new ApiRequestException(s"The token request to $url returned HTTP $status. Check the client id, secret and scope",
        url, Some(status), 1, skippable = false, "")
    }
  }

  private def execute[T](request: HttpUriRequest)(handle: (HttpResponse, Array[Byte]) => T): T = {
    val response = http.execute(request)
    try {
      val out = new ByteArrayOutputStream()
      Option(response.getEntity).foreach { entity =>
        val in = entity.getContent
        val buffer = new Array[Byte](65536)
        var n = in.read(buffer)
        while (n >= 0) {
          out.write(buffer, 0, n)
          if (out.size() > config.maxResponseBytes) {
            request.abort()
            throw new ApiRequestException(s"The response is larger than max_response_mb " +
              s"(${config.maxResponseBytes / 1024 / 1024}); use a smaller page_size", redactUrl(request.getURI.toString), None, 1, skippable = false, "")
          }
          n = in.read(buffer)
        }
      }
      handle(response, out.toByteArray)
    } finally response.close()
  }

  private def header(response: HttpResponse, name: String): Option[String] = Option(response.getFirstHeader(name)).map(_.getValue)

  private def nextLink(response: HttpResponse): Option[String] =
    response.getHeaders("Link").flatMap(h => ApiClient.nextLink(h.getValue)).headOption

  /** Resolves a URL given by the API, and refuses one that would send the login to another host or over http. */
  private def sameHost(url: String, from: URI): URI = {
    val target = from.resolve(new URI(url.trim))
    def place(u: URI) = (u.getScheme, u.getHost, u.getPort)
    if (place(target) != place(config.baseUrl))
      throw new ApiRequestException(
        s"The API points to ${target.getScheme}://${target.getAuthority}, but base_url is ${config.baseUrl}. It is not followed, " +
          "because that could leak credentials. Set base_url to that address, or use another pagination type",
        redactUrl(target.toString), None, 1, skippable = false, "")
    target
  }

  private def withParams(uri: URI, params: Seq[(String, String)]): URI =
    if (params.isEmpty) uri
    else {
      val builder = new URIBuilder(uri)
      params.foreach { case (k, v) => builder.setParameter(k, v) }
      builder.build()
    }

  /** Removes login parameters, for URLs that are kept in the checkpoint; the login is added again when they are used. */
  def withoutSecrets(url: String): String =
    if (config.auth.secretParams.isEmpty) url
    else Try {
      val uri = new URI(url)
      val kept = URLEncodedUtils.parse(uri, UTF_8).asScala.filterNot(p => config.auth.secretParams.contains(p.getName))
      new URIBuilder(uri).setParameters(kept.asJava).build().toString
    }.getOrElse(url)

  def redactUrl(url: String): String = redact(withoutSecrets(url))

  def redact(text: String): String =
    if (text == null) "" else config.auth.secrets.filter(_.nonEmpty).foldLeft(text)((t, secret) => t.replace(secret, "***"))

  override def close(): Unit = http.close()
}

object ApiClient {
  /** Keeps numbers exactly as sent: no rounding through double. */
  val json: ObjectMapper = new ObjectMapper()
    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true))

  /** Retry-After: seconds, or an HTTP date. */
  def retryAfterMs(value: String, now: Long): Option[Long] =
    Try(math.ceil(value.trim.toDouble * 1000).toLong)
      .orElse(Try(Instant.from(ZonedDateTime.parse(value.trim, DateTimeFormatter.RFC_1123_DATE_TIME)).toEpochMilli - now))
      .toOption.map(math.max(0L, _))

  private val linkPattern = """<([^>]*)>([^<]*)""".r

  /** The rel="next" URL of a Link header. */
  def nextLink(header: String): Option[String] =
    linkPattern.findAllMatchIn(header).find(m => m.group(2).matches("(?i).*;\\s*rel=\"?([^\"]*\\s)?next(\\s[^\"]*)?\"?.*")).map(_.group(1))
}
