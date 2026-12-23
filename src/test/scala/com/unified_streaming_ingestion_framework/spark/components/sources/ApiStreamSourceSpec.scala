package com.unified_streaming_ingestion_framework.spark.components.sources

import com.typesafe.config.{Config, ConfigFactory}
import com.unified_streaming_ingestion_framework.spark.SparkTestSession
import com.unified_streaming_ingestion_framework.spark.components.sinks.{DeltalakeStreamSink, FileStreamSink}
import com.unified_streaming_ingestion_framework.spark.components.sources.api._
import org.apache.spark.sql.Row
import org.apache.spark.sql.streaming.{StreamingQueryException, Trigger}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.JavaConverters._

class ApiStreamSourceSpec extends AnyFunSuite with Matchers with SparkTestSession {

  private val fast = """"rate_limit": { "requests_per_second": "10000", "burst": "100" },
    "retry": { "max_attempts": "4", "initial_delay": "5 milliseconds", "max_delay": "20 milliseconds" }"""

  private val secrets = ConfigFactory.parseString(
    """{ "my_api": { "api_key": "top-secret-key", "username": "ann", "password": "pass-word-1", "token": "bearer-token-1",
      |  "client_id": "cid", "client_secret": "client-secret-1" } }""".stripMargin)

  private def conf(json: String): Config = ConfigFactory.parseString(json)

  private def source(api: MockApi, extra: String, base: String = fast): ApiStreamSource = ApiStreamSource(
    conf(s"""{ "source_type": "api", "base_url": "${api.url}", "endpoint": "/items", $base ${if (extra.isEmpty) "" else ", " + extra} }"""), secrets)

  private def withApi[T](handler: MockRequest => MockResponse)(body: MockApi => T): T = {
    val api = new MockApi(handler)
    try body(api) finally api.close()
  }

  private def ids(from: Int, to: Int): String = (from to to).map(i => s"""{"id":$i}""").mkString("[", ",", "]")

  /** One trigger_once run into a JSON-lines folder; returns nothing, read the result with [[out]]. */
  private def run(s: ApiStreamSource, dir: String): Unit =
    s.read(spark).writeStream.format("parquet").option("checkpointLocation", s"$dir/cp").trigger(Trigger.AvailableNow())
      .start(s"$dir/out").awaitTermination()

  private def out(dir: String): Seq[Row] = spark.read.parquet(s"$dir/out").collect().toSeq
  private def outIds(dir: String): Seq[Int] =
    out(dir).map(r => ApiClient.json.readTree(r.getAs[String]("value")).get("id").asInt()).sorted

  private def failure(body: => Any): String = {
    val e = intercept[StreamingQueryException](body)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" | ")
  }

  private def files(dir: String): Seq[Path] =
    if (!Files.exists(Paths.get(dir))) Nil else {
      val walk = Files.walk(Paths.get(dir))
      try walk.iterator().asScala.filter(p => Files.isRegularFile(p) && !p.getFileName.toString.startsWith(".")).toList finally walk.close()
    }
  private def text(dir: String): String = files(dir).map(p => new String(Files.readAllBytes(p), "UTF-8")).mkString("\n")

  // --- Pagination -------------------------------------------------------------------------------------------------

  /** 7 records, served by position. */
  private def slice(from: Int, size: Int): String = ids(from + 1, math.min(7, from + size))

  private val styles: Seq[(String, String, MockRequest => MockResponse, Int)] = Seq(
    ("page number, until an empty page", """"pagination": { "type": "page", "page_size_param": "per_page", "page_size": "3" }""",
      r => MockResponse(slice((r.params("page").toInt - 1) * 3, r.params("per_page").toInt)), 4),
    ("zero-based page with a page count", """"record_path": "/data", "pagination": { "type": "page", "start_page": "0", "total_pages_path": "/pages" }""",
      r => MockResponse(s"""{"pages":3,"data":${slice(r.params("page").toInt * 3, 3)}}"""), 3),
    ("page number, past the end is a 404", """"pagination": { "type": "page", "end_on_status": ["404"] }""",
      r => if (r.params("page").toInt > 3) MockResponse("{}", 404) else MockResponse(slice((r.params("page").toInt - 1) * 3, 3)), 4),
    ("offset, although the API caps the page size", """"pagination": { "type": "offset", "start_offset": "0", "page_size_param": "limit", "page_size": "100" }""",
      r => MockResponse(slice(r.params("offset").toInt, 2)), 5),
    ("cursor", """"record_path": "/data/items", "pagination": { "type": "cursor", "cursor_path": "/meta/next", "cursor_param": "after" }""",
      r => { val at = r.params.get("after").map(_.stripPrefix("c=/").toInt).getOrElse(0)
        MockResponse(s"""{"data":{"items":${slice(at, 3)}},"meta":{"next":${if (at + 3 < 7) "\"c=/" + (at + 3) + "\"" else "null"}}}""") }, 3),
    ("next URL in the body, relative", """"record_path": "/results", "pagination": { "type": "next_url", "next_url_path": "/next" }""",
      r => { val at = r.params.getOrElse("at", "0").toInt
        MockResponse(s"""{"results":${slice(at, 3)},"next":${if (at + 3 < 7) s""""/items?at=${at + 3}"""" else "null"}}""") }, 3),
    ("Link header", """"pagination": { "type": "link_header" }""",
      r => { val at = r.params.getOrElse("at", "0").toInt
        MockResponse(slice(at, 3), headers = if (at + 3 < 7) Seq("Link" -> s"""</items?at=0>; rel="first", </items?at=${at + 3}>; rel="next"""") else Nil) }, 3)
  )

  styles.foreach { case (name, extra, handler, requests) =>
    test(s"pagination: $name") {
      withApi(handler) { api =>
        val dir = tempPath("api")
        run(source(api, extra), dir)
        outIds(dir) shouldBe (1 to 7)
        api.requests should have size requests
      }
    }
  }

  test("a single object, a null list and an empty body are handled") {
    Seq("""{"id":1}""" -> 1, """{"id":null,"d":null}""" -> 1, "" -> 0).foreach { case (body, expected) =>
      withApi(_ => MockResponse(body)) { api =>
        val dir = tempPath("api"); run(source(api, ""), dir)
        (if (files(s"$dir/out").exists(_.toString.endsWith(".parquet"))) out(dir).size else 0) shouldBe expected
      }
    }
    withApi(_ => MockResponse("""{"items":null}""")) { api => run(source(api, """"record_path": "/items""""), tempPath("api")) }
  }

  test("paging mistakes stop the job instead of losing data or looping") {
    withApi(_ => MockResponse("""{"items":[{"id":1}],"next":"same"}""")) { api =>
      failure(run(source(api, """"record_path": "/items", "pagination": { "type": "cursor", "cursor_path": "/next", "cursor_param": "c" }"""), tempPath("api"))) should include("same next page twice")
    }
    withApi(_ => MockResponse(ids(1, 1))) { api =>
      failure(run(source(api, """"pagination": { "type": "page", "max_pages": "5" }"""), tempPath("api"))) should include("more than 5 pages")
    }
    withApi(_ => MockResponse("""{"rows":[]}""")) { api =>
      failure(run(source(api, """"record_path": "/items""""), tempPath("api"))) should include("top-level fields are: rows")
    }
  }

  // --- Recovery ---------------------------------------------------------------------------------------------------

  test("a batch that Spark did not commit is replayed from staged data, not from the API") {
    withApi(r => MockResponse(if (r.params("page") == "1") ids(1, 3) else "[]")) { api =>
      val dir = tempPath("api")
      run(source(api, """"pagination": { "type": "page" }"""), dir)
      // Pretend the job died after writing its plan but before the commit, and the sink wrote nothing.
      Seq("cp/commits", "out/_spark_metadata", "out").foreach(d => // includes the hidden checksum files
        Paths.get(s"$dir/$d").toFile.listFiles().filter(_.isFile).foreach(_.delete()))
      api.clear()
      api.handler = r => MockResponse(if (r.params("page") == "1") ids(100, 101) else "[]") // the API has changed since

      run(source(api, """"pagination": { "type": "page" }"""), dir)
      outIds(dir) shouldBe Seq(1, 2, 3, 100, 101) // the replayed batch as it was, then a new load
      api.requests should have size 2
    }
  }

  test("a failure mid-load keeps finished pages; the next run continues from there without duplicates") {
    val broken = new AtomicInteger(1)
    withApi { r =>
      val page = r.params("page").toInt
      if (page == 4 && broken.get() == 1) MockResponse("down", 503) else MockResponse(if (page <= 6) ids(page, page) else "[]")
    } { api =>
      val dir = tempPath("api")
      val settings = """"pagination": { "type": "page" }, "max_pages_per_batch": "2""""
      failure(run(source(api, settings), dir)) should include("HTTP 503")
      outIds(dir) shouldBe Seq(1, 2) // page 3 was in the unfinished batch
      api.requests.count(_.params("page") == "4") shouldBe 4 // max_attempts

      broken.set(0); api.clear()
      run(source(api, settings), dir)
      outIds(dir) shouldBe (1 to 6)
      api.requests.map(_.params("page")) shouldBe Seq("3", "4", "5", "6", "7")
    }
  }

  test("missing staged data fails clearly; committed batches are deleted") {
    withApi(r => MockResponse(if (r.params("page").toInt <= 5) ids(r.params("page").toInt, r.params("page").toInt) else "[]")) { api =>
      val dir = tempPath("api")
      val settings = """"pagination": { "type": "page" }, "max_pages_per_batch": "1""""
      run(source(api, settings), dir)
      val staged = Paths.get(s"$dir/cp/sources/0/staged").toFile
      staged.list().length should be <= 2
      files(s"$dir/cp/commits").foreach(Files.delete)
      staged.listFiles().foreach(d => d.listFiles().foreach(_.delete()))
      failure(run(source(api, settings), dir)) should include("Do not delete files under the checkpoint")
    }
  }

  test("max_requests_per_run stops politely and the next run continues") {
    withApi(r => MockResponse(if (r.params("page").toInt <= 5) ids(r.params("page").toInt, r.params("page").toInt) else "[]")) { api =>
      val dir = tempPath("api")
      val limited = fast.replace("\"burst\"", "\"max_requests_per_run\": \"2\", \"burst\"")
      def go(): Unit = run(source(api, """"pagination": { "type": "page" }""", limited), dir)
      go(); outIds(dir) shouldBe Seq(1, 2)
      go(); outIds(dir) shouldBe (1 to 4)
      go(); outIds(dir) shouldBe (1 to 5)
      api.requests should have size 6
    }
  }

  // --- Incremental ------------------------------------------------------------------------------------------------

  test("incremental: starts at initial_value, then at the high-water mark minus lookback; ignores future dates") {
    @volatile var data = Seq(1 -> "2026-01-01T10:00:00Z", 2 -> "2026-01-01T12:00:00.500Z", 3 -> "2999-01-01T00:00:00Z")
    withApi(_ => MockResponse(data.map { case (i, t) => s"""{"id":$i,"updated":"$t"}""" }.mkString("[", ",", "]"))) { api =>
      val dir = tempPath("api")
      val settings = """"incremental": { "field": "/updated", "param": "since", "initial_value": "2026-01-01", "lookback": "10 minutes" }"""
      run(source(api, settings), dir)
      data = Seq(4 -> "2026-01-02T00:00:00Z")
      run(source(api, settings), dir)
      data = Nil
      run(source(api, settings), dir) // nothing new: no batch, position kept
      run(source(api, settings), dir)
      api.requests.map(_.params("since")) shouldBe
        Seq("2026-01-01T00:00:00Z", "2026-01-01T11:50:00Z", "2026-01-01T23:50:00Z", "2026-01-01T23:50:00Z")
      outIds(dir) shouldBe Seq(1, 2, 3, 4)
    }
  }

  test("incremental: numbers and other timestamp formats") {
    def param(high: String, extra: String): String = {
      val c = ApiSourceConfig(conf(s"""{ "base_url": "https://x.y", "endpoint": "/", "incremental": { "field": "/f", "param": "p", $extra } }"""), secrets).incremental.get
      HighWater.param(HighWater.parse(high, c.numeric), c)
    }
    param("42", """"type": "number", "initial_value": "0"""") shouldBe "42"
    param("1767268800000", """"initial_value": "2026-01-01", "param_format": "epoch_seconds"""") shouldBe "1767268800"
    param("1767268800", """"initial_value": "2026-01-01", "param_format": "epoch_millis"""") shouldBe "1767268800000"
    param("2026-01-01T14:00:00+02:00", """"initial_value": "2025-01-01"""") shouldBe "2026-01-01T12:00:00Z"
    param("2026-01-01T00:01:00Z", """"initial_value": "2026-01-01", "lookback": "1 hour"""") shouldBe "2026-01-01T00:00:00Z"
  }

  // --- Retries and throttling -------------------------------------------------------------------------------------

  test("temporary failures are retried: 500, a broken body, then success") {
    val n = new AtomicInteger()
    withApi(_ => n.incrementAndGet() match {
      case 1 => MockResponse("oops", 500)
      case 2 => MockResponse("<html>busy</html>")
      case 3 => MockResponse("""[{"id":1""")
      case _ => MockResponse(ids(1, 2))
    }) { api => val dir = tempPath("api"); run(source(api, ""), dir); outIds(dir) shouldBe Seq(1, 2); n.get shouldBe 4 }
  }

  test("429 waits for Retry-After; permanent errors are not retried") {
    val n = new AtomicInteger()
    withApi(_ => if (n.incrementAndGet() == 1) MockResponse("", 429, Seq("Retry-After" -> "1")) else MockResponse(ids(1, 1))) { api =>
      val started = System.nanoTime(); run(source(api, ""), tempPath("api"))
      (System.nanoTime() - started) / 1000000 should be >= 1000L
      n.get shouldBe 2
    }
    Seq(400, 401, 403, 404, 422).foreach { status =>
      withApi(_ => MockResponse("no", status)) { api =>
        failure(run(source(api, ""), tempPath("api"))) should include(s"HTTP $status"); api.requests should have size 1
      }
    }
  }

  test("a used-up quota with a distant reset saves the position and ends the run") {
    val reset = System.currentTimeMillis() / 1000 + 3600
    withApi(r => MockResponse(ids(r.params("page").toInt, r.params("page").toInt),
      headers = Seq("X-RateLimit-Remaining" -> (2 - r.params("page").toInt).toString, "X-RateLimit-Reset" -> reset.toString))) { api =>
      val dir = tempPath("api")
      run(source(api, """"pagination": { "type": "page" }"""), dir)
      outIds(dir) shouldBe Seq(1, 2)
      api.requests should have size 2
    }
  }

  test("rate limiter: spacing, burst, slow-down after a 429 and recovery") {
    var now = 0L; var slept = 0L
    val limiter = new RateLimiter(10, 2, () => now, ms => { slept += ms; now += ms * 1000000 })
    (1 to 2).foreach(_ => limiter.acquire()); slept shouldBe 0
    (1 to 10).foreach(_ => limiter.acquire()); slept shouldBe 1000
    limiter.slowDown(); limiter.currentRate shouldBe 5.0
    (1 to 10).foreach(_ => limiter.slowDown()); limiter.currentRate shouldBe 1.0
    (1 to 30).foreach(_ => limiter.speedUp()); limiter.currentRate shouldBe 10.0
  }

  test("Retry-After and Link headers are parsed") {
    ApiClient.retryAfterMs("2", 0) shouldBe Some(2000)
    ApiClient.retryAfterMs("Thu, 01 Jan 1970 00:00:10 GMT", 4000) shouldBe Some(6000)
    ApiClient.retryAfterMs("soon", 0) shouldBe None
    ApiClient.nextLink("""<https://a/b?x=1,2>; rel="prev", <https://a/b?p=3>; title="t"; rel="next"""") shouldBe Some("https://a/b?p=3")
    ApiClient.nextLink("""<https://a/b?p=1>; rel="last"""") shouldBe None
  }

  // --- Quarantine -------------------------------------------------------------------------------------------------

  private def quarantine(path: String, extra: String = ""): String = s""""quarantine": { "path": "$path" $extra }"""

  test("bad records are quarantined with their reason; good ones continue") {
    withApi(_ => MockResponse("""[{"id":1,"amount":1.10},{"id":2,"amount":"lots"},{"amount":3},"text",{"id":5,"amount":null}]""")) { api =>
      val (dir, bad) = (tempPath("api"), tempPath("bad"))
      run(source(api, s""""schema": "id INT, amount DOUBLE", "required_fields": ["/id"], ${quarantine(bad)}"""), dir)
      out(dir).map(_.getAs[Row]("recordValue")).map(r => (r.getInt(0), Option(r.get(1)))).sortBy(_._1) shouldBe Seq((1, Some(1.1)), (5, None))
      out(dir).map(_.getAs[String]("value")).min shouldBe """{"id":1,"amount":1.10}""" // numbers exactly as sent
      val rows = spark.read.json(bad).select("reason", "payload", "record_index").collect().map(r => (r.getString(0), r.getString(1), r.getLong(2))).toSet
      rows shouldBe Set(("schema_mismatch", """{"id":2,"amount":"lots"}""", 1L), ("missing_field", """{"amount":3}""", 2L), ("not_an_object", "\"text\"", 3L))
    }
  }

  test("too many bad records stop the job; without a quarantine path one is enough") {
    withApi(_ => MockResponse((1 to 20).map(i => s"""{"id":"x$i"}""").mkString("[", ",", "]"))) { api =>
      val bad = tempPath("bad")
      failure(run(source(api, s""""schema": "id INT", ${quarantine(bad)}"""), tempPath("api"))) should include("format may have changed")
      spark.read.json(bad).count() shouldBe 20
      failure(run(source(api, """"schema": "id INT""""), tempPath("api"))) should include("no source.quarantine.path")
    }
  }

  test("on_request_failure quarantine skips one page, but not an API that is down") {
    withApi(r => r.params("page").toInt match {
      case 2 => MockResponse("bad page", 500)
      case p => MockResponse(if (p <= 3) ids(p, p) else "[]")
    }) { api =>
      val (dir, bad) = (tempPath("api"), tempPath("bad"))
      val settings = s""""pagination": { "type": "page" }, "on_request_failure": "quarantine", ${quarantine(bad)}"""
      run(source(api, settings), dir)
      outIds(dir) shouldBe Seq(1, 3)
      val row = spark.read.json(bad).collect().head
      (row.getAs[String]("reason"), row.getAs[Long]("http_status"), row.getAs[Long]("attempts"), row.getAs[String]("payload")) shouldBe (("request_failed", 500L, 4L, "bad page"))
      row.getAs[String]("url") should endWith("page=2")
      api.handler = _ => MockResponse("down", 500)
      failure(run(source(api, settings), tempPath("api"))) should include("HTTP 500")
      api.handler = _ => MockResponse("", 401)
      failure(run(source(api, settings), tempPath("api"))) should include("HTTP 401")
    }
  }

  // --- Login ------------------------------------------------------------------------------------------------------

  test("logins: header key, query key, basic, bearer") {
    def seen(auth: String): MockRequest = withApi(_ => MockResponse("[]")) { api =>
      run(source(api, s""""auth": { "credentials": "my_api", $auth }"""), tempPath("api")); api.requests.head }
    seen(""""type": "api_key", "name": "X-Key"""").headers("x-key") shouldBe "top-secret-key"
    seen(""""type": "api_key", "name": "Authorization", "prefix": "Token """").headers("authorization") shouldBe "Token top-secret-key"
    seen(""""type": "api_key", "name": "key", "in": "query"""").params("key") shouldBe "top-secret-key"
    seen(""""type": "basic"""").headers("authorization") shouldBe "Basic YW5uOnBhc3Mtd29yZC0x"
    seen(""""type": "bearer"""").headers("authorization") shouldBe "Bearer bearer-token-1"
  }

  test("OAuth2 client credentials: token reused, renewed once after a 401") {
    val tokens = new AtomicInteger()
    withApi { r =>
      if (r.path == "/token") MockResponse(s"""{"access_token":"tok-${tokens.incrementAndGet()}","expires_in":3600}""")
      else if (r.headers.get("authorization").contains("Bearer tok-1") && r.params("page") == "3") MockResponse("", 401)
      else MockResponse(if (r.params("page").toInt <= 4) ids(r.params("page").toInt, r.params("page").toInt) else "[]")
    } { api =>
      val dir = tempPath("api")
      run(source(api, s""""auth": { "type": "oauth2_client_credentials", "credentials": "my_api", "token_url": "${api.url}/token", "scope": "read" },
        "pagination": { "type": "page" }""".replace("\n", " ")), dir)
      outIds(dir) shouldBe (1 to 4)
      tokens.get shouldBe 2
      api.requests.head.body shouldBe "grant_type=client_credentials&client_id=cid&client_secret=client-secret-1&scope=read"
    }
  }

  test("secrets do not reach the data, the checkpoint, the quarantine or error messages") {
    // Like NASA's API: the caller's key comes back in links, inside records and as the next page.
    withApi { r =>
      val key = r.params("key")
      if (r.params.contains("p")) MockResponse(s"denied for $key", 400)
      else MockResponse(s"""{"items":[{"id":1,"self":"/x?key=$key"},{"id":"bad","self":"/x?key=$key"}],"next":"/items?p=2&key=$key"}""")
    } { api =>
      val (dir, bad) = (tempPath("api"), tempPath("bad"))
      val message = failure(run(source(api, s""""auth": { "type": "api_key", "credentials": "my_api", "name": "key", "in": "query" },
        "record_path": "/items", "schema": "id INT", "max_pages_per_batch": "1", ${quarantine(bad)},
        "pagination": { "type": "next_url", "next_url_path": "/next" }""".replace("\n", " ")), dir))
      api.requests.last.params shouldBe Map("p" -> "2", "key" -> "top-secret-key") // added again when used
      message should include("HTTP 400")
      out(dir).head.getAs[String]("value") should include("key=***")
      (message + text(s"$dir/cp") + text(bad) + out(dir).mkString) should not include "top-secret"
    }
  }

  test("links and redirects to another host are refused, so the login is not sent there") {
    withApi(_ => MockResponse("[]")) { other =>
      withApi(_ => MockResponse(ids(1, 1), headers = Seq("Link" -> s"""<${other.url}/items>; rel="next""""))) { api =>
        failure(run(source(api, """"pagination": { "type": "link_header" }"""), tempPath("api"))) should include("could leak credentials")
        api.handler = _ => MockResponse("", 302, Seq("Location" -> s"${other.url}/items"))
        failure(run(source(api, ""), tempPath("api"))) should include("could leak credentials")
        api.handler = r => if (r.path == "/items") MockResponse("", 301, Seq("Location" -> "/items/")) else MockResponse(ids(1, 1))
        val dir = tempPath("api"); run(source(api, ""), dir); outIds(dir) shouldBe Seq(1)
      }
      other.requests shouldBe empty
    }
  }

  // --- Sinks, continuous mode, config -----------------------------------------------------------------------------

  test("works with the Delta upsert and file sinks, and polls again in continuous mode") {
    val n = new AtomicInteger()
    withApi(_ => MockResponse(s"""[{"id":1,"v":${n.incrementAndGet()}},{"id":2,"v":0}]""")) { api =>
      val path = tempPath("sink")
      val delta = conf(s"""{ "target_path": "$path/d", "checkpoint_path": "$path/dcp", "trigger_once": "true", "trigger_seconds": "0",
        "write_operation_type": "upsert", "mergeMatchFields": ["id"] }""")
      (1 to 2).foreach(_ => DeltalakeStreamSink(ConfigFactory.empty(), delta, spark)
        .write(source(api, """"schema": "id INT, v INT"""").read(spark).selectExpr("recordValue.*")).awaitTermination())
      spark.read.format("delta").load(s"$path/d").collect().map(r => (r.getInt(0), r.getInt(1))).sorted shouldBe Array((1, 2), (2, 0))

      val file = conf(s"""{ "format": "json", "target_path": "$path/f", "checkpoint_path": "$path/fcp", "trigger_once": "false", "trigger_seconds": "0" }""")
      val before = n.get
      val query = FileStreamSink(ConfigFactory.empty(), file).write(source(api, """"poll_interval": "300 milliseconds"""").read(spark))
      try {
        val deadline = System.currentTimeMillis() + 30000
        while (n.get < before + 3 && System.currentTimeMillis() < deadline) Thread.sleep(50)
        n.get should be >= before + 3
      } finally query.stop()
      query.exception shouldBe None
    }
  }

  test("config mistakes fail at start-up with a clear message") {
    def error(json: String): String = intercept[IllegalArgumentException](
      ApiStreamSource(conf(s"""{ "endpoint": "/x", $json }"""), secrets)).getMessage
    val https = """"base_url": "https://api.example.com""""
    error(""""base_url": "api.example.com"""") should include("http(s) URL")
    error(""""base_url": "http://api.example.com", "auth": { "type": "bearer", "credentials": "my_api" }""") should include("must use https")
    error(https + """, "method": "POST"""") should include("only GET")
    error(https + """, "auth": { "type": "kerberos" }""") should include("Unknown auth type")
    error(https + """, "auth": { "type": "bearer", "credentials": "nope" }""") should include("envConfig.nope.token")
    error(https + """, "pagination": { "type": "scroll" }""") should include("Unknown pagination type")
    error(https + """, "pagination": { "type": "cursor", "cursor_param": "c" }""") should include("cursor_path is required")
    error(https + """, "record_path": "data.items"""") should include("JSON Pointer")
    error(https + """, "on_request_failure": "quarantine"""") should include("quarantine.path")
    error(https + """, "on_request_failure": "quarantine", "quarantine": { "path": "/q" }, "pagination": { "type": "link_header" }""") should include("lose everything after it")
    error(https + """, "incremental": { "field": "/f", "param": "p", "initial_value": "yesterday" }""") should include("not a valid timestamp")
    error(https + """, "rate_limit": { "max_concurrency": "3" }""") should include("not supported yet")
  }
}
