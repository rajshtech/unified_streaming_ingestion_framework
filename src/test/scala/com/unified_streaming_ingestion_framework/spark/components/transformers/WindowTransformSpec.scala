package com.unified_streaming_ingestion_framework.spark.components.transformers

import com.typesafe.config.{Config, ConfigFactory}
import com.unified_streaming_ingestion_framework.spark.SparkTestSession
import com.unified_streaming_ingestion_framework.spark.components.listeners.LateDataListener
import com.unified_streaming_ingestion_framework.spark.components.sinks.{DeltalakeStreamSink, FileStreamSink}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.streaming.StreamingQuery
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths, StandardOpenOption}
import java.sql.Timestamp
import java.time.Instant

class WindowTransformSpec extends AnyFunSuite with Matchers with SparkTestSession {

  /** Times are on 2026-01-01 UTC, written HH:mm or HH:mm:ss. */
  private def ts(time: String): Timestamp =
    Timestamp.from(Instant.parse(s"2026-01-01T${if (time.length == 5) time + ":00" else time}Z"))

  private def fmt(value: Any): String = value.asInstanceOf[Timestamp].toInstant.toString.slice(11, 16)

  /** "start-end customer count total" per row, sorted. */
  private def show(rows: Seq[Row]): Seq[String] = rows.map { r =>
    s"${fmt(r.getAs[Any]("window_start"))}-${fmt(r.getAs[Any]("window_end"))} ${r.getAs[String]("customer")} " +
      s"${r.getAs[Long]("n")} ${r.getAs[Double]("total")}"
  }.sorted

  private val tumbling = """"window_type": "tumbling", "window_duration": "5 minutes""""
  private val sliding = """"window_type": "sliding", "window_duration": "10 minutes", "slide_duration": "5 minutes""""
  private val session = """"window_type": "session", "gap_duration": "10 minutes""""

  private def conf(json: String): Config = ConfigFactory.parseString(json)

  private def step(window: String, extra: String = """"watermark_delay": "10 minutes""""): Config = conf(
    s"""{ "type": "window", "event_time_column": "event_time", $window, "group_by": ["customer"],
       |  "aggregations": ["count(*) as n", "sum(amount) as total"]${if (extra.isEmpty) "" else ", " + extra} }""".stripMargin)

  /** A JSON landing folder: each `add` is one new file, so restarts and AvailableNow behave as in a real pipeline. */
  private class Landing {
    val path: String = tempPath("landing")
    Files.createDirectories(Paths.get(path))
    private var files = 0

    def add(rows: (String, String, Double)*): Unit = {
      files += 1
      val lines = rows.map { case (time, customer, amount) =>
        s"""{"event_time":"${ts(time).toInstant}","customer":"$customer","amount":$amount}""" }
      Files.write(Paths.get(path, f"f$files%03d.json"), lines.mkString("\n").getBytes("UTF-8"), StandardOpenOption.CREATE_NEW)
    }

    def stream: DataFrame = spark.readStream
      .schema("event_time TIMESTAMP, customer STRING, amount DOUBLE").option("maxFilesPerTrigger", "1").json(path)
  }

  private def finish(query: StreamingQuery): Unit = { query.awaitTermination(120000) shouldBe true; query.exception shouldBe None }

  private def sinkConf(extra: String): (Config, String) = {
    val target = tempPath("out")
    (conf(s"""{ "target_path": "$target", "checkpoint_path": "$target-cp", "trigger_once": "true", "trigger_seconds": "0", $extra }"""), target)
  }

  private val noSource = ConfigFactory.empty()

  /** Three runs: first data; a late row that is still accepted; a row that is too late. */
  private def lateDataRuns(landing: Landing)(run: => Seq[String]): Seq[Seq[String]] = {
    landing.add(("06:00:30", "c1", 10), ("06:03", "c1", 20), ("06:04", "c2", 5), ("06:12", "c1", 7)) // watermark 06:02
    val first = run
    landing.add(("06:01", "c1", 3), ("06:40", "c2", 1)) // 06:01 is late but accepted; then the watermark is 06:30
    val second = run
    landing.add(("06:02", "c1", 100), ("07:30", "c9", 1)) // 06:02 is too late; then the watermark is 07:20
    Seq(first, second, run)
  }

  test("tumbling, append: late rows are counted, too-late rows dropped, each window written once across restarts (Delta)") {
    val landing = new Landing
    val (target, path) = sinkConf(""""write_operation_type": "insert"""")
    val listener = new LateDataListener
    spark.streams.addListener(listener)

    val Seq(first, second, third) = try lateDataRuns(landing) {
      finish(DeltalakeStreamSink(noSource, target, spark).write(WindowTransform(step(tumbling)).transform(landing.stream)))
      if (Files.exists(Paths.get(path, "_delta_log"))) show(spark.read.format("delta").load(path).collect()) else Nil
    } finally {
      val deadline = System.currentTimeMillis() + 10000 // progress events arrive asynchronously
      while (listener.totalDropped == 0 && System.currentTimeMillis() < deadline) Thread.sleep(50)
      spark.streams.removeListener(listener)
    }

    first shouldBe empty // nothing is final yet
    second shouldBe Seq("06:00-06:05 c1 3 33.0", "06:00-06:05 c2 1 5.0", "06:10-06:15 c1 1 7.0")
    third shouldBe (second :+ "06:40-06:45 c2 1 1.0")
    listener.totalDropped shouldBe 1
  }

  test("sliding, update: Delta upsert corrects a window when a late row arrives, one row per window") {
    val landing = new Landing
    val (target, path) = sinkConf(
      """"sink_type": "delta", "write_operation_type": "upsert", "mergeMatchFields": ["window_start", "customer"]""")
    WindowTransform.validatePipeline(step(sliding), noSource, target)

    val Seq(first, second, third) = lateDataRuns(landing) {
      finish(DeltalakeStreamSink(noSource, target, spark).write(WindowTransform(step(sliding)).transform(landing.stream)))
      show(spark.read.format("delta").load(path).collect())
    }

    first shouldBe Seq(
      "05:55-06:05 c1 2 30.0", "05:55-06:05 c2 1 5.0", "06:00-06:10 c1 2 30.0", "06:00-06:10 c2 1 5.0",
      "06:05-06:15 c1 1 7.0", "06:10-06:20 c1 1 7.0")
    second should contain allOf("05:55-06:05 c1 3 33.0", "06:00-06:10 c1 3 33.0")
    second should have size 8 // plus the two windows of the 06:40 row
    third.filter(_.contains("c1")) shouldBe second.filter(_.contains("c1")) // the 06:02 row changed nothing
  }

  test("session, append: a late row extends its session; written once when closed (file sink)") {
    val landing = new Landing
    val (target, path) = sinkConf(""""format": "parquet"""")
    val runs = lateDataRuns(landing) {
      finish(FileStreamSink(noSource, target).write(WindowTransform(step(session)).transform(landing.stream)))
      if (Files.exists(Paths.get(path, "_spark_metadata"))) show(spark.read.schema(
        "window_start TIMESTAMP, window_end TIMESTAMP, customer STRING, n LONG, total DOUBLE").parquet(path).collect()) else Nil
    }
    runs.head shouldBe empty
    // 06:00:30, 06:01 (late), 06:03 and 06:12 are each less than 10 minutes apart: one session, open until 06:22
    runs(1) shouldBe Seq("06:00-06:22 c1 4 40.0", "06:04-06:14 c2 1 5.0")
    runs(2) shouldBe (runs(1) :+ "06:40-06:50 c2 1 1.0")
  }

  test("session, append: Delta upsert with output_mode append") {
    val landing = new Landing
    val (target, path) = sinkConf(""""sink_type": "delta", "write_operation_type": "upsert", "output_mode": "append",
      "mergeMatchFields": ["window_start", "customer"]""")
    WindowTransform.validatePipeline(step(session), noSource, target)
    val runs = lateDataRuns(landing) {
      finish(DeltalakeStreamSink(noSource, target, spark).write(WindowTransform(step(session)).transform(landing.stream)))
      show(spark.read.format("delta").load(path).collect())
    }
    runs.last shouldBe Seq("06:00-06:22 c1 4 40.0", "06:04-06:14 c2 1 5.0", "06:40-06:50 c2 1 1.0")
  }

  test("event_time_expr converts epoch milliseconds; rows without an event time are dropped; no group_by") {
    val s = spark; import s.implicits._
    val df = Seq((Some(ts("06:00").getTime), 1.0), (Some(ts("06:04").getTime), 2.0), (None, 4.0)).toDF("event_ts", "amount")
    val out = StreamingTransformFactory.make(conf(
      """{ "type": "window", "event_time_column": "event_time", "event_time_expr": "timestamp_millis(event_ts)",
        |  "watermark_delay": "1 minute", "window_type": "tumbling", "window_duration": "5 minutes",
        |  "aggregations": ["sum(amount) as total"] }""".stripMargin)).transform(df)
    out.columns shouldBe Array("window_start", "window_end", "total")
    out.collect().map(r => (fmt(r.get(0)), r.getDouble(2))) shouldBe Array(("06:00", 3.0))
  }

  test("window_offset shifts the boundaries; group_by accepts expressions") {
    val s = spark; import s.implicits._
    val df = Seq((ts("06:01"), "A", 1.0), (ts("06:03"), "a", 2.0)).toDF("event_time", "c", "amount")
    val out = WindowTransform(conf(
      s"""{ "event_time_column": "event_time", "watermark_delay": "0 seconds", $tumbling, "window_offset": "2 minutes",
         |  "group_by": ["lower(c) as customer"], "aggregations": ["count(*) as n", "sum(amount) as total"] }""".stripMargin)).transform(df)
    show(out.collect()) shouldBe Seq("05:57-06:02 a 1 1.0", "06:02-06:07 a 1 2.0")
  }

  test("a watermark step enables aggregation in a sql step, and a window step without its own delay") {
    val watermark = """{ "type": "watermark", "event_time_column": "event_time", "watermark_delay": "10 minutes" }"""
    val sql = """{ "type": "sql", "table": "wm_events", "query": "SELECT window.start AS window_start, window.end AS window_end,
      customer, count(*) AS n, sum(amount) AS total FROM wm_events GROUP BY window(event_time, '5 minutes'), customer" }"""
      .replaceAll("\\s*\\n\\s*", " ")
    Seq(sql, step(tumbling, "").root().render()).foreach { second =>
      val landing = new Landing
      landing.add(("06:00", "c1", 1), ("06:30", "c1", 1))
      val chain = StreamingTransformFactory.make(conf(s"""{ "type": "chain", "chain": [$watermark, $second] }"""))
      show(runStream(chain.transform(landing.stream))) shouldBe Seq("06:00-06:05 c1 1 1.0")
    }
  }

  private def error(body: => Any): String = intercept[IllegalArgumentException](body).getMessage

  test("window settings are validated") {
    def spec(s: String) = WindowTransform.windowSpec(conf(s"{ $s }"))
    spec(tumbling) shouldBe FixedWindow("5 minutes", "5 minutes", "0 seconds")
    spec(sliding) shouldBe FixedWindow("10 minutes", "5 minutes", "0 seconds")
    spec(session) shouldBe SessionWindow("10 minutes")
    error(spec(""""window_type": "hopping"""")) should include("tumbling, sliding or session")
    error(spec(""""window_type": "tumbling"""")) should include("window_duration")
    error(spec(tumbling + """, "slide_duration": "1 minute"""")) should include("does not apply")
    error(spec(session + """, "window_duration": "1 minute"""")) should include("does not apply")
    error(spec(""""window_type": "sliding", "window_duration": "5 minutes", "slide_duration": "6 minutes"""")) should include("must not be longer")
    error(spec(""""window_type": "tumbling", "window_duration": "soon"""")) should include("not a valid duration")
    error(spec(""""window_type": "tumbling", "window_duration": "1 month"""")) should include("months")
    error(spec(""""window_type": "session", "gap_duration": "0 seconds"""")) should include("positive")
    error(new WatermarkTransform("t", "-1 minutes")) should include("zero or more")
    error(WindowTransform(conf(s"""{ "event_time_column": "event_time", $tumbling }"""))) should include("aggregations")
  }

  test("event time and watermark mistakes fail with a hint") {
    val s = spark; import s.implicits._
    error(WindowTransform(step(tumbling)).transform(Seq((1L, "a", 1.0)).toDF("event_time", "customer", "amount"))) should include("timestamp_millis")
    error(WindowTransform(step(tumbling)).transform(Seq("a").toDF("customer"))) should include("not found")
    val stream = new Landing().stream
    error(WindowTransform(step(tumbling, "")).transform(stream)) should include("needs watermark_delay")
    error(WindowTransform(step(tumbling)).transform(stream.withWatermark("event_time", "1 minute"))) should include("already has a watermark")
  }

  test("pipeline checks: settings that would lose or duplicate windows are rejected") {
    def check(window: String, target: String, source: String = "{}"): Unit =
      WindowTransform.validatePipeline(conf(s"""{ "type": "chain", "chain": [
        { "type": "filter", "filters": ["true"] }, ${step(window).root().render()} ] }"""), conf(source), conf(s"{ $target }"))
    val upsert = """"sink_type": "delta", "write_operation_type": "upsert""""

    noException should be thrownBy check(tumbling, """"sink_type": "kafka", "auto_offset_toggle": "false"""")
    error(check(tumbling, """"sink_type": "delta", "auto_offset_toggle": "true"""")) should include("auto_offset_toggle")
    error(check(tumbling, """"sink_type": "delta"""", """{ "json_schema_inference_type": "infer_schema_dynamically" }""")) should include("infer_schema_dynamically")
    error(check(tumbling, upsert + """, "mergeMatchFields": ["customer"]""")) should include("window_start")
    error(check(session, upsert + """, "mergeMatchFields": ["window_start", "customer"]""")) should include("output_mode")
    noException should be thrownBy WindowTransform.validatePipeline(
      conf("""{ "type": "filter", "filters": ["true"] }"""), conf("{}"), conf("""{ "sink_type": "delta", "auto_offset_toggle": "true" }"""))
    error(DeltalakeStreamSink(noSource, sinkConf(""""write_operation_type": "insert", "output_mode": "update"""")._1, spark)) should include("output_mode")
  }
}
