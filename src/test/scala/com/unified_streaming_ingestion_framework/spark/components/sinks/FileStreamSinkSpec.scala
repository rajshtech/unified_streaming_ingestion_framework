package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.ConfigFactory
import com.unified_streaming_ingestion_framework.spark.{Order, Orders, SparkTestSession}
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The file sink on local paths (s3a://, abfss:// and gs:// paths go through the same code). */
class FileStreamSinkSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  def sink(body: String, source: String = ""): FileStreamSink =
    FileStreamSink(ConfigFactory.parseString(s"{ $source }"), ConfigFactory.parseString(s"{ $body }"))

  def target(format: String, path: String, extra: String = ""): String =
    s""""format": "$format", "target_path": "$path/data", "checkpoint_path": "$path/_checkpoint", "trigger_once": "true" $extra"""

  def run(df: DataFrame, s: FileStreamSink): Unit = s.write(df).awaitTermination()

  Seq("parquet", "orc", "avro", "json", "csv").foreach { format =>
    test(s"$format files round-trip") {
      val path = tempPath(format)
      run(memoryStream(Orders.sample: _*).toDF(), sink(target(format, path)))
      spark.read.format(format).schema(Orders.sample.toDF().schema).load(s"$path/data")
        .as[Order].collect().sortBy(_.order_id) shouldBe Orders.sample
    }
  }

  test("partitionBy and write_options are applied") {
    val path = tempPath("partitioned")
    run(memoryStream(Orders.sample: _*).toDF(),
      sink(target("parquet", path, """, "partitionBy": "status; customer_id", "write_options": { "compression": "gzip" }""")))
    new java.io.File(s"$path/data/status=NEW/customer_id=c1").list().exists(_.endsWith(".gz.parquet")) shouldBe true
    spark.read.parquet(s"$path/data").count() shouldBe 4
  }

  test("a restart from the checkpoint appends only new rows") {
    val path = tempPath("restart")
    val stream = memoryStream(Orders.sample: _*)
    run(stream.toDF(), sink(target("parquet", path)))
    stream.addData(Order("o5", "c5", 1.0, "NEW"))
    run(stream.toDF(), sink(target("parquet", path)))
    spark.read.parquet(s"$path/data").select("order_id").as[String].collect().sorted shouldBe Array("o1", "o2", "o3", "o4", "o5")
  }

  test("config validation: delta, unknown format, upsert, dynamic schema inference") {
    def error(body: => FileStreamSink): String = the[IllegalArgumentException].thrownBy(body).getMessage
    error(sink(target("delta", "/x"))) should include("sink_type \"delta\"")
    error(sink(target("xml", "/x"))) should include("Unsupported target format")
    error(sink(target("parquet", "/x", """, "write_operation_type": "upsert""""))) should include("append only")
    error(sink(target("parquet", "/x"), """"json_schema_inference_type": "infer_schema_dynamically"""")) should include("infer_as_struct")
  }

  test("StreamingSinkBuilder routes file / s3 / adls / gcs to FileStreamSink") {
    spark.range(1).count() // make sure there is an active session
    Seq("file", "s3", "adls", "gcs").foreach { t =>
      StreamingSinkBuilder.createSink(ConfigFactory.empty(),
        ConfigFactory.parseString(s"""{ "sink_type": "$t", ${target("parquet", "/x")} }"""),
        ConfigFactory.empty()) shouldBe a[FileStreamSink]
    }
  }
}
