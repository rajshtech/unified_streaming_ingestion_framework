package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.{Config, ConfigFactory}
import com.unified_streaming_ingestion_framework.spark.{Order, Orders, SparkTestSession}
import com.unified_streaming_ingestion_framework.spark.components.spark_utils.SparkIOUtils
import com.unified_streaming_ingestion_framework.spark.components.utils.CloudStorageConfig
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.{HttpURLConnection, URL}
import java.util.UUID
import scala.util.Try

/**
 * Runs the Delta and file sinks through the real GCS connector against a local emulator; cancelled when it is not up:
 * docker run -d --rm --name gcs -p 127.0.0.1:4443:4443 fsouza/fake-gcs-server -scheme http -backend memory -external-url http://localhost:4443
 */
class GcsSinkIntegrationSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  private val endpoint = sys.env.getOrElse("GCS_EMULATOR", "http://localhost:4443")
  private val bucket = s"it-${UUID.randomUUID().toString.take(8)}"

  private def createBucket(): Boolean = Try {
    val conn = new URL(s"$endpoint/storage/v1/b?project=test").openConnection().asInstanceOf[HttpURLConnection]
    conn.setConnectTimeout(2000)
    conn.setRequestMethod("POST")
    conn.setRequestProperty("Content-Type", "application/json")
    conn.setDoOutput(true)
    conn.getOutputStream.write(s"""{"name":"$bucket"}""".getBytes("UTF-8"))
    conn.getResponseCode == 200
  }.getOrElse(false)

  private lazy val ready: Boolean = createBucket() && {
    CloudStorageConfig.configure(spark.sparkContext.hadoopConfiguration, ConfigFactory.parseString(
      s"""{ "gcs_enabled": "true", "gcs": { "auth_type": "none", "project_id": "test", "endpoint": "$endpoint" } }"""))
    // The emulator has no "move object" API (real GCS does); without it the connector renames by copy + delete.
    spark.sparkContext.hadoopConfiguration.set("fs.gs.operation.move.enable", "false")
    true
  }

  private def gcsTest(name: String)(body: => Unit): Unit = test(name, IntegrationTest) {
    assume(ready, s"GCS emulator $endpoint not reachable")
    body
  }

  private def target(name: String, extra: String): Config = ConfigFactory.parseString(
    s"""{ "target_path": "gs://$bucket/$name/data", "checkpoint_path": "gs://$bucket/$name/_checkpoint",
       |  "trigger_once": "true", "trigger_seconds": "10", $extra }""".stripMargin)

  gcsTest("parquet: partitioned write, restart appends only new rows") {
    val cfg = target("parquet", """"sink_type": "gcs", "format": "parquet", "partitionBy": "status"""")
    val stream = memoryStream(Orders.sample: _*)
    FileStreamSink(ConfigFactory.empty(), cfg).write(stream.toDF()).awaitTermination()
    stream.addData(Order("o5", "c5", 1.0, "NEW"))
    FileStreamSink(ConfigFactory.empty(), cfg).write(stream.toDF()).awaitTermination()
    spark.read.parquet(s"gs://$bucket/parquet/data").select("order_id").as[String].collect().sorted shouldBe
      Array("o1", "o2", "o3", "o4", "o5")
  }

  gcsTest("delta: insert, then upsert updates the matching row") {
    val insert = target("delta", """"sink_type": "delta", "write_operation_type": "insert"""")
    DeltalakeStreamSink(ConfigFactory.empty(), insert, spark).write(memoryStream(Orders.sample: _*).toDF()).awaitTermination()

    val upsert = ConfigFactory.parseString(
      s"""{ "checkpoint_path": "gs://$bucket/delta/_checkpoint_upsert", "write_operation_type": "upsert", "mergeMatchFields": ["order_id"] }""")
      .withFallback(insert)
    DeltalakeStreamSink(ConfigFactory.empty(), upsert, spark)
      .write(memoryStream(Order("o1", "c1", 99.0, "PAID"), Order("o6", "c6", 6.0, "NEW")).toDF()).awaitTermination()

    val rows = spark.read.format("delta").load(s"gs://$bucket/delta/data").as[Order].collect().map(o => o.order_id -> o.amount).toMap
    rows.keySet shouldBe Set("o1", "o2", "o3", "o4", "o6")
    rows("o1") shouldBe 99.0
  }

  gcsTest("checkpoint helpers see gs:// paths, and moveFiles archives a checkpoint") {
    val conf = spark.sparkContext.hadoopConfiguration
    val checkpoint = s"gs://$bucket/helpers/_checkpoint"
    spark.range(3).write.json(s"$checkpoint/offsets")
    SparkIOUtils.isS3DirectoryNotEmpty(s"$checkpoint/offsets", conf) shouldBe true
    SparkIOUtils.moveFiles(checkpoint, s"${checkpoint}_archive/checkpoint=1", conf)
    SparkIOUtils.ifFileExists(s"$checkpoint/offsets", conf) shouldBe false
    SparkIOUtils.isS3DirectoryNotEmpty(s"${checkpoint}_archive/checkpoint=1/offsets", conf) shouldBe true
  }
}
