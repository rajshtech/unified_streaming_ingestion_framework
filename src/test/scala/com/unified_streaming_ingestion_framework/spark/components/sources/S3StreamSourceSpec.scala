package com.unified_streaming_ingestion_framework.spark.components.sources

import com.typesafe.config.ConfigFactory
import com.unified_streaming_ingestion_framework.spark.{Orders, SparkTestSession}
import org.apache.spark.sql.types.{DoubleType, StringType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The file/Delta source, exercised on local paths (s3a:// paths go through the same code). */
class S3StreamSourceSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  def source(body: String): S3StreamSource = S3StreamSource(ConfigFactory.parseString(s"{ $body }"))

  def writeJson(): String = {
    val path = tempPath("json")
    Orders.sample.toDF().coalesce(1).write.json(path)
    path
  }

  test("json files with a DDL schema") {
    val path = writeJson()
    val df = source(s""""source_type": "s3", "format": "json", "path": "$path", "schema": "order_id STRING, amount DOUBLE"""")
      .read(spark)
    df.isStreaming shouldBe true
    df.schema.map(f => f.name -> f.dataType) shouldBe Seq("order_id" -> StringType, "amount" -> DoubleType)
    runStream(df).map(_.getString(0)).sorted shouldBe Seq("o1", "o2", "o3", "o4")
  }

  test("json files with a StructType JSON schema") {
    val path = writeJson()
    val schemaJson = """{\"type\":\"struct\",\"fields\":[{\"name\":\"order_id\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}"""
    val df = source(s""""source_type": "file", "format": "json", "path": "$path", "schema": "$schemaJson"""").read(spark)
    df.columns shouldBe Array("order_id")
  }

  test("without a schema, it is inferred from the files already there") {
    val path = writeJson()
    val df = source(s""""source_type": "s3", "format": "json", "path": "$path"""").read(spark)
    df.columns.sorted shouldBe Array("amount", "customer_id", "order_id", "status")
    runStream(df).size shouldBe 4
  }

  test("inference on an empty path fails with a hint to set the schema") {
    val empty = tempPath("empty")
    new java.io.File(empty).mkdirs()
    val ex = the[IllegalArgumentException] thrownBy
      source(s""""source_type": "s3", "format": "json", "path": "$empty"""").read(spark)
    ex.getMessage should include("source.schema")
  }

  test("csv with header option from read_options") {
    val path = tempPath("csv")
    Orders.sample.toDF().coalesce(1).write.option("header", "true").csv(path)
    val df = source(
      s""""source_type": "s3", "format": "csv", "path": "$path",
         |"schema": "order_id STRING, customer_id STRING, amount DOUBLE, status STRING",
         |"read_options": { "header": "true", "maxFilesPerTrigger": "1" }""".stripMargin).read(spark)
    runStream(df).map(r => (r.getString(0), r.getDouble(2))).sortBy(_._1).head shouldBe (("o1", 50.0))
  }

  test("parquet infers its schema") {
    val path = tempPath("parquet")
    Orders.sample.toDF().write.parquet(path)
    val df = source(s""""source_type": "s3", "format": "parquet", "path": "$path"""").read(spark)
    runStream(df).size shouldBe 4
  }

  test("delta tables stream with their own schema (source_type delta implies format delta)") {
    val path = tempPath("delta")
    Orders.sample.toDF().write.format("delta").save(path)
    val df = source(s""""source_type": "delta", "path": "$path"""").read(spark)
    df.columns shouldBe Array("order_id", "customer_id", "amount", "status")
    runStream(df).size shouldBe 4
  }

  test("picks up files added after the stream started") {
    val path = writeJson()
    val df = source(s""""source_type": "s3", "format": "json", "path": "$path", "schema": "order_id STRING"""").read(spark)
    val query = df.writeStream.format("memory").queryName("late_files").start()
    try {
      query.processAllAvailable()
      Seq("""{"order_id":"o5"}""").toDS().coalesce(1).write.mode("append").text(path)
      query.processAllAvailable()
      spark.table("late_files").as[String].collect().sorted shouldBe Array("o1", "o2", "o3", "o4", "o5")
    } finally query.stop()
  }

  test("config validation: format required, unsupported format, bad schema") {
    the[IllegalArgumentException].thrownBy(source(""""source_type": "s3", "path": "/x"""")).getMessage should include("format")
    an[IllegalArgumentException] should be thrownBy source(""""source_type": "s3", "format": "xml", "path": "/x"""")
    an[IllegalArgumentException] should be thrownBy
      source(""""source_type": "s3", "format": "json", "path": "/x", "schema": "not a ddl ((("""")
  }

  test("StreamingSourceBuilder routes s3 / file / delta to S3StreamSource") {
    Seq("s3", "file", "delta").foreach { t =>
      val cfg = ConfigFactory.parseString(s"""{ "source_type": "$t", "format": "delta", "path": "/x" }""")
      StreamingSourceBuilder.createSource(ConfigFactory.empty(), cfg, ConfigFactory.empty(), null, null) shouldBe a[S3StreamSource]
    }
    an[IllegalArgumentException] should be thrownBy StreamingSourceBuilder.createSource(
      ConfigFactory.empty(), ConfigFactory.parseString("""{ "source_type": "ftp" }"""), ConfigFactory.empty(), null, null)
  }
}
