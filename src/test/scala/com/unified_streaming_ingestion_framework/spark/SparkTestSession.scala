package com.unified_streaming_ingestion_framework.spark

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.scalatest.{BeforeAndAfterAll, Suite}

import java.nio.file.{Files, Path}
import java.util.UUID

/** One local SparkSession per suite, plus helpers to run a streaming DataFrame to completion. */
trait SparkTestSession extends BeforeAndAfterAll { self: Suite =>

  @transient lazy val spark: SparkSession = SparkSession.builder()
    .master("local[2]")
    .appName(getClass.getSimpleName)
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()

  lazy val tempRoot: Path = Files.createTempDirectory("usif-test-")

  def tempPath(name: String): String =
    tempRoot.resolve(s"$name-${UUID.randomUUID()}").toAbsolutePath.toString.replace('\\', '/')

  /** Runs a streaming DataFrame through a memory sink once and returns everything it produced. */
  def runStream(df: DataFrame): Seq[Row] = {
    require(df.isStreaming, "runStream expects a streaming DataFrame")
    val name = s"out_${UUID.randomUUID().toString.replace("-", "")}"
    val query = df.writeStream.format("memory").queryName(name).outputMode("append").start()
    try {
      query.processAllAvailable()
      spark.table(name).collect().toSeq
    } finally query.stop()
  }

  def memoryStream[T: org.apache.spark.sql.Encoder](rows: T*): MemoryStream[T] = {
    implicit val sqlContext: org.apache.spark.sql.SQLContext = spark.sqlContext
    val stream = MemoryStream[T]
    stream.addData(rows)
    stream
  }

  override protected def afterAll(): Unit = {
    try spark.stop() finally super.afterAll()
  }
}

case class Order(order_id: String, customer_id: String, amount: Double, status: String)

object Orders {
  val sample: Seq[Order] = Seq(
    Order("o1", "c1", 50.0, "NEW"),
    Order("o2", "c2", 150.0, "NEW"),
    Order("o3", "c1", 250.0, "CANCELLED"),
    Order("o4", "c3", 300.0, "NEW")
  )
}
