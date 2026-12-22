package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.ConfigFactory
import com.unified_streaming_ingestion_framework.spark.components.sources.S3StreamSource
import com.unified_streaming_ingestion_framework.spark.components.transformers.{FilterTransform, SqlTransform}
import com.unified_streaming_ingestion_framework.spark.Orders
import org.apache.spark.sql.functions.{array, col, lit, struct}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Writes to the real broker of the docker-compose stack and reads the topics back. */
class KafkaStreamSinkIntegrationSpec extends AnyFunSuite with Matchers with LocalKafkaSupport {

  import spark.implicits._

  /** Seeds a topic with a batch write (also exercises KafkaStreamSink.batchWrite). */
  def produceOrders(topic: String): Unit = sinkFor(topic, """"key_expr": "order_id",""").batchWrite(Orders.sample.toDF())

  // ------------------------------------------------------------------------------------------

  itest("any stream -> Kafka: rows are written as JSON with the configured key") {
    val topic = newTopic("json")
    val stream = memoryStream(Orders.sample: _*)
    runToEnd(sinkFor(topic, """"key_expr": "order_id","""), stream.toDF())

    keyValues(topic) shouldBe Orders.sample.map(o =>
      (o.order_id, s"""{"order_id":"${o.order_id}","customer_id":"${o.customer_id}","amount":${o.amount},"status":"${o.status}"}""")
    ).sortBy(_._2)
  }

  itest("Kafka -> Kafka passthrough: source partition column is not reused for a smaller target topic") {
    val source = newTopic("k2k_src", partitions = 3)
    val target = newTopic("k2k_dst", partitions = 1)
    produceOrders(source)
    readTopic(source).select("partition").distinct().count() should be > 1L  // records really are spread out

    runToEnd(sinkFor(target), streamTopic(source))  // auto -> raw

    keyValues(target) shouldBe keyValues(source)
    readTopic(target).select("partition").distinct().as[Int].collect() shouldBe Array(0)
  }

  itest("Kafka -> Kafka with parse, FilterTransform and SqlTransform, JSON out") {
    val source = newTopic("k2k_tx_src", partitions = 2)
    val target = newTopic("k2k_tx_dst")
    produceOrders(source)

    val parsed = streamTopic(source).selectExpr(
      "from_json(CAST(value AS STRING), 'order_id STRING, customer_id STRING, amount DOUBLE, status STRING') AS r")
      .select("r.*")
    val filtered = FilterTransform(Seq("status = 'NEW'", "amount > 100")).transform(parsed)
    val shaped = SqlTransform("k2k_orders", "SELECT order_id, customer_id, CAST(amount * 100 AS BIGINT) AS cents FROM k2k_orders")
      .transform(filtered)

    runToEnd(sinkFor(target, """"key_expr": "customer_id", "value_columns": ["order_id", "cents"],"""), shaped)

    keyValues(target) shouldBe Seq(
      ("c2", """{"order_id":"o2","cents":15000}"""),
      ("c3", """{"order_id":"o4","cents":30000}"""))
  }

  itest("Kafka -> Kafka keeps headers when include_headers is true") {
    val source = newTopic("hdr_src")
    val target = newTopic("hdr_dst")
    val withHeaders = Seq(("k1", "v1")).toDF("key", "value")
      .withColumn("headers", array(struct(lit("trace-id").as("key"), lit("abc".getBytes).as("value"))))
    readTopic(source).count() shouldBe 0
    withHeaders.write.format("kafka").options(authOptions).option("topic", source).save()

    runToEnd(sinkFor(target, """"include_headers": "true","""), streamTopic(source))

    val row = readTopic(target).select(col("headers")(0)("key"), col("headers")(0)("value")).head()
    row.getString(0) shouldBe "trace-id"
    new String(row.getAs[Array[Byte]](1)) shouldBe "abc"
  }

  itest("files (S3StreamSource) -> Kafka") {
    val path = tempPath("landing")
    Orders.sample.toDF().coalesce(2).write.json(path)
    val target = newTopic("files")
    val df = S3StreamSource(ConfigFactory.parseString(
      s"""{ "source_type": "s3", "format": "json", "path": "$path", "schema": "order_id STRING, amount DOUBLE" }""")).read(spark)

    runToEnd(sinkFor(target, """"key_expr": "order_id","""), df)

    keyValues(target) shouldBe Orders.sample.map(o => (o.order_id, s"""{"order_id":"${o.order_id}","amount":${o.amount}}""")).sortBy(_._2)
  }

  itest("Delta table -> Kafka") {
    val path = tempPath("delta_src")
    Orders.sample.toDF().write.format("delta").save(path)
    val target = newTopic("delta")
    val df = S3StreamSource(ConfigFactory.parseString(s"""{ "source_type": "delta", "path": "$path" }""")).read(spark)

    runToEnd(sinkFor(target, """"value_columns": ["order_id"],"""), df)

    readTopic(target).selectExpr("CAST(value AS STRING)").as[String].collect().sorted shouldBe
      Orders.sample.map(o => s"""{"order_id":"${o.order_id}"}""").sorted.toArray
  }

  itest("write(df, transformer) path: foreachBatch + batch aggregation + batchWrite") {
    val target = newTopic("batch")
    val stream = memoryStream(Orders.sample: _*)
    val aggregate = SqlTransform("batch_orders", "SELECT customer_id, sum(amount) AS total FROM batch_orders GROUP BY customer_id")
    val sink = sinkFor(target, """"key_expr": "customer_id",""")
    val query = sink.write(stream.toDF(), aggregate)
    try query.processAllAvailable() finally query.stop()

    keyValues(target).sortBy(_._1) shouldBe Seq(
      ("c1", """{"customer_id":"c1","total":300.0}"""),
      ("c2", """{"customer_id":"c2","total":150.0}"""),
      ("c3", """{"customer_id":"c3","total":300.0}"""))
  }

  itest("the checkpoint prevents re-sending on restart (exactly the new rows are added)") {
    val target = newTopic("restart")
    val sink = sinkFor(target, """"key_expr": "order_id",""")
    val stream = memoryStream(Orders.sample.take(2): _*)
    runToEnd(sink, stream.toDF())
    stream.addData(Orders.sample.drop(2))
    runToEnd(sink, stream.toDF())
    keyValues(target).map(_._1).sorted shouldBe Seq("o1", "o2", "o3", "o4")
  }

  itest("wrong credentials surface as a query failure") {
    val target = newTopic("auth")
    val badEnv = envConfig.withValue("kafka.password", com.typesafe.config.ConfigValueFactory.fromAnyRef("wrong"))
    val sink = KafkaStreamSink(ConfigFactory.parseString(
      s"""{ "topic": "$target", "checkpoint_path": "${tempPath("cp")}", "kafka_ssl_enabled": "true",
         |  "kafka_security_protocol": "SASL_PLAINTEXT",
         |  "write_options": { "kafka.max.block.ms": "5000", "kafka.delivery.timeout.ms": "6000", "kafka.request.timeout.ms": "5000" } }""".stripMargin),
      badEnv)
    val stream = memoryStream(Orders.sample: _*)
    val query = sink.write(stream.toDF())
    an[Exception] should be thrownBy {
      try query.processAllAvailable() finally query.stop()
    }
  }
}
