package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.{Config, ConfigFactory}
import com.unified_streaming_ingestion_framework.spark.{Orders, SparkTestSession}
import org.apache.spark.sql.functions.{array, lit, struct}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types.{BinaryType, StringType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Unit tests: config parsing and the DataFrame -> Kafka record projection. No broker needed. */
class KafkaStreamSinkSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  val envConfig: Config = ConfigFactory.parseString(
    """{
      |  "kafka_configs": { "kafka_sasl_bootstrap_servers": "env-broker:9092" },
      |  "kafka": { "username": "alice", "password": "s3cret" },
      |  "kafka_dr": { "username": "bob", "password": "other" }
      |}""".stripMargin)

  def sinkConfig(extra: String = ""): Config = ConfigFactory.parseString(
    s"""{
       |  "sink_type": "kafka",
       |  "topic": "orders_out",
       |  "checkpoint_path": "/tmp/cp",
       |  $extra
       |}""".stripMargin)

  def sink(extra: String = ""): KafkaStreamSink = KafkaStreamSink(sinkConfig(extra), envConfig)

  // ---------------------------------------------------------------- config

  test("defaults: brokers from envConfig, auto value format, no auth, 10 MB max request size") {
    val s = sink()
    s.getTopic shouldBe "orders_out"
    s.checkpointPath shouldBe "/tmp/cp"
    s.config.valueFormat shouldBe "auto"
    s.config.keyExpr shouldBe None
    s.config.includeHeaders shouldBe false
    s.writeStreamOptions shouldBe Map(
      "kafka.bootstrap.servers" -> "env-broker:9092",
      "kafka.max.request.size" -> "10485760")
    s.trigger shouldBe Trigger.ProcessingTime(0L)
    s.getSinkLocation should include("orders_out")
  }

  test("bootstrap_servers and max_request_size in the target block override the defaults") {
    val s = sink(""""bootstrap_servers": "other:9093", "max_request_size": "2048",""")
    s.getBrokers shouldBe "other:9093"
    s.writeStreamOptions("kafka.max.request.size") shouldBe "2048"
  }

  test("fails clearly when no brokers are configured anywhere") {
    val ex = the[IllegalArgumentException] thrownBy KafkaStreamSink(sinkConfig(), ConfigFactory.empty())
    ex.getMessage should include("bootstrap_servers")
  }

  test("kafka_ssl_enabled adds SASL settings with a JAAS config built from envConfig.kafka") {
    val opts = sink(""""kafka_ssl_enabled": "true", "kafka_security_protocol": "SASL_SSL", "sasl_mechanism": "PLAIN",""")
      .writeStreamOptions
    opts("kafka.security.protocol") shouldBe "SASL_SSL"
    opts("kafka.sasl.mechanism") shouldBe "PLAIN"
    opts("kafka.sasl.jaas.config") shouldBe
      "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"s3cret\";"
  }

  test("credentials_key picks another credential block (e.g. a different target cluster)") {
    val opts = sink(""""kafka_ssl_enabled": "true", "kafka_security_protocol": "SASL_PLAINTEXT", "credentials_key": "kafka_dr",""")
      .writeStreamOptions
    opts("kafka.sasl.jaas.config") should include("username=\"bob\"")
    opts("kafka.sasl.mechanism") shouldBe "PLAIN"
  }

  test("write_options are passed through, quoted dotted keys included, and win over defaults") {
    val opts = sink(
      """"write_options": { "kafka.acks": "all", "kafka.compression.type": "lz4", "kafka.max.request.size": "1000" },""")
      .writeStreamOptions
    opts("kafka.acks") shouldBe "all"
    opts("kafka.compression.type") shouldBe "lz4"
    opts("kafka.max.request.size") shouldBe "1000"
    opts.keys.exists(_.contains("\"")) shouldBe false
  }

  test("trigger_once = true uses AvailableNow, otherwise ProcessingTime(trigger_seconds)") {
    sink(""""trigger_once": "true",""").trigger shouldBe Trigger.AvailableNow()
    sink(""""trigger_once": "false", "trigger_seconds": "15",""").trigger shouldBe Trigger.ProcessingTime(15000L)
  }

  test("value_format, key_expr, value_columns and include_headers are read") {
    val s = sink(""""value_format": "JSON", "key_expr": "order_id", "value_columns": ["order_id", "amount"], "include_headers": "true",""")
    s.config.valueFormat shouldBe "json"
    s.config.keyExpr shouldBe Some("order_id")
    s.config.valueColumns shouldBe Some(Seq("order_id", "amount"))
    s.config.includeHeaders shouldBe true
  }

  test("an unsupported value_format is rejected") {
    an[IllegalArgumentException] should be thrownBy sink(""""value_format": "xml",""")
  }

  test("topic and checkpoint_path are required") {
    a[com.typesafe.config.ConfigException.Missing] should be thrownBy
      KafkaStreamSink(ConfigFactory.parseString("""{ "checkpoint_path": "/tmp/cp" }"""), envConfig)
    a[com.typesafe.config.ConfigException.Missing] should be thrownBy
      KafkaStreamSink(ConfigFactory.parseString("""{ "topic": "t" }"""), envConfig)
  }

  test("StreamingSinkBuilder creates a KafkaStreamSink for sink_type kafka") {
    spark // make sure a session is active
    StreamingSinkBuilder.createSink(envConfig, sinkConfig(), ConfigFactory.empty()) shouldBe a[KafkaStreamSink]
  }

  // ---------------------------------------------------------------- record projection

  test("json (auto, no value column): the whole row becomes a JSON value, no key") {
    val out = sink().toKafkaRecords(Orders.sample.toDF())
    out.columns shouldBe Array("value")
    out.schema("value").dataType shouldBe StringType
    out.as[String].collect().head shouldBe """{"order_id":"o1","customer_id":"c1","amount":50.0,"status":"NEW"}"""
  }

  test("json with key_expr and value_columns") {
    val out = sink(""""key_expr": "concat(customer_id, ':', order_id)", "value_columns": ["order_id", "amount"],""")
      .toKafkaRecords(Orders.sample.toDF())
    out.columns shouldBe Array("key", "value")
    out.as[(String, String)].collect().head shouldBe (("c1:o1", """{"order_id":"o1","amount":50.0}"""))
  }

  test("a non-string key expression is cast to string") {
    val out = sink(""""key_expr": "cast(amount as int)",""").toKafkaRecords(Orders.sample.toDF())
    out.schema("key").dataType shouldBe StringType
    out.select("key").as[String].collect().head shouldBe "50"
  }

  test("value_columns that do not exist fail with the available column list") {
    val ex = the[IllegalArgumentException] thrownBy
      sink(""""value_format": "json", "value_columns": ["order_id", "nope"],""").toKafkaRecords(Orders.sample.toDF())
    ex.getMessage should include("nope")
    ex.getMessage should include("customer_id")
  }

  test("JSON handles nested structs, nulls and column names with special characters") {
    val df = Seq(("a", Option.empty[String])).toDF("id", "maybe")
      .withColumn("nested", struct(lit(1).as("x"), lit("y").as("y")))
      .withColumn("odd.name", lit(true))
    sink(""""value_format": "json",""").toKafkaRecords(df).as[String].collect().head shouldBe
      """{"id":"a","nested":{"x":1,"y":"y"},"odd.name":true}"""
  }

  /** What the Kafka source produces: binary key/value plus the source topic/partition/offset. */
  def kafkaLikeDF = Seq(
    ("k1".getBytes, """{"order_id":"o1"}""".getBytes, "source_topic", 7, 10L),
    (null.asInstanceOf[Array[Byte]], """{"order_id":"o2"}""".getBytes, "source_topic", 7, 11L)
  ).toDF("key", "value", "topic", "partition", "offset")

  test("raw (auto with a value column): key/value are passed through, source topic/partition dropped") {
    val out = sink().toKafkaRecords(kafkaLikeDF)
    out.columns shouldBe Array("key", "value")
    out.schema("key").dataType shouldBe BinaryType
    out.schema("value").dataType shouldBe BinaryType
    val rows = out.collect()
    new String(rows(0).getAs[Array[Byte]]("value")) shouldBe """{"order_id":"o1"}"""
    rows(1).isNullAt(0) shouldBe true
  }

  test("raw with key_expr overrides the source key") {
    val out = sink(""""value_format": "raw", "key_expr": "cast(offset as string)",""").toKafkaRecords(kafkaLikeDF)
    out.select("key").as[String].collect() shouldBe Array("10", "11")
  }

  test("raw casts a non-string/binary value column to string") {
    val out = sink(""""value_format": "raw",""").toKafkaRecords(Seq((1, 42L)).toDF("id", "value"))
    out.schema("value").dataType shouldBe StringType
    out.as[String].collect() shouldBe Array("42")
  }

  test("raw without a value column fails clearly") {
    val ex = the[IllegalArgumentException] thrownBy
      sink(""""value_format": "raw",""").toKafkaRecords(Orders.sample.toDF())
    ex.getMessage should include("value")
  }

  test("json forced on a Kafka-shaped DataFrame serializes all its columns") {
    val out = sink(""""value_format": "json", "value_columns": ["topic", "partition", "offset"],""").toKafkaRecords(kafkaLikeDF)
    out.as[String].collect().head shouldBe """{"topic":"source_topic","partition":7,"offset":10}"""
  }

  test("headers are forwarded only when include_headers is true") {
    val withHeaders = kafkaLikeDF.withColumn("headers",
      array(struct(lit("trace").as("key"), lit("abc".getBytes).as("value"))))
    sink().toKafkaRecords(withHeaders).columns shouldBe Array("key", "value")
    sink(""""include_headers": "true",""").toKafkaRecords(withHeaders).columns shouldBe Array("key", "value", "headers")
    // asked for, but the DataFrame has none: silently skipped
    sink(""""include_headers": "true",""").toKafkaRecords(kafkaLikeDF).columns shouldBe Array("key", "value")
  }

  test("projection works on a streaming DataFrame") {
    val stream = memoryStream(Orders.sample: _*)
    val out = sink(""""key_expr": "order_id", "value_columns": ["amount"],""").toKafkaRecords(stream.toDF())
    out.isStreaming shouldBe true
    runStream(out).map(r => (r.getString(0), r.getString(1))) shouldBe Seq(
      ("o1", """{"amount":50.0}"""), ("o2", """{"amount":150.0}"""), ("o3", """{"amount":250.0}"""), ("o4", """{"amount":300.0}"""))
  }
}
