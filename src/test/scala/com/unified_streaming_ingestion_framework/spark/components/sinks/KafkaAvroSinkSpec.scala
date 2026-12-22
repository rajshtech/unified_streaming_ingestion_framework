package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.{Config, ConfigFactory}
import com.unified_streaming_ingestion_framework.spark.{Order, Orders, SparkTestSession}
import org.apache.avro.Schema
import org.apache.spark.sql.avro.functions.from_avro
import org.apache.spark.sql.functions.{col, lit, struct}
import org.apache.spark.sql.types.BinaryType
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}

/** Avro options of the Kafka sink that need no broker or registry: config parsing and plain Avro encoding. */
class KafkaAvroSinkSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  val ordersAvsc: String =
    """{"type":"record","name":"Order","namespace":"com.example","fields":[
      |{"name":"order_id","type":["null","string"],"default":null},
      |{"name":"customer_id","type":["null","string"],"default":null},
      |{"name":"amount","type":"double"},
      |{"name":"status","type":["null","string"],"default":null}]}""".stripMargin.replace("\n", "")

  val envConfig: Config = ConfigFactory.parseString(
    """{
      |  "kafka_configs": { "kafka_sasl_bootstrap_servers": "b:9092", "kafka_schema_registry": "http://env-registry:8081" },
      |  "kafka": { "username": "alice", "password": "s3cret" }
      |}""".stripMargin)

  def sink(extra: String, env: Config = envConfig): KafkaStreamSink = KafkaStreamSink(ConfigFactory.parseString(
    s"""{ "topic": "orders.v1", "checkpoint_path": "/tmp/cp", $extra }"""), env)

  /** HOCON-quoted inline schema. */
  def quoted(s: String): String = "\"" + s.replace("\"", "\\\"") + "\""

  // ---------------------------------------------------------------- config

  test("avro and avro_confluent value formats and the avro_confluent key format are accepted") {
    sink(""""value_format": "AVRO_CONFLUENT"""").config.valueFormat shouldBe "avro_confluent"
    sink(""""value_format": "avro"""").config.valueFormat shouldBe "avro"
    sink(""""key_format": "avro_confluent", "key_columns": ["order_id"]""").config.keyFormat shouldBe "avro_confluent"
    an[IllegalArgumentException] should be thrownBy sink(""""key_format": "protobuf"""")
  }

  test("registry URL comes from envConfig.kafka_configs.kafka_schema_registry, or target.schema_registry_url") {
    sink(""""value_format": "avro_confluent"""").config.avro.registryConfig shouldBe
      Map("schema.registry.url" -> "http://env-registry:8081")
    sink(""""value_format": "avro_confluent", "schema_registry_url": "http://other:8081"""")
      .config.avro.registryConfig("schema.registry.url") shouldBe "http://other:8081"
  }

  test("Confluent Avro without any registry URL fails clearly; plain Avro does not need one") {
    val noRegistry = ConfigFactory.parseString("""{ "kafka_configs": { "kafka_sasl_bootstrap_servers": "b:9092" } }""")
    val ex = the[IllegalArgumentException] thrownBy sink(""""value_format": "avro_confluent"""", noRegistry)
    ex.getMessage should include("schema_registry_url")
    sink(""""value_format": "avro"""", noRegistry).config.avro.registryConfig shouldBe empty
    an[IllegalArgumentException] should be thrownBy
      sink(""""key_format": "avro_confluent", "key_expr": "order_id"""", noRegistry)
  }

  test("registry basic auth and truststore are added when envConfig has them") {
    val env = envConfig.withFallback(ConfigFactory.parseString(
      """{ "basic_auth_credentials_source": "USER_INFO", "kafka_dr": { "username": "bob", "password": "pw" },
        |  "schema_registry_truststore_location": "/certs/ts.jks", "schema_registry_truststore_password": "tpw" }""".stripMargin))
    val registry = sink(""""value_format": "avro_confluent"""", env).config.avro.registryConfig
    registry("basic.auth.credentials.source") shouldBe "USER_INFO"
    registry("basic.auth.user.info") shouldBe "alice:s3cret"
    registry("schema.registry.ssl.truststore.location") shouldBe "/certs/ts.jks"
    registry("schema.registry.ssl.truststore.password") shouldBe "tpw"
    sink(""""value_format": "avro_confluent", "credentials_key": "kafka_dr"""", env)
      .config.avro.registryConfig("basic.auth.user.info") shouldBe "bob:pw"
  }

  test("avro_schema accepts inline JSON or a file path, and is validated") {
    sink(s""""value_format": "avro_confluent", "avro_schema": ${quoted(ordersAvsc)}""")
      .config.avro.valueSchema.map(new Schema.Parser().parse(_).getFullName) shouldBe Some("com.example.Order")

    val file = Paths.get(tempPath("schema") + ".avsc")
    Files.write(file, ordersAvsc.getBytes("UTF-8"))
    val path = file.toString.replace('\\', '/')
    sink(s""""value_format": "avro_confluent", "avro_schema": "$path"""")
      .config.avro.valueSchema.map(new Schema.Parser().parse(_).getName) shouldBe Some("Order")

    the[IllegalArgumentException].thrownBy(
      sink(""""value_format": "avro_confluent", "avro_schema": "{\"type\": \"record\"}"""")).getMessage should include("not a valid Avro schema")
    the[IllegalArgumentException].thrownBy(
      sink(""""value_format": "avro_confluent", "avro_schema": "/no/such/file.avsc"""")).getMessage should include("Cannot read")
  }

  test("schema_version must be latest or a number, and excludes avro_schema") {
    sink(""""value_format": "avro_confluent", "schema_version": "latest"""").config.avro.valueSchemaVersion shouldBe Some("latest")
    sink(""""value_format": "avro_confluent", "schema_version": "3"""").config.avro.valueSchemaVersion shouldBe Some("3")
    an[IllegalArgumentException] should be thrownBy sink(""""value_format": "avro_confluent", "schema_version": "newest"""")
    an[IllegalArgumentException] should be thrownBy
      sink(s""""value_format": "avro_confluent", "schema_version": "1", "avro_schema": ${quoted(ordersAvsc)}""")
    an[IllegalArgumentException] should be thrownBy
      sink(""""key_format": "avro_confluent", "key_expr": "order_id", "key_schema_version": "x"""")
  }

  test("plain avro cannot use schema_version (there is no registry)") {
    an[IllegalArgumentException] should be thrownBy sink(""""value_format": "avro", "schema_version": "latest"""")
  }

  test("an Avro key needs key_columns or key_expr") {
    an[IllegalArgumentException] should be thrownBy sink(""""key_format": "avro_confluent"""")
    sink(""""key_format": "avro_confluent", "key_expr": "order_id"""").config.keyExpr shouldBe Some("order_id")
  }

  test("record name and namespace for generated schemas") {
    KafkaStreamSink.avroName("orders.v1-out") shouldBe "orders_v1_out"
    KafkaStreamSink.avroName("1topic") shouldBe "_1topic"
    val s = sink(""""value_format": "avro", "avro_record_name": "Order", "avro_record_namespace": "com.acme"""")
    s.config.avro.recordName shouldBe Some("Order")
    s.config.avro.recordNamespace shouldBe "com.acme"
  }

  // ---------------------------------------------------------------- schema generation

  test("generated schema: record named after the topic, nullable columns become unions with null") {
    val df = Orders.sample.toDF()
    val schema = new Schema.Parser().parse(
      sink(""""value_format": "avro"""").generateAvroSchema(df.schema, nullable = false, isKey = false))
    schema.getFullName shouldBe "com.unified_streaming_ingestion_framework.orders_v1"
    schema.getField("order_id").schema().getType shouldBe Schema.Type.UNION
    schema.getField("amount").schema().getType shouldBe Schema.Type.DOUBLE
  }

  test("generated key schemas get a _key suffix, so key and value records never clash") {
    val df = Orders.sample.toDF().select("order_id")
    new Schema.Parser().parse(sink(""""value_format": "avro"""").generateAvroSchema(df.schema, nullable = false, isKey = true))
      .getName shouldBe "orders_v1_key"
  }

  test("a column name that is not a valid Avro name fails with a hint") {
    val df = Seq(1).toDF("bad-name")
    val ex = the[IllegalArgumentException] thrownBy
      sink(""""value_format": "avro"""").generateAvroSchema(df.schema, nullable = false, isKey = false)
    ex.getMessage should include("rename columns")
  }

  // ---------------------------------------------------------------- plain Avro encoding

  def decode(encoded: org.apache.spark.sql.DataFrame, schema: String) =
    encoded.select(from_avro(col("value"), schema).as("r")).select("r.*").as[Order].collect().sortBy(_.order_id)

  test("plain avro with a generated schema round-trips every row") {
    val s = sink(""""value_format": "avro", "key_expr": "order_id"""")
    val df = Orders.sample.toDF()
    val out = s.toKafkaRecords(df)
    out.columns shouldBe Array("key", "value")
    out.schema("value").dataType shouldBe BinaryType
    decode(out, s.generateAvroSchema(df.schema, nullable = false, isKey = false)) shouldBe Orders.sample.toArray
  }

  test("plain avro with a supplied schema") {
    val s = sink(s""""value_format": "avro", "avro_schema": ${quoted(ordersAvsc)}""")
    decode(s.toKafkaRecords(Orders.sample.toDF()), ordersAvsc) shouldBe Orders.sample.toArray
  }

  test("value_columns limits what goes into the Avro record") {
    val s = sink(""""value_format": "avro", "value_columns": ["order_id", "amount"]""")
    val df = Orders.sample.toDF()
    val schema = s.generateAvroSchema(df.select("order_id", "amount").schema, nullable = false, isKey = false)
    s.toKafkaRecords(df).select(from_avro(col("value"), schema).as("r")).select("r.order_id", "r.amount")
      .as[(String, Double)].collect().sortBy(_._1).head shouldBe (("o1", 50.0))
  }

  test("nested structs, arrays, timestamps and decimals are encoded") {
    val df = Seq(("a", 1)).toDF("id", "n")
      .withColumn("nested", struct(lit(1).as("x"), lit("y").as("y")))
      .withColumn("tags", org.apache.spark.sql.functions.array(lit("t1"), lit("t2")))
      .withColumn("ts", lit(java.sql.Timestamp.valueOf("2026-12-21 10:00:00")))
      .withColumn("price", lit(BigDecimal("12.34")).cast("decimal(10,2)"))
    val s = sink(""""value_format": "avro"""")
    val schema = s.generateAvroSchema(df.schema, nullable = false, isKey = false)
    val row = s.toKafkaRecords(df).select(from_avro(col("value"), schema).as("r")).select("r.*").head()
    row.getAs[org.apache.spark.sql.Row]("nested").getInt(0) shouldBe 1
    row.getSeq[String](row.fieldIndex("tags")) shouldBe Seq("t1", "t2")
    row.getAs[java.sql.Timestamp]("ts") shouldBe java.sql.Timestamp.valueOf("2026-12-21 10:00:00")
    row.getAs[java.math.BigDecimal]("price") shouldBe new java.math.BigDecimal("12.34")
  }

  test("plain avro works on a streaming DataFrame") {
    val s = sink(""""value_format": "avro"""")
    val stream = memoryStream(Orders.sample: _*)
    val schema = s.generateAvroSchema(Orders.sample.toDF().schema, nullable = false, isKey = false)
    val decoded = s.toKafkaRecords(stream.toDF()).select(from_avro(col("value"), schema).as("r")).select("r.order_id")
    runStream(decoded).map(_.getString(0)).sorted shouldBe Seq("o1", "o2", "o3", "o4")
  }
}
