package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.unified_streaming_ingestion_framework.spark.components.sources.S3StreamSource
import com.unified_streaming_ingestion_framework.spark.{Order, Orders}
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient
import org.apache.avro.Schema
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import za.co.absa.abris.avro.functions.from_avro
import za.co.absa.abris.config.AbrisConfig

import java.nio.ByteBuffer
import scala.collection.JavaConverters._
import scala.util.Try

/**
 * Confluent Avro against the docker-compose broker and Schema Registry: registration, schema
 * versions, compatibility, Avro keys, and reading the data back the way a consumer would.
 * Deletes the subjects it registers.
 */
class KafkaAvroSinkIntegrationSpec extends AnyFunSuite with Matchers with LocalKafkaSupport {

  import spark.implicits._

  lazy val registry = new CachedSchemaRegistryClient(registryUrl, 100)

  def atest(name: String)(body: => Unit): Unit = itest(name) {
    assume(registryUp, s"Schema Registry $registryUrl not reachable")
    body
  }

  def versions(subject: String): Seq[Int] =
    Try(registry.getAllVersions(subject).asScala.map(_.intValue).toList).getOrElse(Nil)

  def latestSchema(subject: String): Schema =
    new Schema.Parser().parse(registry.getLatestSchemaMetadata(subject).getSchema)

  /** Decodes key/value with the latest registered schemas, as a Confluent consumer would. */
  def decodeValues(topic: String): DataFrame = readTopic(topic).select(
    from_avro(col("value"), AbrisConfig.fromConfluentAvro.downloadReaderSchemaByLatestVersion
      .andTopicNameStrategy(topic).usingSchemaRegistry(registryUrl)).as("r")).select("r.*")

  def avroSink(topic: String, extra: String = ""): KafkaStreamSink =
    sinkFor(topic, s""""value_format": "avro_confluent", $extra""")

  override protected def afterAll(): Unit = {
    try {
      if (registryUp) topicsCreated.flatMap(t => Seq(s"$t-value", s"$t-key")).foreach { subject =>
        Try(registry.deleteSubject(subject))
        Try(registry.deleteSubject(subject, true))
      }
    } finally super.afterAll()
  }

  val ordersAvsc: String =
    """{"type":"record","name":"Order","namespace":"com.example","fields":[
      |{"name":"order_id","type":["null","string"],"default":null},
      |{"name":"customer_id","type":["null","string"],"default":null},
      |{"name":"amount","type":"double"},
      |{"name":"status","type":["null","string"],"default":null}]}""".stripMargin.replace("\n", "")

  def quoted(s: String): String = "\"" + s.replace("\"", "\\\"") + "\""

  // ------------------------------------------------------------------------------------------

  atest("generated schema is registered under <topic>-value and the data decodes back") {
    val topic = newTopic("avro_gen")
    runToEnd(avroSink(topic, """"key_expr": "order_id","""), memoryStream(Orders.sample: _*).toDF())

    versions(s"$topic-value") shouldBe Seq(1)
    latestSchema(s"$topic-value").getFields.asScala.map(_.name) shouldBe Seq("order_id", "customer_id", "amount", "status")
    decodeValues(topic).as[Order].collect().sortBy(_.order_id) shouldBe Orders.sample.toArray
    // string key when key_format is not avro
    readTopic(topic).selectExpr("CAST(key AS STRING)").as[String].collect().sorted shouldBe Array("o1", "o2", "o3", "o4")
  }

  atest("messages use the Confluent wire format: magic byte 0 + the registered schema id") {
    val topic = newTopic("avro_wire")
    avroSink(topic).batchWrite(Orders.sample.toDF())
    val id = registry.getLatestSchemaMetadata(s"$topic-value").getId
    readTopic(topic).select("value").as[Array[Byte]].collect().foreach { bytes =>
      bytes(0) shouldBe 0.toByte
      ByteBuffer.wrap(bytes, 1, 4).getInt shouldBe id
    }
  }

  atest("a supplied avro_schema is registered as given (record name, defaults)") {
    val topic = newTopic("avro_given")
    runToEnd(avroSink(topic, s""""avro_schema": ${quoted(ordersAvsc)},"""), memoryStream(Orders.sample: _*).toDF())
    latestSchema(s"$topic-value").getFullName shouldBe "com.example.Order"
    decodeValues(topic).as[Order].collect().sortBy(_.order_id) shouldBe Orders.sample.toArray
  }

  atest("a supplied schema that does not match the data fails before anything is written") {
    val topic = newTopic("avro_mismatch")
    val wrong = ordersAvsc.replace("\"amount\",\"type\":\"double\"", "\"amount\",\"type\":\"boolean\"")
    val sink = avroSink(topic, s""""avro_schema": ${quoted(wrong)},""")
    an[Exception] should be thrownBy runToEnd(sink, memoryStream(Orders.sample: _*).toDF())
    readTopic(topic).count() shouldBe 0
  }

  atest("schema_version latest writes with the existing schema and registers nothing") {
    val topic = newTopic("avro_latest")
    avroSink(topic, s""""avro_schema": ${quoted(ordersAvsc)},""").batchWrite(Orders.sample.take(1).toDF())
    versions(s"$topic-value") shouldBe Seq(1)

    runToEnd(avroSink(topic, """"schema_version": "latest","""), memoryStream(Orders.sample.drop(1): _*).toDF())
    versions(s"$topic-value") shouldBe Seq(1)
    decodeValues(topic).as[Order].collect().sortBy(_.order_id) shouldBe Orders.sample.toArray
  }

  atest("schema_version with a number, and a missing subject fails with the subject name") {
    val topic = newTopic("avro_ver")
    avroSink(topic).batchWrite(Orders.sample.take(1).toDF())
    avroSink(topic, """"schema_version": "1",""").batchWrite(Orders.sample.drop(1).toDF())
    decodeValues(topic).count() shouldBe 4

    val missing = newTopic("avro_nosubject")
    val ex = the[IllegalStateException] thrownBy avroSink(missing, """"schema_version": "latest",""").batchWrite(Orders.sample.toDF())
    ex.getMessage should include(s"$missing-value")
  }

  atest("compatible evolution (a column dropped) registers version 2; same schema again does not") {
    val topic = newTopic("avro_evolve")
    avroSink(topic).batchWrite(Orders.sample.toDF())
    avroSink(topic).batchWrite(Orders.sample.toDF())            // same schema -> same version
    versions(s"$topic-value") shouldBe Seq(1)
    avroSink(topic).batchWrite(Orders.sample.toDF().drop("status"))
    versions(s"$topic-value") shouldBe Seq(1, 2)
  }

  atest("incompatible changes are rejected by the registry (BACKWARD): type change, or a new field with no default") {
    val topic = newTopic("avro_incompat")
    avroSink(topic).batchWrite(Orders.sample.toDF())

    val typeChange = the[IllegalStateException] thrownBy
      avroSink(topic).batchWrite(Orders.sample.toDF().withColumn("amount", col("amount").cast("string")))
    typeChange.getMessage should include(s"$topic-value")

    // Spark-generated schemas give new nullable fields no default, so adding a column is not BACKWARD compatible.
    an[IllegalStateException] should be thrownBy
      avroSink(topic).batchWrite(Orders.sample.toDF().withColumn("channel", org.apache.spark.sql.functions.lit("web")))
    versions(s"$topic-value") shouldBe Seq(1)
  }

  atest("Avro key from key_columns is registered under <topic>-key") {
    val topic = newTopic("avro_key")
    runToEnd(avroSink(topic, """"key_format": "avro_confluent", "key_columns": ["customer_id", "order_id"],"""),
      memoryStream(Orders.sample: _*).toDF())

    latestSchema(s"$topic-key").getFields.asScala.map(_.name) shouldBe Seq("customer_id", "order_id")
    readTopic(topic).select(from_avro(col("key"), AbrisConfig.fromConfluentAvro.downloadReaderSchemaByLatestVersion
      .andTopicNameStrategy(topic, isKey = true).usingSchemaRegistry(registryUrl)).as("k"))
      .select("k.order_id").as[String].collect().sorted shouldBe Array("o1", "o2", "o3", "o4")
  }

  atest("Avro key from key_expr is a primitive Avro value; JSON value with an Avro key also works") {
    val topic = newTopic("avro_key_expr")
    sinkFor(topic, """"value_format": "json", "key_format": "avro_confluent", "key_expr": "order_id",""")
      .batchWrite(Orders.sample.toDF())
    latestSchema(s"$topic-key").getType shouldBe Schema.Type.UNION   // nullable string column -> ["string","null"]
    versions(s"$topic-value") shouldBe Nil
    readTopic(topic).select(from_avro(col("key"), AbrisConfig.fromConfluentAvro.downloadReaderSchemaByLatestVersion
      .andTopicNameStrategy(topic, isKey = true).usingSchemaRegistry(registryUrl)).as("k"))
      .as[String].collect().sorted shouldBe Array("o1", "o2", "o3", "o4")
  }

  atest("JSON Kafka -> Avro Kafka: parse, then re-encode as Confluent Avro") {
    val source = newTopic("json_src", partitions = 2)
    val target = newTopic("avro_dst")
    sinkFor(source, """"key_expr": "order_id",""").batchWrite(Orders.sample.toDF())

    val parsed = streamTopic(source).selectExpr(
      "from_json(CAST(value AS STRING), 'order_id STRING, customer_id STRING, amount DOUBLE, status STRING') AS r").select("r.*")
    runToEnd(avroSink(target, """"key_expr": "order_id", "avro_record_name": "Order", "avro_record_namespace": "com.acme","""), parsed)

    latestSchema(s"$target-value").getFullName shouldBe "com.acme.Order"
    decodeValues(target).as[Order].collect().sortBy(_.order_id) shouldBe Orders.sample.toArray
  }

  atest("files -> Confluent Avro Kafka") {
    val path = tempPath("avro_landing")
    Orders.sample.toDF().coalesce(1).write.json(path)
    val target = newTopic("avro_files")
    val df = S3StreamSource(com.typesafe.config.ConfigFactory.parseString(
      s"""{ "source_type": "s3", "format": "json", "path": "$path",
         |  "schema": "order_id STRING, customer_id STRING, amount DOUBLE, status STRING" }""".stripMargin)).read(spark)
    runToEnd(avroSink(target), df)
    decodeValues(target).as[Order].collect().sortBy(_.order_id) shouldBe Orders.sample.toArray
  }

  atest("an unreachable registry fails at start with the registry URL in the message") {
    val topic = newTopic("avro_noreg")
    val ex = the[IllegalStateException] thrownBy
      avroSink(topic, """"schema_registry_url": "http://localhost:1",""").batchWrite(Orders.sample.toDF())
    ex.getMessage should include("http://localhost:1")
  }
}
