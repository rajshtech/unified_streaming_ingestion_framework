package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.{Config, ConfigFactory}
import com.unified_streaming_ingestion_framework.spark.SparkTestSession
import org.apache.kafka.clients.admin.{AdminClient, NewTopic}
import org.apache.spark.sql.DataFrame
import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite

import java.io.File
import java.net.{InetSocketAddress, Socket, URL}
import java.util.{Collections, Properties, UUID}
import scala.collection.JavaConverters._
import scala.util.Try

object IntegrationTest extends Tag("IntegrationTest")

/**
 * Access to the docker-compose stack: the broker (localhost:9092, SASL/PLAIN, credentials from
 * src/main/resources/config_secrets) and Schema Registry. Tests declared with `itest` are tagged
 * IntegrationTest and cancelled when the broker is not up. Topics made with `newTopic` are deleted afterwards.
 */
trait LocalKafkaSupport extends SparkTestSession { self: AnyFunSuite =>

  import spark.implicits._

  lazy val secrets: Config = ConfigFactory.parseFile(new File("src/main/resources/config_secrets"))
  lazy val brokers: String = Try(secrets.getString("kafka_sasl_bootstrap_servers")).getOrElse("localhost:9092")
  lazy val registryUrl: String = Try(secrets.getString("kafka_schema_registry")).getOrElse("http://localhost:8081")

  lazy val envConfig: Config = ConfigFactory.parseString(
    s"""{
       |  "kafka_configs": { "kafka_sasl_bootstrap_servers": "$brokers", "kafka_schema_registry": "$registryUrl" },
       |  "kafka": { "username": "${secrets.getString("kafka_user")}", "password": "${secrets.getString("kafka_pwd")}" }
       |}""".stripMargin)

  lazy val jaas: String = "org.apache.kafka.common.security.plain.PlainLoginModule required " +
    s"""username="${secrets.getString("kafka_user")}" password="${secrets.getString("kafka_pwd")}";"""

  lazy val authOptions: Map[String, String] = Map(
    "kafka.bootstrap.servers" -> brokers,
    "kafka.security.protocol" -> "SASL_PLAINTEXT",
    "kafka.sasl.mechanism" -> "PLAIN",
    "kafka.sasl.jaas.config" -> jaas)

  def brokerUp: Boolean = new File("src/main/resources/config_secrets").exists() && Try {
    val Array(host, port) = brokers.split(",").head.split(":")
    val socket = new Socket()
    try socket.connect(new InetSocketAddress(host, port.toInt), 2000) finally socket.close()
  }.isSuccess

  def registryUp: Boolean = Try {
    val conn = new URL(s"$registryUrl/subjects").openConnection()
    conn.setConnectTimeout(2000)
    conn.getInputStream.close()
  }.isSuccess

  def itest(name: String)(body: => Unit): Unit = test(name, IntegrationTest) {
    assume(brokerUp, s"Kafka broker $brokers not reachable - start it with `docker compose up -d`")
    body
  }

  private val createdTopics = scala.collection.mutable.ListBuffer[String]()

  def withAdmin[T](f: AdminClient => T): T = {
    val props = new Properties()
    authOptions.foreach { case (k, v) => props.put(k.stripPrefix("kafka."), v) }
    val admin = AdminClient.create(props)
    try f(admin) finally admin.close()
  }

  def newTopic(prefix: String, partitions: Int = 1): String = {
    val topic = s"it_${prefix}_${UUID.randomUUID().toString.take(8)}"
    withAdmin(_.createTopics(Collections.singleton(new NewTopic(topic, partitions, 1.toShort))).all().get())
    createdTopics += topic
    topic
  }

  def topicsCreated: Seq[String] = createdTopics.toList

  override protected def afterAll(): Unit = {
    try {
      if (createdTopics.nonEmpty) Try(withAdmin(_.deleteTopics(createdTopics.asJava).all().get()))
    } finally super.afterAll()
  }

  def sinkFor(topic: String, extra: String = ""): KafkaStreamSink = KafkaStreamSink(ConfigFactory.parseString(
    s"""{
       |  "sink_type": "kafka", "topic": "$topic", "checkpoint_path": "${tempPath("cp")}",
       |  "kafka_ssl_enabled": "true", "kafka_security_protocol": "SASL_PLAINTEXT", "sasl_mechanism": "PLAIN",
       |  "write_options": { "kafka.acks": "all" },
       |  $extra
       |}""".stripMargin), envConfig)

  /** Batch-reads the whole topic. */
  def readTopic(topic: String): DataFrame = spark.read.format("kafka").options(authOptions)
    .option("subscribe", topic).option("startingOffsets", "earliest").option("endingOffsets", "latest")
    .option("includeHeaders", "true").load()

  def keyValues(topic: String): Seq[(String, String)] = readTopic(topic)
    .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)").as[(String, String)].collect().toSeq.sortBy(_._2)

  /** Streams a topic from the beginning. */
  def streamTopic(topic: String): DataFrame = spark.readStream.format("kafka").options(authOptions)
    .option("subscribe", topic).option("startingOffsets", "earliest").option("includeHeaders", "true").load()

  def runToEnd(sink: KafkaStreamSink, df: DataFrame): Unit = {
    val query = sink.write(df)
    try query.processAllAvailable() finally query.stop()
    query.exception.foreach(e => throw e)
  }
}
