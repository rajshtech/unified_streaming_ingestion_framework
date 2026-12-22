package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil
import com.unified_streaming_ingestion_framework.spark.components.utils.CommonUtils.getReadOrWriteStreamOptions
import org.apache.avro.Schema
import org.apache.spark.sql.avro.SchemaConverters
import org.apache.spark.sql.functions.{col, expr, struct, to_json}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.{BinaryType, DataType, StringType}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.slf4j.{Logger, LoggerFactory}
import za.co.absa.abris.avro.functions.to_avro
import za.co.absa.abris.config.{AbrisConfig, ToAvroConfig}

import scala.collection.JavaConverters.asScalaBufferConverter
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.SECONDS
import scala.util.control.NonFatal

/**
 * Avro settings for [[KafkaStreamSink]], used when `value_format` is `avro` / `avro_confluent`
 * or `key_format` is `avro_confluent`.
 *
 * Where the writer schema comes from, per key and value:
 *  - neither `schema` nor `schemaVersion` set: generated from the DataFrame, and for Confluent Avro
 *    registered under `<topic>-value` / `<topic>-key` (topic-name strategy);
 *  - `schema` set (inline .avsc JSON or a path to an .avsc file): that schema, registered the same way;
 *  - `schemaVersion` set (`latest` or a number): downloaded from the registry, nothing is registered.
 *
 * @param registryConfig  Schema Registry client settings (schema.registry.url, basic auth, truststore).
 * @param valueSchema     resolved .avsc text for the value, if given.
 * @param valueSchemaVersion `latest` or a version number to download for the value.
 * @param keySchema       resolved .avsc text for the key, if given.
 * @param keySchemaVersion `latest` or a version number to download for the key.
 * @param recordName      record name for generated schemas (default: the topic, made a valid Avro name).
 * @param recordNamespace namespace for generated schemas.
 */
case class AvroSinkSettings(
                             registryConfig: Map[String, String] = Map.empty,
                             valueSchema: Option[String] = None,
                             valueSchemaVersion: Option[String] = None,
                             keySchema: Option[String] = None,
                             keySchemaVersion: Option[String] = None,
                             recordName: Option[String] = None,
                             recordNamespace: String = AvroSinkSettings.defaultNamespace
                           )

object AvroSinkSettings {
  val defaultNamespace = "com.unified_streaming_ingestion_framework"
}

/**
 * Settings for [[KafkaStreamSink]].
 *
 * @param topic          target topic.
 * @param checkpointPath streaming checkpoint location.
 * @param triggerSeconds micro-batch interval, used when `triggerOnce` is false.
 * @param triggerOnce    true = process everything available, then stop (Trigger.AvailableNow).
 * @param valueFormat    how each row becomes a Kafka record value:
 *                       `auto` (default) - `raw` if the DataFrame has a `value` column, otherwise `json`;
 *                       `json` - the row (or `valueColumns`) serialized with to_json;
 *                       `raw`  - the existing `value` column is sent as is (string or binary);
 *                       `avro_confluent` - Confluent Avro (magic byte + schema id + Avro), schema in Schema Registry;
 *                       `avro` - plain Avro binary, no registry and no schema id in the message.
 * @param keyExpr        optional SQL expression for the record key, e.g. "order_id" or
 *                       "concat(customer_id, '-', order_id)". In raw mode an existing `key` column
 *                       is used when this is not set. No key = Kafka's default partitioner.
 * @param valueColumns   optional columns to put in the JSON / Avro value; default is every column.
 * @param includeHeaders send the `headers` column (array<struct<key:string,value:binary>>) when present.
 * @param kafkaOptions   producer options handed to Spark's Kafka sink (kafka.bootstrap.servers,
 *                       security settings, kafka.max.request.size, anything from write_options).
 * @param keyFormat      `string` (default): the key is a string; `avro_confluent`: the key is Confluent Avro.
 * @param keyColumns     for an Avro key: columns that make up the key record (else `keyExpr` is encoded as is).
 * @param avro           Avro / Schema Registry settings.
 */
case class KafkaSinkConfig(
                            topic: String,
                            checkpointPath: String,
                            triggerSeconds: Long,
                            triggerOnce: Boolean,
                            valueFormat: String,
                            keyExpr: Option[String],
                            valueColumns: Option[Seq[String]],
                            includeHeaders: Boolean,
                            kafkaOptions: Map[String, String],
                            keyFormat: String = "string",
                            keyColumns: Option[Seq[String]] = None,
                            avro: AvroSinkSettings = AvroSinkSettings()
                          )

/**
 * Writes a streaming DataFrame to a Kafka topic, whatever the source (Kafka, S3/files, Delta...).
 *
 * Spark's Kafka sink only understands the columns key, value, headers, topic and partition, and it
 * routes a row to the `partition` column's partition when that column exists. A DataFrame read from
 * Kafka carries the *source* topic/partition, so passing it straight through would send every record
 * to the same partition number of the target topic (and fail if the target has fewer partitions).
 * [[toKafkaRecords]] therefore always projects down to key / value / headers, and the target topic is
 * set with the `topic` option.
 *
 * With Confluent Avro the schema is registered (or looked up) once, when the query starts, on the
 * driver. The registry's compatibility rules apply: a schema that is not compatible with the subject's
 * latest version is rejected and the query fails to start.
 */
class KafkaStreamSink(val config: KafkaSinkConfig) extends StreamingSink {

  @transient lazy val log: Logger = LoggerFactory.getLogger(this.getClass)

  override val sourceFormat: String = "kafka"
  override val targetPath: String = config.topic
  override val checkpointPath: String = config.checkpointPath
  override val triggerSeconds: Long = config.triggerSeconds
  override val writeStreamOptions: Map[String, String] = config.kafkaOptions

  val trigger: Trigger =
    if (config.triggerOnce) Trigger.AvailableNow()
    else Trigger.ProcessingTime(config.triggerSeconds, SECONDS)

  /** ToAvroConfig per (key?, Spark type): registers / downloads once, not on every micro-batch. */
  @transient private lazy val avroConfigs = TrieMap.empty[(Boolean, String), ToAvroConfig]

  log.info(s"Kafka sink - topic: ${config.topic}, brokers: ${getBrokers}, value format: ${config.valueFormat}, " +
    s"key format: ${config.keyFormat}")

  def getBrokers: String = config.kafkaOptions.getOrElse("kafka.bootstrap.servers", "")

  def getTopic: String = config.topic

  override def getSinkLocation: String = s"kafka topic ${config.topic}"

  override def write(dataFrame: DataFrame): StreamingQuery = {
    toKafkaRecords(dataFrame)
      .writeStream
      .format(sourceFormat)
      .options(writeStreamOptions)
      .option("topic", config.topic)
      .option("checkpointLocation", checkpointPath)
      .outputMode("append")
      .trigger(trigger)
      .start()
  }

  /** Used by StreamingSink.write(dataFrame, transformer), which writes each micro-batch with foreachBatch. */
  override def batchWrite(dataFrame: DataFrame): Unit = {
    toKafkaRecords(dataFrame)
      .write
      .format(sourceFormat)
      .options(writeStreamOptions)
      .option("topic", config.topic)
      .save()
  }

  /**
   * Turns any DataFrame into the key / value (/ headers) shape the Kafka sink expects.
   * Works on both streaming and batch DataFrames.
   */
  def toKafkaRecords(dataFrame: DataFrame): DataFrame = {
    val columns = dataFrame.columns.toSet
    val format = resolveValueFormat(columns)

    val value: Column = format match {
      case "raw" =>
        if (!columns.contains("value"))
          throw new IllegalArgumentException(
            s"value_format 'raw' needs a 'value' column, found: ${dataFrame.columns.mkString(", ")}")
        asStringOrBinary(dataFrame, "value")
      case "json" =>
        to_json(valueStruct(dataFrame))
      case "avro" | "avro_confluent" =>
        val record = valueStruct(dataFrame)
        to_avro(record, avroConfig(isKey = false, typeOf(dataFrame, record), format))
    }

    val key: Option[Column] = config.keyFormat match {
      case "avro_confluent" =>
        val keyColumn = config.keyColumns match {
          case Some(cols) =>
            checkColumns(dataFrame, cols, "key_columns")
            struct(cols.map(c => col(s"`$c`")): _*)
          case None => expr(config.keyExpr.get)
        }
        Some(to_avro(keyColumn, avroConfig(isKey = true, typeOf(dataFrame, keyColumn), "avro_confluent")))
      case _ =>
        config.keyExpr match {
          case Some(keyExpression) => Some(expr(keyExpression).cast(StringType))
          case None if format == "raw" && columns.contains("key") => Some(asStringOrBinary(dataFrame, "key"))
          case None => None
        }
    }

    val headers: Option[Column] =
      if (config.includeHeaders && columns.contains("headers")) Some(col("headers")) else None

    val output = key.map(_.as("key")).toSeq ++ Seq(value.as("value")) ++ headers.map(_.as("headers")).toSeq
    dataFrame.select(output: _*)
  }

  private[sinks] def resolveValueFormat(columns: Set[String]): String = config.valueFormat match {
    case "auto" => if (columns.contains("value")) "raw" else "json"
    case other => other
  }

  /** The value as a struct of `value_columns` (default: every column). */
  private def valueStruct(dataFrame: DataFrame): Column = {
    val selected = config.valueColumns.getOrElse(dataFrame.columns.toSeq)
    checkColumns(dataFrame, selected, "value_columns")
    struct(selected.map(c => col(s"`$c`")): _*)
  }

  private def checkColumns(dataFrame: DataFrame, wanted: Seq[String], setting: String): Unit = {
    val missing = wanted.filterNot(dataFrame.columns.contains)
    if (missing.nonEmpty)
      throw new IllegalArgumentException(
        s"$setting not found in the DataFrame: ${missing.mkString(", ")}; available: ${dataFrame.columns.mkString(", ")}")
  }

  /** Data type and nullability of a column expression over this DataFrame (analysis only, no data read). */
  private def typeOf(dataFrame: DataFrame, column: Column): (DataType, Boolean) = {
    val field = dataFrame.select(column).schema.head
    (field.dataType, field.nullable)
  }

  /** Builds (and caches) the ABRiS config: registers, downloads or provides the writer schema. */
  private[sinks] def avroConfig(isKey: Boolean, sparkType: (DataType, Boolean), format: String): ToAvroConfig = {
    val (dataType, nullable) = sparkType
    avroConfigs.getOrElseUpdate((isKey, s"$format|$nullable|${dataType.json}"), {
      val avroSettings = config.avro
      val (givenSchema, version) =
        if (isKey) (avroSettings.keySchema, avroSettings.keySchemaVersion)
        else (avroSettings.valueSchema, avroSettings.valueSchemaVersion)
      val subject = s"${config.topic}-${if (isKey) "key" else "value"}"

      def writerSchema: String = givenSchema.getOrElse {
        val generated = generateAvroSchema(dataType, nullable, isKey)
        log.info(s"Generated Avro schema for $subject: $generated")
        generated
      }

      val result = try {
        (format, version) match {
          case ("avro", _) =>
            AbrisConfig.toSimpleAvro.provideSchema(writerSchema)
          case ("avro_confluent", Some(v)) =>
            val fragment = AbrisConfig.toConfluentAvro
            val strategy =
              if (v.equalsIgnoreCase("latest")) fragment.downloadSchemaByLatestVersion
              else fragment.downloadSchemaByVersion(v.toInt)
            strategy.andTopicNameStrategy(config.topic, isKey).usingSchemaRegistry(avroSettings.registryConfig)
          case ("avro_confluent", None) =>
            AbrisConfig.toConfluentAvro
              .provideAndRegisterSchema(writerSchema)
              .usingTopicNameStrategy(config.topic, isKey)
              .usingSchemaRegistry(avroSettings.registryConfig)
        }
      } catch {
        case NonFatal(e) =>
          val action = version.map(v => s"download version $v of").getOrElse("register the schema for")
          throw new IllegalStateException(
            s"Kafka sink could not $action subject '$subject' in Schema Registry " +
              s"${avroSettings.registryConfig.getOrElse(AbrisConfig.SCHEMA_REGISTRY_URL, "")}: ${e.getMessage}", e)
      }
      log.info(s"Writing $format for subject $subject (" +
        version.map(v => s"existing schema version $v").getOrElse(if (format == "avro") "no registry" else "schema registered") + ")")
      result
    })
  }

  /** Avro schema for a Spark type, via spark-avro's converter. Records get a valid Avro name. */
  private[sinks] def generateAvroSchema(dataType: DataType, nullable: Boolean, isKey: Boolean): String = {
    val baseName = config.avro.recordName.getOrElse(KafkaStreamSink.avroName(config.topic))
    val recordName = if (isKey) s"${baseName}_key" else baseName
    try SchemaConverters.toAvroType(dataType, nullable, recordName, config.avro.recordNamespace).toString
    catch {
      case NonFatal(e) =>
        throw new IllegalArgumentException(
          s"Cannot build an Avro schema for ${dataType.simpleString} (Avro field names must match [A-Za-z_][A-Za-z0-9_]*; " +
            s"rename columns in a transform, or supply avro_schema): ${e.getMessage}", e)
    }
  }

  /** Kafka accepts string or binary key/value; anything else is cast to string. */
  private def asStringOrBinary(dataFrame: DataFrame, column: String): Column =
    dataFrame.schema(column).dataType match {
      case StringType | BinaryType => col(column)
      case _ => col(column).cast(StringType)
    }
}

object KafkaStreamSink {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)

  val defaultMaxRequestSize = "10485760"
  val supportedValueFormats = Set("auto", "json", "raw", "avro", "avro_confluent")
  val supportedKeyFormats = Set("string", "avro_confluent")

  def apply(config: KafkaSinkConfig): KafkaStreamSink = new KafkaStreamSink(config)

  /**
   * Builds the sink from the `target` block of a pipeline config:
   * {{{
   * "target": {
   *   "sink_type": "kafka",
   *   "topic": "orders_out",
   *   "checkpoint_path": "s3a://lake/orders_out/_checkpoint",
   *   "trigger_once": "false",              # true = AvailableNow
   *   "trigger_seconds": "10",
   *   "value_format": "auto",               # auto | json | raw | avro | avro_confluent
   *   "key_expr": "order_id",               # optional
   *   "value_columns": ["order_id", "amount"], # optional, json / avro
   *   "include_headers": "false",
   *   "bootstrap_servers": "host:9092",     # optional, default envConfig.kafka_configs.kafka_sasl_bootstrap_servers
   *   "kafka_ssl_enabled": "true",          # SASL auth, same meaning as on the Kafka source
   *   "kafka_security_protocol": "SASL_SSL",
   *   "sasl_mechanism": "PLAIN",
   *   "credentials_key": "kafka",           # envConfig.<credentials_key>.username / password
   *   "max_request_size": "10485760",
   *   "write_options": { "kafka.acks": "all", "kafka.compression.type": "lz4" },
   *
   *   # Avro (value_format avro / avro_confluent, key_format avro_confluent)
   *   "schema_registry_url": "http://registry:8081",  # default envConfig.kafka_configs.kafka_schema_registry
   *   "avro_schema": "/path/orders.avsc",   # or inline JSON; omit to generate from the DataFrame
   *   "schema_version": "latest",           # instead of avro_schema: use an existing version, register nothing
   *   "avro_record_name": "Order",          # generated schemas only
   *   "avro_record_namespace": "com.example",
   *   "key_format": "string",               # string | avro_confluent
   *   "key_columns": ["order_id"],          # Avro key record; or key_expr for a single value
   *   "key_avro_schema": "...", "key_schema_version": "latest"
   * }
   * }}}
   * Registry basic auth is added when envConfig has basic_auth_credentials_source (user/password from
   * envConfig.<credentials_key>), and a truststore when envConfig has schema_registry_truststore_location.
   */
  def apply(sinkConfig: Config, envConfig: Config): KafkaStreamSink = {
    val valueFormat = sinkConfig.getStringOpt("value_format").getOrElse("auto").trim.toLowerCase
    require(supportedValueFormats.contains(valueFormat),
      s"Unsupported value_format '$valueFormat'; expected one of ${supportedValueFormats.mkString(", ")}")
    val keyFormat = sinkConfig.getStringOpt("key_format").getOrElse("string").trim.toLowerCase
    require(supportedKeyFormats.contains(keyFormat),
      s"Unsupported key_format '$keyFormat'; expected one of ${supportedKeyFormats.mkString(", ")}")

    val triggerOnce = sinkConfig.getStringOpt("trigger_once").getOrElse("false").trim.toBoolean
    val triggerSeconds = sinkConfig.getStringOpt("trigger_seconds").getOrElse("0").trim.toLong

    def stringList(path: String): Option[Seq[String]] =
      if (sinkConfig.hasPath(path)) Some(sinkConfig.getStringList(path).asScala.toList) else None

    val keyExpr = sinkConfig.getStringOpt("key_expr").map(_.trim).filter(_.nonEmpty)
    val keyColumns = stringList("key_columns")
    if (keyFormat == "avro_confluent")
      require(keyColumns.exists(_.nonEmpty) || keyExpr.isDefined,
        "key_format 'avro_confluent' needs key_columns (an Avro record) or key_expr (a single value)")

    val avroValue = valueFormat.startsWith("avro")
    val avroKey = keyFormat == "avro_confluent"
    val avro = if (avroValue || avroKey) buildAvroSettings(sinkConfig, envConfig, valueFormat, avroKey) else AvroSinkSettings()

    new KafkaStreamSink(
      KafkaSinkConfig(
        topic = sinkConfig.getString("topic"),
        checkpointPath = sinkConfig.getString("checkpoint_path"),
        triggerSeconds = triggerSeconds,
        triggerOnce = triggerOnce,
        valueFormat = valueFormat,
        keyExpr = keyExpr,
        valueColumns = stringList("value_columns"),
        includeHeaders = sinkConfig.getStringOpt("include_headers").getOrElse("false").trim.toBoolean,
        kafkaOptions = buildKafkaOptions(sinkConfig, envConfig),
        keyFormat = keyFormat,
        keyColumns = keyColumns,
        avro = avro
      )
    )
  }

  private[sinks] def buildAvroSettings(sinkConfig: Config, envConfig: Config, valueFormat: String, avroKey: Boolean): AvroSinkSettings = {
    def opt(path: String) = sinkConfig.getStringOpt(path).map(_.trim).filter(_.nonEmpty)

    val valueSchema = opt("avro_schema").map(readAvroSchema(_, "avro_schema"))
    val valueVersion = opt("schema_version").map(checkVersion(_, "schema_version"))
    val keySchema = opt("key_avro_schema").map(readAvroSchema(_, "key_avro_schema"))
    val keyVersion = opt("key_schema_version").map(checkVersion(_, "key_schema_version"))

    require(!(valueSchema.isDefined && valueVersion.isDefined), "Set either avro_schema or schema_version, not both")
    require(!(keySchema.isDefined && keyVersion.isDefined), "Set either key_avro_schema or key_schema_version, not both")
    require(!(valueFormat == "avro" && valueVersion.isDefined),
      "value_format 'avro' (plain Avro) does not use Schema Registry; use avro_schema, or value_format 'avro_confluent'")

    val needsRegistry = valueFormat == "avro_confluent" || avroKey
    val registryConfig =
      if (needsRegistry) buildRegistryConfig(sinkConfig, envConfig) else Map.empty[String, String]

    AvroSinkSettings(
      registryConfig = registryConfig,
      valueSchema = valueSchema,
      valueSchemaVersion = valueVersion,
      keySchema = keySchema,
      keySchemaVersion = keyVersion,
      recordName = opt("avro_record_name"),
      recordNamespace = opt("avro_record_namespace").getOrElse(AvroSinkSettings.defaultNamespace)
    )
  }

  /** Schema Registry client settings: URL, then optional basic auth and truststore from envConfig. */
  def buildRegistryConfig(sinkConfig: Config, envConfig: Config): Map[String, String] = {
    val url = sinkConfig.getStringOpt("schema_registry_url")
      .orElse(envConfig.getStringOpt("kafka_configs.kafka_schema_registry"))
      .getOrElse(throw new IllegalArgumentException(
        "Confluent Avro needs target.schema_registry_url or envConfig.kafka_configs.kafka_schema_registry"))

    val auth = envConfig.getStringOpt("basic_auth_credentials_source").map { source =>
      val creds = envConfig.getConfig(sinkConfig.getStringOpt("credentials_key").getOrElse("kafka"))
      Map(
        "basic.auth.credentials.source" -> source,
        "basic.auth.user.info" -> s"${creds.getString("username")}:${creds.getString("password")}")
    }.getOrElse(Map.empty[String, String])

    val ssl = envConfig.getStringOpt("schema_registry_truststore_location").map { location =>
      Map(
        "schema.registry.ssl.truststore.location" -> location,
        "schema.registry.ssl.truststore.password" -> envConfig.getStringOpt("schema_registry_truststore_password").getOrElse(""))
    }.getOrElse(Map.empty[String, String])

    Map(AbrisConfig.SCHEMA_REGISTRY_URL -> url) ++ auth ++ ssl
  }

  /** Inline .avsc JSON, or a path (local, s3a://, hdfs://) to an .avsc file. Validated with Avro's parser. */
  def readAvroSchema(value: String, setting: String): String = {
    val text =
      if (value.startsWith("{") || value.startsWith("\"") || value.startsWith("[")) value
      else {
        try {
          SparkSession.getActiveSession.filterNot(_.sparkContext.isStopped) match {
            case Some(spark) => spark.read.textFile(value).collect().mkString("\n")
            case None =>
              val source = scala.io.Source.fromFile(value)
              try source.mkString finally source.close()
          }
        } catch {
          case NonFatal(e) => throw new IllegalArgumentException(s"Cannot read $setting file '$value': ${e.getMessage}", e)
        }
      }
    try new Schema.Parser().parse(text).toString
    catch {
      case NonFatal(e) => throw new IllegalArgumentException(s"$setting is not a valid Avro schema: ${e.getMessage}", e)
    }
  }

  private def checkVersion(value: String, setting: String): String = {
    require(value.equalsIgnoreCase("latest") || value.forall(_.isDigit),
      s"$setting must be 'latest' or a version number, got '$value'")
    value
  }

  /** A valid Avro name from a topic: [A-Za-z_][A-Za-z0-9_]*. */
  def avroName(topic: String): String = {
    val cleaned = topic.replaceAll("[^A-Za-z0-9_]", "_")
    if (cleaned.isEmpty || cleaned.head.isDigit) s"_$cleaned" else cleaned
  }

  /** Producer options: brokers, auth, max request size, then write_options (which win). */
  def buildKafkaOptions(sinkConfig: Config, envConfig: Config): Map[String, String] = {
    val brokers = sinkConfig.getStringOpt("bootstrap_servers")
      .orElse(envConfig.getStringOpt("kafka_configs.kafka_sasl_bootstrap_servers"))
      .getOrElse(throw new IllegalArgumentException(
        "Kafka sink needs target.bootstrap_servers or envConfig.kafka_configs.kafka_sasl_bootstrap_servers"))

    val base = Map(
      "kafka.bootstrap.servers" -> brokers,
      "kafka.max.request.size" -> sinkConfig.getStringOpt("max_request_size").getOrElse(defaultMaxRequestSize)
    )

    val auth =
      if (sinkConfig.getStringOpt("kafka_ssl_enabled").getOrElse("false").trim.toBoolean) {
        val credentialsKey = sinkConfig.getStringOpt("credentials_key").getOrElse("kafka")
        val creds = envConfig.getConfig(credentialsKey)
        val jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";"
          .format(creds.getString("username"), creds.getString("password"))
        Map(
          "kafka.security.protocol" -> sinkConfig.getString("kafka_security_protocol"),
          "kafka.sasl.mechanism" -> sinkConfig.getStringOpt("sasl_mechanism").getOrElse("PLAIN"),
          "kafka.sasl.jaas.config" -> jaas
        )
      } else {
        logger.info("Kafka sink auth not enabled (kafka_ssl_enabled is false)")
        Map.empty[String, String]
      }

    val writeOptions = getReadOrWriteStreamOptions(sinkConfig, "write_options").getOrElse(Map.empty[String, String])
    base ++ auth ++ writeOptions
  }
}
