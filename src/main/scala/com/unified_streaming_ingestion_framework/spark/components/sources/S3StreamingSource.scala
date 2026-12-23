package com.unified_streaming_ingestion_framework.spark.components.sources

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil
import com.unified_streaming_ingestion_framework.spark.components.utils.CommonUtils.getReadOrWriteStreamOptions
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.{Logger, LoggerFactory}

/**
 * Streams files from S3 (s3a://), ADLS Gen2 (abfss://), GCS (gs://), HDFS or a local path, or a Delta table, as new data arrives.
 *
 * File formats (json, csv, parquet, orc, avro, text) need a schema up front. Give it as `schema`
 * (a Spark DDL string such as "order_id STRING, amount DOUBLE", or a StructType JSON string), or
 * leave it out to infer it once at start-up from the files already in `path` (so the path must not
 * be empty then). Delta tables carry their own schema.
 *
 * Config (the `source` block):
 * {{{
 * "source": {
 *   "source_type": "s3",                       # or "adls" / "gcs" / "file" / "delta"
 *   "format": "json",                          # json | csv | parquet | orc | avro | text | delta
 *   "path": "s3a://lake/landing/orders",
 *   "schema": "order_id STRING, amount DOUBLE",  # optional for parquet/orc/avro (inferred), not used for delta/text
 *   "read_options": { "maxFilesPerTrigger": "10", "header": "true" }
 * }
 * }}}
 */
class S3StreamSource(
                      format: String,
                      path: String,
                      options: Map[String, String],
                      schema: Option[StructType]
                    ) extends StreamingSource {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)

  override def sourceFormat: String = format

  override def readStreamOptions: Map[String, String] = options

  def getPath: String = path

  override def read(spark: SparkSession): DataFrame = {
    val reader = spark.readStream.format(format).options(options)
    val withSchema = resolveSchema(spark) match {
      case Some(s) =>
        logger.info(s"Reading $format stream from $path with schema ${s.simpleString}")
        reader.schema(s)
      case None =>
        logger.info(s"Reading $format stream from $path")
        reader
    }
    withSchema.load(path)
  }

  private[sources] def resolveSchema(spark: SparkSession): Option[StructType] = {
    if (schema.isDefined || !S3StreamSource.needsSchema(format)) schema
    else {
      logger.info(s"No schema given - inferring it from the files already in $path")
      val inferred = try {
        spark.read.format(format).options(options).load(path).schema
      } catch {
        case e: Exception =>
          throw new IllegalArgumentException(
            s"Could not infer a schema for $format files in $path (is it empty?). " +
              "Set source.schema to a DDL string such as \"id STRING, amount DOUBLE\".", e)
      }
      if (inferred.isEmpty)
        throw new IllegalArgumentException(s"Inferred an empty schema for $format files in $path; set source.schema")
      Some(inferred)
    }
  }
}

object S3StreamSource {
  val logger: Logger = LoggerFactory.getLogger(this.getClass)

  val supportedFormats = Set("json", "csv", "parquet", "orc", "avro", "text", "delta")

  /** Delta and text sources have a fixed/self-described schema; every other file source needs one. */
  def needsSchema(format: String): Boolean = !Set("delta", "text").contains(format)

  def apply(sourceConfig: Config): S3StreamSource = {
    val sourceType = sourceConfig.getString("source_type").toLowerCase
    val format = sourceConfig.getStringOpt("format")
      .getOrElse(if (sourceType == "delta") "delta" else throw new IllegalArgumentException(
        s"source.format is required for source_type '$sourceType' (one of ${supportedFormats.mkString(", ")})"))
      .trim.toLowerCase
    require(supportedFormats.contains(format),
      s"Unsupported source format '$format'; expected one of ${supportedFormats.mkString(", ")}")

    val path = sourceConfig.getString("path")
    val options = getReadOrWriteStreamOptions(sourceConfig, "read_options").getOrElse(Map.empty[String, String])
    val schema = sourceConfig.getStringOpt("schema").map(_.trim).filter(_.nonEmpty).map(parseSchema)

    new S3StreamSource(format, path, options, schema)
  }

  /** Accepts a StructType JSON string ({"type":"struct",...}) or a DDL string ("id STRING, amount DOUBLE"). */
  def parseSchema(schema: String): StructType = {
    try {
      if (schema.startsWith("{")) DataType.fromJson(schema).asInstanceOf[StructType]
      else StructType.fromDDL(schema)
    } catch {
      case e: Exception => throw new IllegalArgumentException(s"Invalid source.schema: $schema", e)
    }
  }
}
