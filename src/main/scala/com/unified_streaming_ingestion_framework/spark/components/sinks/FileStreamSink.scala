package com.unified_streaming_ingestion_framework.spark.components.sinks

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil
import com.unified_streaming_ingestion_framework.spark.components.utils.CommonUtils.getReadOrWriteStreamOptions
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.slf4j.{Logger, LoggerFactory}

import java.io.FileNotFoundException
import scala.concurrent.duration.SECONDS

/**
 * Appends a stream as plain files (parquet, orc, avro, json, csv, text) to any path Spark can write to:
 * s3a://, abfss:// (ADLS Gen2), gs://, hdfs:// or local. The storage is chosen by the path alone.
 *
 * Spark records the files of each committed batch in `<target_path>/_spark_metadata`; Spark readers use it
 * to ignore files left behind by failed batches. Upserts need Delta (sink_type "delta").
 *
 * That log also makes Spark skip any batch number it already holds, so a target must keep its checkpoint:
 * see [[FileStreamSink.validateCheckpoint]].
 *
 * Config (the `target` block):
 * {{{
 * "target": {
 *   "sink_type": "file",                       # or "s3" / "adls" / "gcs" - same sink
 *   "format": "parquet",                       # parquet | orc | avro | json | csv | text
 *   "target_path": "abfss://lake@account.dfs.core.windows.net/orders/data",
 *   "checkpoint_path": "abfss://lake@account.dfs.core.windows.net/orders/_checkpoint",
 *   "partitionBy": "batchid",                  # optional, ';'-separated
 *   "trigger_once": "false", "trigger_seconds": "10",
 *   "write_options": { "compression": "snappy", "maxRecordsPerFile": "1000000" }
 * }
 * }}}
 */
class FileStreamSink(
                      format: String,
                      val targetPath: String,
                      val checkpointPath: String,
                      val triggerSeconds: Long,
                      triggerOnce: Boolean,
                      partitionBy: Seq[String],
                      val writeStreamOptions: Map[String, String]
                    ) extends StreamingSink {
  val log: Logger = LoggerFactory.getLogger(this.getClass)

  override def sourceFormat: String = format

  override def write(dataFrame: DataFrame): StreamingQuery = {
    log.info(s"Writing $format files to $targetPath (checkpoint $checkpointPath, partitioned by [${partitionBy.mkString(", ")}])")
    val writer = dataFrame.writeStream
      .format(format)
      .outputMode("append")
      .options(writeStreamOptions)
      .option("checkpointLocation", checkpointPath)
      .trigger(if (triggerOnce) Trigger.AvailableNow() else Trigger.ProcessingTime(triggerSeconds, SECONDS))
    (if (partitionBy.isEmpty) writer else writer.partitionBy(partitionBy: _*)).start(targetPath)
  }

  override def getSinkLocation: String = targetPath
}

object FileStreamSink {

  val sinkTypes: Set[String] = Set("file", "s3", "adls", "gcs")

  /**
   * Fails if the target already holds batches that the checkpoint does not know. Batch numbers restart with a new
   * checkpoint, and Spark silently skips numbers found in `<target_path>/_spark_metadata`, so new data would be lost.
   * Must run before the source is created, because auto_offset_toggle replaces the checkpoint at that point.
   */
  def validateCheckpoint(sinkConfig: Config, hadoopConf: Configuration): Unit =
    if (sinkTypes.contains(sinkConfig.getString("sink_type").trim.toLowerCase)) {
      require(!sinkConfig.getStringOpt("auto_offset_toggle").exists(_.trim.equalsIgnoreCase("true")),
        "auto_offset_toggle must be \"false\" with a file target: it replaces the checkpoint, and Spark would then " +
          "silently skip new data. To add a topic, use a new target_path and checkpoint_path, or a Delta target")

      val (target, checkpoint) = (sinkConfig.getString("target_path"), sinkConfig.getString("checkpoint_path"))
      val written = latestBatch(s"$target/_spark_metadata", hadoopConf)
      val planned = latestBatch(s"$checkpoint/offsets", hadoopConf)
      require(written <= planned,
        s"target_path $target already contains batch $written, but checkpoint_path $checkpoint " +
          (if (planned < 0) "is new" else s"has only reached batch $planned") +
          ". Spark would silently skip new data. Restore the original checkpoint, or use a new target_path with a new checkpoint")
    }

  /** Highest batch number in a Spark metadata log directory ("7", "9.compact"), or -1. */
  private def latestBatch(directory: String, hadoopConf: Configuration): Long = {
    val path = new Path(directory)
    try {
      path.getFileSystem(hadoopConf).listStatus(path).map(_.getPath.getName.stripSuffix(".compact"))
        .filter(name => name.nonEmpty && name.forall(_.isDigit)).map(_.toLong).foldLeft(-1L)(math.max)
    } catch {
      case _: FileNotFoundException => -1L
    }
  }

  val supportedFormats: Set[String] = Set("parquet", "orc", "avro", "json", "csv", "text")

  def apply(sourceConfig: Config, sinkConfig: Config): FileStreamSink = {
    val format = sinkConfig.getStringOpt("format").getOrElse("parquet").trim.toLowerCase
    require(format != "delta", "The file sink does not write Delta tables; use sink_type \"delta\"")
    require(supportedFormats.contains(format),
      s"Unsupported target format '$format'; expected one of ${supportedFormats.toSeq.sorted.mkString(", ")}")

    val operation = sinkConfig.getStringOpt("write_operation_type").getOrElse("insert").trim.toLowerCase
    require(operation == "insert",
      s"write_operation_type '$operation' is not supported by the file sink (append only); use sink_type 'delta' for upserts")

    // Per-batch inference happens inside the Delta sink; here it would silently write the raw Kafka value.
    require(!sourceConfig.getStringOpt("json_schema_inference_type").exists(_.equalsIgnoreCase("infer_schema_dynamically")),
      "json_schema_inference_type 'infer_schema_dynamically' is only supported by sink_type \"delta\"; use infer_as_struct with a schema")

    val triggerOnce = sinkConfig.getStringOpt("trigger_once").getOrElse("false").toBoolean

    new FileStreamSink(
      format,
      sinkConfig.getString("target_path"),
      sinkConfig.getString("checkpoint_path"),
      if (triggerOnce) sinkConfig.getStringOpt("trigger_seconds").getOrElse("0").toLong
      else sinkConfig.getString("trigger_seconds").toLong,
      triggerOnce,
      sinkConfig.getStringOpt("partitionBy").toSeq.flatMap(_.split(";")).map(_.trim).filter(_.nonEmpty),
      getReadOrWriteStreamOptions(sinkConfig, "write_options").getOrElse(Map.empty)
    )
  }
}
