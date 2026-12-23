package com.unified_streaming_ingestion_framework.spark.components.sources.api

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table, TableCapability, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.read.streaming._
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.SerializableConfiguration

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets.UTF_8
import java.util
import java.util.{Collections, Optional, UUID}
import java.util.concurrent.ConcurrentHashMap
import scala.collection.JavaConverters._

/** Spark's entry point to the API source. Created through [[ApiSourceProvider.register]], not by users. */
class ApiSourceProvider extends TableProvider {
  override def inferSchema(options: CaseInsensitiveStringMap): StructType = ApiSourceProvider.schema

  override def getTable(schema: StructType, partitioning: Array[Transform], properties: util.Map[String, String]): Table = {
    val config = ApiSourceProvider.config(new CaseInsensitiveStringMap(properties).get(ApiSourceProvider.IdOption))
    new Table with SupportsRead {
      override def name(): String = s"api ${config.url}"
      override def schema(): StructType = ApiSourceProvider.schema
      override def capabilities(): util.Set[TableCapability] = Collections.singleton(TableCapability.MICRO_BATCH_READ)
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = () => new Scan {
        override def readSchema(): StructType = ApiSourceProvider.schema
        override def description(): String = name()
        override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream =
          new ApiMicroBatchStream(config, checkpointLocation, SparkSession.active.sessionState.newHadoopConf())
      }
    }
  }
}

object ApiSourceProvider {
  val IdOption = "apiSourceId"

  val schema: StructType = new StructType()
    .add("value", StringType, nullable = false)
    .add("endpoint", StringType, nullable = false)
    .add("page", LongType, nullable = false)
    .add("record_index", IntegerType, nullable = false)
    .add("fetched_at", TimestampType, nullable = false)

  // The settings hold secrets. Passing only an id keeps them out of Spark options, which show up in plans and the UI.
  private val configs = new ConcurrentHashMap[String, ApiSourceConfig]()

  def register(config: ApiSourceConfig): String = {
    val id = UUID.randomUUID().toString
    configs.put(id, config)
    id
  }

  def config(id: String): ApiSourceConfig =
    Option(id).flatMap(i => Option(configs.get(i))).getOrElse(throw new IllegalStateException("Unknown API source id"))
}

/** Offsets are staged batches: [[latestOffset]] calls the API and stages, the tasks only read staged files. */
class ApiMicroBatchStream(config: ApiSourceConfig, checkpointLocation: String, conf: Configuration)
  extends MicroBatchStream with SupportsTriggerAvailableNow with ReportsSourceMetrics {
  private val metricsTotals = new ApiMetrics
  private val staging = new ApiStaging(s"$checkpointLocation/staged", conf)
  private val fetcher = new ApiFetcher(config, staging, conf, metricsTotals)
  private val hadoopConf = new SerializableConfiguration(conf)

  override def initialOffset(): Offset = ApiOffset(UUID.randomUUID().toString.take(8), 0)
  override def deserializeOffset(json: String): Offset = ApiOffset.fromJson(json)

  override def prepareForTriggerAvailableNow(): Unit = fetcher.prepareRunOnce()

  override def latestOffset(): Offset = throw new UnsupportedOperationException("latestOffset(Offset, ReadLimit) is used instead")
  override def latestOffset(start: Offset, limit: ReadLimit): Offset =
    fetcher.next(Option(start).getOrElse(initialOffset()).asInstanceOf[ApiOffset])

  override def planInputPartitions(start: Offset, end: Offset): Array[InputPartition] = {
    val (from, to) = (start.asInstanceOf[ApiOffset].batch, end.asInstanceOf[ApiOffset].batch)
    (from + 1 to to).flatMap(staging.files).map(StagedFile(_, config.endpoint): InputPartition).toArray
  }

  override def createReaderFactory(): PartitionReaderFactory = StagedReaderFactory(hadoopConf)

  override def commit(end: Offset): Unit = staging.deleteUpTo(end.asInstanceOf[ApiOffset].batch)

  override def metrics(latest: Optional[Offset]): util.Map[String, String] =
    metricsTotals.toMap.map { case (k, v) => k -> v.toString }.asJava

  override def stop(): Unit = fetcher.close()

  /** Shown as the source in query progress. */
  override def toString: String = s"api ${config.url}"
}

private case class StagedFile(path: String, endpoint: String) extends InputPartition

private case class StagedReaderFactory(conf: SerializableConfiguration) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val file = partition.asInstanceOf[StagedFile]
    val path = new Path(file.path)
    val reader = new BufferedReader(new InputStreamReader(path.getFileSystem(conf.value).open(path), UTF_8))
    val endpoint = UTF8String.fromString(file.endpoint)
    new PartitionReader[InternalRow] {
      private var line: String = _
      override def next(): Boolean = { line = reader.readLine(); line != null }
      override def get(): InternalRow = {
        val node = ApiClient.json.readTree(line)
        InternalRow(UTF8String.fromString(node.get("v").asText()), endpoint, node.get("p").asLong(), node.get("i").asInt(),
          node.get("t").asLong() * 1000)
      }
      override def close(): Unit = reader.close()
    }
  }
}
