package com.unified_streaming_ingestion_framework.spark.components

object Constants {
  val SPARK_KAFKA_MIN_PARTITION: Int = 1
  val SPARK_KAFKA_MAX_PARTITION: Int = 200
  val STOP_FLAG: String = "_STOP_FLAG"
}
