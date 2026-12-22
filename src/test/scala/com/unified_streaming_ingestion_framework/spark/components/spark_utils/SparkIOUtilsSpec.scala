package com.unified_streaming_ingestion_framework.spark.components.spark_utils

import org.apache.hadoop.conf.Configuration
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SparkIOUtilsSpec extends AnyFunSuite with Matchers {

  test("cloud paths have a scheme; local and Windows paths do not") {
    Seq("s3a://b/x", "abfss://c@a.dfs.core.windows.net/x", "gs://b/x", "hdfs://nn/x", "file:///x", "dbfs:/x")
      .foreach(p => withClue(p)(SparkIOUtils.hasScheme(p) shouldBe true))
    Seq("/x", "target_lo/x", "C:/x", "C:\\x").foreach(p => withClue(p)(SparkIOUtils.hasScheme(p) shouldBe false))
  }

  test("abfss paths resolve to the ADLS filesystem, not the local one") {
    val conf = new Configuration()
    conf.set("fs.azure.account.key.acct.dfs.core.windows.net", "c2VjcmV0")
    val fs = SparkIOUtils.getPathFileSystem("abfss://lake@acct.dfs.core.windows.net/x/offsets", conf)
    fs.getUri.getScheme shouldBe "abfss"
    SparkIOUtils.applicationSeparator("abfss://lake@acct.dfs.core.windows.net/x") shouldBe "/"
  }

  test("local paths still use the local filesystem") {
    val dir = java.nio.file.Files.createTempDirectory("usif-io-").toString
    SparkIOUtils.ifFileExists(dir, new Configuration()) shouldBe true
    SparkIOUtils.ifFileExists(s"$dir/nope", new Configuration()) shouldBe false
  }
}
