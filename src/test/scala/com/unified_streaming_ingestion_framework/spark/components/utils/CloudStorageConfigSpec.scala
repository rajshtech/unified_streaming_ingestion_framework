package com.unified_streaming_ingestion_framework.spark.components.utils

import com.typesafe.config.ConfigFactory
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Opening an abfss:// FileSystem makes the real connector parse the settings, without network access. */
class CloudStorageConfigSpec extends AnyFunSuite with Matchers {

  private val host = "acct.dfs.core.windows.net"

  def configured(env: String): Configuration = {
    val conf = new Configuration()
    CloudStorageConfig.configure(conf, ConfigFactory.parseString(s"{ $env }"))
    conf
  }

  def openAdls(conf: Configuration): Unit =
    org.apache.hadoop.fs.FileSystem.newInstance(new Path(s"abfss://lake@$host/x").toUri, conf).close()

  test("nothing is set unless enabled") {
    val conf = configured(""""adls": { "storage_account": "acct" }, "gcs": { "auth_type": "none" }""")
    conf.get(s"fs.azure.account.auth.type.$host") shouldBe null
    conf.get("fs.gs.auth.type") shouldBe null
  }

  test("ADLS account key") {
    val conf = configured(""""adls_enabled": "true", "adls": { "storage_account": "acct", "account_key": "c2VjcmV0" }""")
    conf.get(s"fs.azure.account.key.$host") shouldBe "c2VjcmV0"
    openAdls(conf)
  }

  test("ADLS service principal") {
    val conf = configured(
      """"adls_enabled": "true", "adls": { "storage_account": "acct", "auth_type": "service_principal",
        |"tenant_id": "t", "client_id": "c", "client_secret": "s" }""".stripMargin)
    conf.get(s"fs.azure.account.oauth2.client.endpoint.$host") shouldBe "https://login.microsoftonline.com/t/oauth2/token"
    openAdls(conf)
  }

  test("ADLS managed identity, with and without a client id") {
    openAdls(configured(""""adls_enabled": "true", "adls": { "storage_account": "acct", "auth_type": "managed_identity" }"""))
    openAdls(configured(
      """"adls_enabled": "true", "adls": { "storage_account": "acct", "auth_type": "managed_identity", "client_id": "c" }"""))
  }

  test("GCS auth types; the connector really reads the configured keyfile") {
    def gcs(authType: String) = configured(s""""gcs_enabled": "true", "gcs": { "auth_type": "$authType", "keyfile": "/no/such/key.json" }""")
    gcs("application_default").get("fs.gs.auth.type") shouldBe "APPLICATION_DEFAULT"
    gcs("none").get("fs.gs.auth.null.enable") shouldBe "true"

    val ex = intercept[Exception](org.apache.hadoop.fs.FileSystem.newInstance(new Path("gs://bucket/x").toUri, gcs("service_account")))
    ex.toString.replace('\\', '/') should include("/no/such/key.json")
  }

  test("the sample cloud pipeline configs parse and produce valid settings") {
    def sample(name: String) =
      com.unified_streaming_ingestion_framework.spark.components.loadConfigFile(s"src/main/resources/pipelines/cloud/$name")
    val adls = sample("kafka_json_to_delta_adls.conf")
    adls.getString("target.sink_type") shouldBe "delta"
    val adlsEnv = ConfigFactory.parseString("""{ "adls": { "account_key": "c2VjcmV0" } }""").withFallback(adls.getConfig("envConfig"))
    val conf = new Configuration()
    CloudStorageConfig.configure(conf, adlsEnv)
    conf.get("fs.azure.account.key.myaccount.dfs.core.windows.net") shouldBe "c2VjcmV0"

    val gcs = sample("kafka_json_to_parquet_gcs.conf")
    com.unified_streaming_ingestion_framework.spark.components.sinks.FileStreamSink(gcs.getConfig("source"), gcs.getConfig("target"))
      .getSinkLocation should startWith("gs://")
    CloudStorageConfig.configure(conf, ConfigFactory.parseString("""{ "gcs": { "keyfile": "/k.json" } }""").withFallback(gcs.getConfig("envConfig")))
    conf.get("fs.gs.auth.type") shouldBe "SERVICE_ACCOUNT_JSON_KEYFILE"
  }

  test("missing or empty settings and unknown auth types fail with the key name") {
    def error(env: String): String = the[IllegalArgumentException].thrownBy(configured(env)).getMessage
    error(""""adls_enabled": "true"""") should include("adls.storage_account")
    error(""""adls_enabled": "true", "adls": { "storage_account": "acct", "account_key": "" }""") should include("adls.account_key")
    error(""""adls_enabled": "true", "adls": { "storage_account": "acct", "auth_type": "magic" }""") should include("magic")
    error(""""gcs_enabled": "true"""") should include("gcs.keyfile")
    error(""""gcs_enabled": "true", "gcs": { "auth_type": "magic" }""") should include("magic")
  }
}
