package com.unified_streaming_ingestion_framework.spark.components.utils

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil
import org.apache.hadoop.conf.Configuration
import org.slf4j.{Logger, LoggerFactory}

import scala.util.Try

/**
 * Sets the Hadoop credentials for ADLS Gen2 (abfss://) and Google Cloud Storage (gs://) from envConfig.
 * S3 is handled by CommonUtils.setS3ConfigIfRequired. Without the `*_enabled` flag nothing is changed, so
 * credentials supplied by the cluster (spark.hadoop.* settings, Databricks, Dataproc, ...) keep working.
 *
 * {{{
 * "adls_enabled": "true",
 * "adls": {
 *   "storage_account": "myaccount",
 *   "auth_type": "account_key"          # account_key       -> account_key
 *                                       # service_principal -> tenant_id, client_id, client_secret
 *                                       # managed_identity  -> optional tenant_id, client_id
 * },
 * "gcs_enabled": "true",
 * "gcs": {
 *   "auth_type": "service_account"      # service_account     -> keyfile (path that exists on every node)
 *                                       # application_default -> GOOGLE_APPLICATION_CREDENTIALS if set,
 *                                       #                        otherwise the VM's own service account
 *                                       # none                -> public buckets and emulators
 * }
 * }}}
 */
object CloudStorageConfig {

  private val logger: Logger = LoggerFactory.getLogger(this.getClass)

  private val AbfsOAuth = "org.apache.hadoop.fs.azurebfs.oauth2"
  private val GcsFileSystem = "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"

  def configure(conf: Configuration, envConfig: Config): Unit = {
    if (enabled(envConfig, "adls_enabled")) configureAdls(conf, envConfig)
    if (enabled(envConfig, "gcs_enabled")) configureGcs(conf, envConfig)
  }

  private def configureAdls(conf: Configuration, envConfig: Config): Unit = {
    requireConnector("org.apache.hadoop.fs.azurebfs.SecureAzureBlobFileSystem", "org.apache.hadoop:hadoop-azure")

    val host = s"${required(envConfig, "adls.storage_account")}." +
      optional(envConfig, "adls.endpoint_suffix").getOrElse("dfs.core.windows.net")

    // Every setting is scoped to this storage account, so other accounts keep the cluster's settings.
    def set(key: String, value: String): Unit = conf.set(s"fs.azure.account.$key.$host", value)

    val authType = optional(envConfig, "adls.auth_type").getOrElse("account_key").toLowerCase
    authType match {
      case "account_key" =>
        set("auth.type", "SharedKey")
        set("key", required(envConfig, "adls.account_key"))
      case "service_principal" =>
        set("auth.type", "OAuth")
        set("oauth.provider.type", s"$AbfsOAuth.ClientCredsTokenProvider")
        set("oauth2.client.endpoint",
          s"https://login.microsoftonline.com/${required(envConfig, "adls.tenant_id")}/oauth2/token")
        set("oauth2.client.id", required(envConfig, "adls.client_id"))
        set("oauth2.client.secret", required(envConfig, "adls.client_secret"))
      case "managed_identity" =>
        set("auth.type", "OAuth")
        set("oauth.provider.type", s"$AbfsOAuth.MsiTokenProvider")
        // Hadoop 3.3 insists that both keys exist, and ignores them when blank (system-assigned identity).
        set("oauth2.msi.tenant", optional(envConfig, "adls.tenant_id").getOrElse(""))
        set("oauth2.client.id", optional(envConfig, "adls.client_id").getOrElse(""))
      case other => throw new IllegalArgumentException(
        s"Unknown envConfig.adls.auth_type '$other'; expected account_key, service_principal or managed_identity")
    }
    logger.info(s"ADLS config set up completed for $host ($authType)")
  }

  private def configureGcs(conf: Configuration, envConfig: Config): Unit = {
    requireConnector(GcsFileSystem, "com.google.cloud.bigdataoss:gcs-connector (shaded)")
    conf.set("fs.gs.impl", GcsFileSystem)
    // Spark commits checkpoints through Hadoop's FileContext API, which looks up this second key.
    conf.set("fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")

    val authType = optional(envConfig, "gcs.auth_type").getOrElse("service_account").toLowerCase
    // Connector 2.2 (Hadoop 3.3.4 and older) reads the *.enable keys; 3.x reads fs.gs.auth.type instead.
    authType match {
      case "service_account" =>
        conf.set("fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE")
        conf.set("fs.gs.auth.service.account.enable", "true")
        conf.set("fs.gs.auth.service.account.json.keyfile", required(envConfig, "gcs.keyfile"))
      case "application_default" =>
        conf.set("fs.gs.auth.type", "APPLICATION_DEFAULT")
        conf.set("fs.gs.auth.service.account.enable", "true")
      case "none" =>
        conf.set("fs.gs.auth.type", "UNAUTHENTICATED")
        conf.set("fs.gs.auth.service.account.enable", "false")
        conf.set("fs.gs.auth.null.enable", "true")
      case other => throw new IllegalArgumentException(
        s"Unknown envConfig.gcs.auth_type '$other'; expected service_account, application_default or none")
    }
    optional(envConfig, "gcs.project_id").foreach(conf.set("fs.gs.project.id", _))
    optional(envConfig, "gcs.endpoint").foreach(conf.set("fs.gs.storage.root.url", _))
    logger.info(s"GCS config set up completed ($authType)")
  }

  private def enabled(envConfig: Config, key: String): Boolean =
    envConfig.getStringOpt(key).getOrElse("false").toBoolean

  // A secret missing from its file or environment resolves to "" or null, so treat those as not set.
  private def optional(envConfig: Config, key: String): Option[String] =
    if (envConfig.hasPath(key)) Some(envConfig.getString(key).trim).filter(_.nonEmpty) else None

  private def required(envConfig: Config, key: String): String =
    optional(envConfig, key).getOrElse(throw new IllegalArgumentException(s"envConfig.$key is missing or empty"))

  private def requireConnector(className: String, artifact: String): Unit = {
    val loader = Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)
    if (Try(Class.forName(className, false, loader)).isFailure)
      throw new IllegalStateException(s"$artifact is not on the classpath; supply it with --packages or --jars")
  }
}
