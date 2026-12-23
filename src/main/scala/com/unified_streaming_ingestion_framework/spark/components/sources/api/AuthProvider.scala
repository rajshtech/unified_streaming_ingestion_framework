package com.unified_streaming_ingestion_framework.spark.components.sources.api

import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

/** What a login adds to each request. */
case class Credentials(headers: Seq[(String, String)] = Nil, params: Seq[(String, String)] = Nil)

/**
 * Adds a login to API requests. Secrets come from `envConfig.<credentials>`, filled by the file, env or Vault secrets.
 * A new login type is one implementation plus one case in [[AuthProvider.apply]].
 */
trait AuthProvider {
  /** @param http used by logins that fetch a token first. */
  def credentials(http: TokenHttp): Credentials

  /** Called after a 401. Returns true if a new token may help, so the request is worth sending once more. */
  def refresh(): Boolean = false

  /** Values that must never reach a log, an error message, the checkpoint or the quarantine. */
  def secrets: Seq[String]

  /** Query parameters that hold a secret; removed from every URL that is stored or logged. */
  def secretParams: Set[String] = Set.empty
}

/** Posts a form and returns the JSON response; implemented by the API client. */
trait TokenHttp {
  def postForm(url: String, form: Seq[(String, String)], headers: Seq[(String, String)]): com.fasterxml.jackson.databind.JsonNode
}

class StaticAuth(fixed: Credentials, val secrets: Seq[String], override val secretParams: Set[String] = Set.empty) extends AuthProvider {
  override def credentials(http: TokenHttp): Credentials = fixed
}

/** OAuth2 client credentials. The token is kept in memory and renewed a minute before it expires. */
class OAuth2ClientCredentials(tokenUrl: String, clientId: String, clientSecret: String, scope: Option[String], basicClientAuth: Boolean)
  extends AuthProvider {
  @volatile private var token: Option[(String, Long)] = None

  override def secrets: Seq[String] = clientSecret +: token.map(_._1).toSeq

  override def refresh(): Boolean = { token = None; true }

  override def credentials(http: TokenHttp): Credentials = synchronized {
    if (!token.exists(_._2 > System.currentTimeMillis())) {
      val client = if (basicClientAuth) Nil else Seq("client_id" -> clientId, "client_secret" -> clientSecret)
      val headers = if (basicClientAuth) Seq("Authorization" -> AuthProvider.basic(clientId, clientSecret)) else Nil
      val response = http.postForm(tokenUrl, Seq("grant_type" -> "client_credentials") ++ client ++ scope.map("scope" -> _), headers)
      val value = response.path("access_token").asText("")
      if (value.isEmpty) throw new IllegalStateException(s"The token response from $tokenUrl has no access_token")
      val seconds = response.path("expires_in").asLong(3600)
      token = Some(value -> (System.currentTimeMillis() + math.max(seconds - 60, seconds / 2) * 1000))
    }
    Credentials(headers = Seq("Authorization" -> s"Bearer ${token.get._1}"))
  }
}

object AuthProvider {
  private[api] def basic(user: String, password: String): String =
    "Basic " + Base64.getEncoder.encodeToString(s"$user:$password".getBytes(UTF_8))

  def apply(auth: Config, envConfig: Config): AuthProvider = {
    val kind = auth.getStringOpt("type").getOrElse("none").trim.toLowerCase

    def secret(key: String): String = {
      val path = s"${auth.getString("credentials")}.$key"
      envConfig.getStringOpt(path).map(_.trim).filter(_.nonEmpty).getOrElse(throw new IllegalArgumentException(
        s"auth type $kind needs envConfig.$path; add it to a fetch_creds entry in envConfig"))
    }

    kind match {
      case "none" => new StaticAuth(Credentials(), Nil)
      case "api_key" =>
        val (name, value) = (auth.getString("name"), secret("api_key"))
        auth.getStringOpt("in").getOrElse("header").trim.toLowerCase match {
          case "header" => new StaticAuth(Credentials(headers = Seq(name -> (auth.getStringOpt("prefix").getOrElse("") + value))), Seq(value))
          case "query" => new StaticAuth(Credentials(params = Seq(name -> value)), Seq(value), Set(name))
          case other => throw new IllegalArgumentException(s"auth.in '$other' must be header or query")
        }
      case "basic" =>
        val (user, password) = (secret("username"), secret("password"))
        val header = basic(user, password)
        new StaticAuth(Credentials(headers = Seq("Authorization" -> header)), Seq(password, header.stripPrefix("Basic ")))
      case "bearer" =>
        val token = secret("token")
        new StaticAuth(Credentials(headers = Seq("Authorization" -> s"Bearer $token")), Seq(token))
      case "oauth2_client_credentials" =>
        val clientAuth = auth.getStringOpt("client_auth").getOrElse("body").trim.toLowerCase
        require(Set("body", "basic").contains(clientAuth), s"auth.client_auth '$clientAuth' must be body or basic")
        new OAuth2ClientCredentials(auth.getString("token_url"), secret("client_id"), secret("client_secret"),
          auth.getStringOpt("scope"), clientAuth == "basic")
      case other => throw new IllegalArgumentException(
        s"Unknown auth type '$other'; expected none, api_key, basic, bearer or oauth2_client_credentials")
    }
  }
}
