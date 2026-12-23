package com.unified_streaming_ingestion_framework.spark.components.sources

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}

import java.net.{InetAddress, InetSocketAddress, URLDecoder}
import java.util.concurrent.CopyOnWriteArrayList
import scala.collection.JavaConverters._

case class MockRequest(path: String, params: Map[String, String], headers: Map[String, String], body: String)
case class MockResponse(body: String, status: Int = 200, headers: Seq[(String, String)] = Nil)

/** A local HTTP server for failures a real API will not produce on demand. `handler` can be swapped during a test. */
class MockApi(@volatile var handler: MockRequest => MockResponse) extends AutoCloseable {
  private val log = new CopyOnWriteArrayList[MockRequest]()
  private val server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0)
  server.createContext("/", new HttpHandler {
    override def handle(x: HttpExchange): Unit = {
      val params = Option(x.getRequestURI.getRawQuery).toSeq.flatMap(_.split("&")).map(_.split("=", 2)).collect {
        case Array(k, v) => URLDecoder.decode(k, "UTF-8") -> URLDecoder.decode(v, "UTF-8") }.toMap
      val headers = x.getRequestHeaders.asScala.map { case (k, v) => k.toLowerCase -> v.asScala.mkString(",") }.toMap
      val request = MockRequest(x.getRequestURI.getPath, params, headers, scala.io.Source.fromInputStream(x.getRequestBody, "UTF-8").mkString)
      log.add(request)
      val response = try handler(request) catch { case e: Throwable => MockResponse(s"mock failed: $e", 418) }
      response.headers.foreach { case (k, v) => x.getResponseHeaders.add(k, v) }
      val bytes = response.body.getBytes("UTF-8")
      x.sendResponseHeaders(response.status, if (bytes.isEmpty) -1 else bytes.length)
      if (bytes.nonEmpty) x.getResponseBody.write(bytes)
      x.close()
    }
  })
  server.start()

  val url: String = s"http://127.0.0.1:${server.getAddress.getPort}"
  def requests: Seq[MockRequest] = log.asScala.toList
  def clear(): Unit = log.clear()
  override def close(): Unit = server.stop(0)
}
