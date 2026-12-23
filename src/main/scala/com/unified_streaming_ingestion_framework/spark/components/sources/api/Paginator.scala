package com.unified_streaming_ingestion_framework.spark.components.sources.api

import com.fasterxml.jackson.databind.JsonNode
import com.typesafe.config.Config
import com.unified_streaming_ingestion_framework.spark.components.ConfigUtil

/** Where to send the next request: extra query parameters, or a complete URL given by the API. */
case class PageRequest(params: Seq[(String, String)] = Nil, url: Option[String] = None)

/**
 * Walks through the pages of a response. The position is a string, so it can be kept in the checkpoint;
 * None is the first page. A new style is one implementation plus one case in [[Paginator.apply]].
 */
trait Paginator {
  def request(position: Option[String]): PageRequest

  /** The position after this page, or None if it was the last one. */
  def next(position: Option[String], body: JsonNode, linkNext: Option[String], records: Int): Option[String]

  /** The position after a page that could not be read; only for styles that can work it out. */
  def skip(position: Option[String]): Option[String] = None

  def canSkip: Boolean = false

  /** True if positions are URLs, which may carry login parameters that must not be stored. */
  def positionIsUrl: Boolean = false
}

object Paginator {

  private def number(config: Config, key: String): Option[Long] = config.getStringOpt(key).map(_.trim.toLong)

  def apply(config: Config): Paginator = {
    val kind = config.getStringOpt("type").getOrElse("none").trim.toLowerCase
    val size = number(config, "page_size")
    require(size.forall(_ > 0), "pagination.page_size must be more than 0")
    val sizeParam: Seq[(String, String)] = (config.getStringOpt("page_size_param"), size) match {
      case (Some(name), Some(value)) => Seq(name -> value.toString)
      case (Some(_), None) => throw new IllegalArgumentException("pagination.page_size_param needs pagination.page_size")
      case _ => Nil
    }
    def path(key: String): Option[String] = config.getStringOpt(key).map(ApiSourceConfig.pointer(_, s"pagination.$key"))
    val hasMore = path("has_more_path")

    /** False only if the API says so: a short page alone is no proof, because many APIs cap the page size. */
    def more(body: JsonNode, records: Int): Boolean =
      hasMore.map(p => body.at(p).asBoolean(false)).getOrElse(records > 0)

    kind match {
      case "none" => new Paginator {
        override def request(position: Option[String]): PageRequest = PageRequest(sizeParam)
        override def next(position: Option[String], body: JsonNode, linkNext: Option[String], records: Int): Option[String] = None
      }

      case "page" =>
        val param = config.getStringOpt("page_param").getOrElse("page")
        val start = number(config, "start_page").getOrElse(1L)
        val totalPages = path("total_pages_path")
        new Paginator {
          private def page(position: Option[String]): Long = position.map(_.toLong).getOrElse(start)
          override def request(position: Option[String]): PageRequest = PageRequest(Seq(param -> page(position).toString) ++ sizeParam)
          override def next(position: Option[String], body: JsonNode, linkNext: Option[String], records: Int): Option[String] = {
            val after = page(position) + 1
            val total = totalPages.map(body.at).filter(_.isValueNode).map(_.asLong())
            if (total.map(after - start < _).getOrElse(more(body, records))) Some(after.toString) else None
          }
          override def skip(position: Option[String]): Option[String] = Some((page(position) + 1).toString)
          override def canSkip: Boolean = true
        }

      case "offset" =>
        val param = config.getStringOpt("offset_param").getOrElse("offset")
        val start = number(config, "start_offset").getOrElse(0L)
        new Paginator {
          private def offset(position: Option[String]): Long = position.map(_.toLong).getOrElse(start)
          override def request(position: Option[String]): PageRequest = PageRequest(Seq(param -> offset(position).toString) ++ sizeParam)
          // Advances by what was received, so an API that caps page_size loses nothing.
          override def next(position: Option[String], body: JsonNode, linkNext: Option[String], records: Int): Option[String] =
            if (records > 0 && more(body, records)) Some((offset(position) + records).toString) else None
          override def skip(position: Option[String]): Option[String] = size.map(s => (offset(position) + s).toString)
          override def canSkip: Boolean = size.isDefined
        }

      case "cursor" =>
        val param = config.getString("cursor_param")
        val cursorPath = path("cursor_path").getOrElse(throw new IllegalArgumentException("pagination.cursor_path is required for cursor"))
        val initial = config.getStringOpt("initial_cursor")
        val stopOnEmpty = config.getStringOpt("stop_on_empty").getOrElse("false").trim.toBoolean
        new Paginator {
          override def request(position: Option[String]): PageRequest =
            PageRequest(position.orElse(initial).map(param -> _).toSeq ++ sizeParam)
          override def next(position: Option[String], body: JsonNode, linkNext: Option[String], records: Int): Option[String] =
            if ((stopOnEmpty && records == 0) || hasMore.exists(p => !body.at(p).asBoolean(false))) None
            else text(body.at(cursorPath))
        }

      case "next_url" =>
        val nextPath = path("next_url_path").getOrElse(throw new IllegalArgumentException("pagination.next_url_path is required for next_url"))
        followUrl(sizeParam, (body, _) => text(body.at(nextPath)))

      case "link_header" => followUrl(sizeParam, (_, link) => link)

      case other => throw new IllegalArgumentException(
        s"Unknown pagination type '$other'; expected none, page, offset, cursor, next_url or link_header")
    }
  }

  private def followUrl(firstPage: Seq[(String, String)], find: (JsonNode, Option[String]) => Option[String]): Paginator = new Paginator {
    override def request(position: Option[String]): PageRequest =
      position.map(url => PageRequest(url = Some(url))).getOrElse(PageRequest(firstPage))
    override def next(position: Option[String], body: JsonNode, linkNext: Option[String], records: Int): Option[String] = find(body, linkNext)
    override def positionIsUrl: Boolean = true
  }

  private def text(node: JsonNode): Option[String] =
    if (node.isMissingNode || node.isNull || node.isContainerNode) None else Some(node.asText()).filter(_.nonEmpty)
}
