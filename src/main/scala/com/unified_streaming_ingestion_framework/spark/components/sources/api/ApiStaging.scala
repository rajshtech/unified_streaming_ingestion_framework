package com.unified_streaming_ingestion_framework.spark.components.sources.api

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}

import java.io.{BufferedOutputStream, FileNotFoundException, OutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.{Instant, LocalDate, ZoneOffset}
import scala.collection.mutable

/** One record as staged: a line of JSON with the record itself as a string. */
case class StagedRecord(value: String, page: Long, index: Int, fetchedAtMs: Long)

/**
 * Keeps fetched records under the checkpoint until Spark has committed them, so a restarted batch reads the same
 * data instead of calling the API again. Layout: `<root>/<batch>/part-*.jsonl` plus `_manifest`, written last.
 */
class ApiStaging(root: String, conf: Configuration, maxFileBytes: Long = 32L * 1024 * 1024) {
  private val rootPath = new Path(root)
  private val fs: FileSystem = rootPath.getFileSystem(conf)

  private def directory(batch: Long) = new Path(rootPath, batch.toString)
  private def manifest(batch: Long) = new Path(directory(batch), "_manifest")

  /** Starts a batch, discarding what an interrupted attempt at the same batch left behind. */
  def begin(batch: Long): Writer = { fs.delete(directory(batch), true); new Writer(batch) }

  class Writer(batch: Long) {
    private val files = mutable.ArrayBuffer.empty[String]
    private var out: OutputStream = _
    private var size = 0L

    def write(record: StagedRecord): Unit = {
      if (out == null || size >= maxFileBytes) {
        close()
        files += f"part-${files.size}%05d.jsonl"
        out = new BufferedOutputStream(fs.create(new Path(directory(batch), files.last), true), 65536)
        size = 0
      }
      val node = ApiClient.json.createObjectNode()
      node.put("v", record.value).put("p", record.page).put("i", record.index).put("t", record.fetchedAtMs)
      val line = (node.toString + "\n").getBytes(UTF_8)
      out.write(line)
      size += line.length
    }

    def commit(): Unit = {
      close()
      val marker = fs.create(manifest(batch), true)
      try marker.write(files.mkString("\n").getBytes(UTF_8)) finally marker.close()
    }

    def abort(): Unit = { try close() finally fs.delete(directory(batch), true) }

    private def close(): Unit = if (out != null) { out.close(); out = null }
  }

  /** Files of a batch. A batch without a manifest means the checkpoint and its staged data no longer match. */
  def files(batch: Long): Seq[String] = {
    val content = try {
      val in = fs.open(manifest(batch))
      try scala.io.Source.fromInputStream(in, "UTF-8").mkString finally in.close()
    } catch {
      case e: FileNotFoundException => throw new IllegalStateException(
        s"Staged API data for batch $batch is missing from $root. Do not delete files under the checkpoint; " +
          "to load everything again, use a new checkpoint_path", e)
    }
    content.split("\n").filter(_.nonEmpty).map(name => new Path(directory(batch), name).toString).toSeq
  }

  /** Deletes batches that Spark has committed. */
  def deleteUpTo(batch: Long): Unit =
    if (fs.exists(rootPath)) fs.listStatus(rootPath).map(_.getPath).foreach { path =>
      if (path.getName.nonEmpty && path.getName.forall(_.isDigit) && path.getName.toLong <= batch) fs.delete(path, true)
    }
}

/**
 * Writes bad records and failed requests as JSON lines to
 * `<path>/reason=<reason>/date=<yyyy-MM-dd>/<checkpoint id>-<batch>.jsonl`. File names repeat when a batch is
 * attempted again, so a retry replaces its earlier files.
 */
class QuarantineWriter(path: String, conf: Configuration) {
  private val fs = new Path(path).getFileSystem(conf)

  class Batch(name: String) {
    private val open = mutable.LinkedHashMap.empty[String, OutputStream]
    private val date = LocalDate.now(ZoneOffset.UTC)

    def write(reason: String, detail: String, payload: String, url: String, page: Long, index: Option[Int],
              status: Option[Int], attempts: Int): Unit = {
      val out = open.getOrElseUpdate(reason,
        new BufferedOutputStream(fs.create(new Path(s"$path/reason=$reason/date=$date/$name.jsonl"), true)))
      val node = ApiClient.json.createObjectNode()
      node.put("quarantined_at", Instant.now().toString).put("detail", detail).put("url", url).put("page", page)
      index.foreach(i => node.put("record_index", i))
      status.foreach(s => node.put("http_status", s))
      node.put("attempts", attempts).put("payload", payload)
      out.write((node.toString + "\n").getBytes(UTF_8))
    }

    def close(): Unit = { open.values.foreach(_.close()); open.clear() }
  }

  def begin(name: String): Batch = new Batch(name)
}
