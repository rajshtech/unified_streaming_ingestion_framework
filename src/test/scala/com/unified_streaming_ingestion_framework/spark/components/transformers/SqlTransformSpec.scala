package com.unified_streaming_ingestion_framework.spark.components.transformers

import com.typesafe.config.ConfigFactory
import com.unified_streaming_ingestion_framework.spark.{Orders, SparkTestSession}
import org.apache.spark.sql.AnalysisException
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SqlTransformSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  test("runs the query against the DataFrame registered under 'table'") {
    val out = SqlTransform("orders", "SELECT order_id, amount * 2 AS doubled FROM orders WHERE status = 'NEW'")
      .transform(Orders.sample.toDF())
    out.columns shouldBe Array("order_id", "doubled")
    out.as[(String, Double)].collect().sortBy(_._1) shouldBe Array(("o1", 100.0), ("o2", 300.0), ("o4", 600.0))
  }

  test("supports CASE, functions and aliases") {
    val out = SqlTransform("orders",
      """SELECT order_id,
        |       CASE WHEN amount >= 200 THEN 'HIGH' ELSE 'LOW' END AS band,
        |       upper(customer_id) AS customer
        |FROM orders""".stripMargin).transform(Orders.sample.toDF())
    out.as[(String, String, String)].collect().sortBy(_._1) shouldBe Array(
      ("o1", "LOW", "C1"), ("o2", "LOW", "C2"), ("o3", "HIGH", "C1"), ("o4", "HIGH", "C3"))
  }

  test("aggregations work on batch DataFrames (e.g. inside foreachBatch)") {
    val out = SqlTransform("orders", "SELECT customer_id, sum(amount) AS total FROM orders GROUP BY customer_id")
      .transform(Orders.sample.toDF())
    out.as[(String, Double)].collect().sortBy(_._1) shouldBe Array(("c1", 300.0), ("c2", 150.0), ("c3", 300.0))
  }

  test("works on a streaming DataFrame and the result stays streaming") {
    val stream = memoryStream(Orders.sample: _*)
    val out = SqlTransform("orders_stream", "SELECT order_id, amount FROM orders_stream WHERE amount > 100")
      .transform(stream.toDF())
    out.isStreaming shouldBe true
    runStream(out).map(r => (r.getString(0), r.getDouble(1))).sortBy(_._1) shouldBe
      Seq(("o2", 150.0), ("o3", 250.0), ("o4", 300.0))
  }

  test("can join a stream with a static lookup table") {
    Seq(("c1", "Gold"), ("c2", "Silver")).toDF("customer_id", "tier").createOrReplaceTempView("customers")
    val stream = memoryStream(Orders.sample: _*)
    val out = SqlTransform("orders_join",
      "SELECT o.order_id, c.tier FROM orders_join o JOIN customers c ON o.customer_id = c.customer_id")
      .transform(stream.toDF())
    runStream(out).map(r => (r.getString(0), r.getString(1))).sortBy(_._1) shouldBe
      Seq(("o1", "Gold"), ("o2", "Silver"), ("o3", "Gold"))
  }

  test("an invalid query fails with an AnalysisException") {
    an[AnalysisException] should be thrownBy
      SqlTransform("orders", "SELECT missing_col FROM orders").transform(Orders.sample.toDF())
  }

  test("rejects a blank table name or query") {
    an[IllegalArgumentException] should be thrownBy SqlTransform("", "SELECT 1")
    an[IllegalArgumentException] should be thrownBy SqlTransform("t", "  ")
  }

  test("is built from config and through the factory") {
    val config = ConfigFactory.parseString(
      """{ "type": "sql", "table": "orders_cfg", "query": "SELECT order_id FROM orders_cfg WHERE status = 'CANCELLED'" }""")
    val transform = StreamingTransformFactory.make(config)
    transform shouldBe a[SqlTransform]
    transform.key shouldBe "sql"
    transform.transform(Orders.sample.toDF()).as[String].collect() shouldBe Array("o3")
  }

  test("chains with filter and select transforms on a stream") {
    val config = ConfigFactory.parseString(
      """{
        |  "type": "chain",
        |  "chain": [
        |    { "type": "filter", "filters": ["status = 'NEW'"] },
        |    { "type": "sql", "table": "new_orders", "query": "SELECT order_id, customer_id, amount * 100 AS cents FROM new_orders" },
        |    { "type": "select", "selectExpr": ["order_id", "cast(cents as long) as cents"] },
        |    { "type": "filter", "filters": ["cents > 10000"] }
        |  ]
        |}""".stripMargin)
    val stream = memoryStream(Orders.sample: _*)
    val out = StreamingTransformFactory.make(config).transform(stream.toDF())
    runStream(out).map(r => (r.getString(0), r.getLong(1))).sortBy(_._1) shouldBe Seq(("o2", 15000L), ("o4", 30000L))
  }

  test("unknown transform types are rejected by the factory") {
    an[UnknownTransformTypeException] should be thrownBy
      StreamingTransformFactory.make(ConfigFactory.parseString("""{ "type": "nope" }"""))
  }
}
