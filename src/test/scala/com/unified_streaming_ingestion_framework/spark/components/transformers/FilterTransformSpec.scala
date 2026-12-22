package com.unified_streaming_ingestion_framework.spark.components.transformers

import com.typesafe.config.ConfigFactory
import com.unified_streaming_ingestion_framework.spark.{Order, Orders, SparkTestSession}
import org.apache.spark.sql.AnalysisException
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class FilterTransformSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  test("a single filter keeps only matching rows") {
    val out = FilterTransform(Seq("status = 'NEW'")).transform(Orders.sample.toDF())
    out.as[Order].collect().map(_.order_id).sorted shouldBe Array("o1", "o2", "o4")
  }

  test("multiple filters are combined with AND, in order") {
    val out = FilterTransform(Seq("status = 'NEW'", "amount > 100")).transform(Orders.sample.toDF())
    out.as[Order].collect().map(_.order_id).sorted shouldBe Array("o2", "o4")
  }

  test("does not change the schema") {
    val df = Orders.sample.toDF()
    FilterTransform(Seq("amount > 0")).transform(df).schema shouldBe df.schema
  }

  test("a filter matching nothing returns an empty DataFrame") {
    FilterTransform(Seq("amount > 1000000")).transform(Orders.sample.toDF()).count() shouldBe 0
  }

  test("supports SQL functions and IN / LIKE expressions") {
    val out = FilterTransform(Seq("lower(status) IN ('new')", "customer_id LIKE 'c%'", "order_id <> 'o1'"))
      .transform(Orders.sample.toDF())
    out.as[Order].collect().map(_.order_id).sorted shouldBe Array("o2", "o4")
  }

  test("null-safe: rows where the condition is NULL are dropped") {
    val df = Seq(("a", Some(1)), ("b", None), ("c", Some(5))).toDF("id", "n")
    FilterTransform(Seq("n > 2")).transform(df).as[(String, Option[Int])].collect() shouldBe Array(("c", Some(5)))
  }

  test("works on a streaming DataFrame") {
    val stream = memoryStream(Orders.sample: _*)
    val out = FilterTransform(Seq("status = 'NEW'", "amount >= 150")).transform(stream.toDF())
    out.isStreaming shouldBe true
    runStream(out).map(_.getAs[String]("order_id")).sorted shouldBe Seq("o2", "o4")
  }

  test("an unknown column fails with an AnalysisException") {
    an[AnalysisException] should be thrownBy
      FilterTransform(Seq("no_such_column = 1")).transform(Orders.sample.toDF())
  }

  test("rejects an empty filter list and blank expressions") {
    an[IllegalArgumentException] should be thrownBy FilterTransform(Seq.empty[String])
    an[IllegalArgumentException] should be thrownBy FilterTransform(Seq("amount > 1", "  "))
  }

  test("is built from config and through the factory") {
    val config = ConfigFactory.parseString("""{ "type": "filter", "filters": ["status = 'NEW'", "amount > 100"] }""")
    FilterTransform(config).filters shouldBe Seq("status = 'NEW'", "amount > 100")

    val transform = StreamingTransformFactory.make(config)
    transform shouldBe a[FilterTransform]
    transform.key shouldBe "filter"
    transform.transform(Orders.sample.toDF()).count() shouldBe 2
  }

  test("config without 'filters' fails clearly") {
    a[com.typesafe.config.ConfigException.Missing] should be thrownBy
      FilterTransform(ConfigFactory.parseString("""{ "type": "filter" }"""))
  }
}
