package com.aeropipeline

import com.aeropipeline.transformations.Transformations
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.Tag

// Tags map 1:1 to the CI shard names (fast / transform / integration) so the
// GitHub Actions matrix and Jenkins parallel stages can select suites by group.
object Fast extends Tag("fast")
object Transform extends Tag("transform")

/** Unit-level validation of the N-Transformations (Module 3, local test suite). */
class TransformationsSpec extends AnyFunSuite with BeforeAndAfterAll {

  @transient private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[*]")
      .appName("TransformationsSpec")
      .config("spark.sql.shuffle.partitions", "8") // keep local shuffles small + fast
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  import Transformations._

  private def flightsFixture() = {
    val s = spark
    import s.implicits._
    Seq(
      // Reporting_Airline, Origin, Dest, DepDelayMinutes
      ("AA", "ATL", "ORD", 40.0),
      ("AA", "ATL", "ORD", 10.0),   // not delayed (<=15)
      ("DL", "ATL", "DFW", 60.0),
      ("UA", "ORD", "LAX", 20.0),
      ("DL", "DFW", "ATL", 0.0)     // not delayed
    ).toDF("Reporting_Airline", "Origin", "Dest", "DepDelayMinutes")
  }

  private def carriersFixture() = {
    val s = spark
    import s.implicits._
    Seq(
      ("AA", "American Airlines"),
      ("DL", "Delta Air Lines"),
      ("UA", "United Airlines")
    ).toDF("Reporting_Airline", "CarrierName")
  }

  test("enrichWithCarrier attaches carrier name via broadcast join", Fast) {
    val out = enrichWithCarrier(flightsFixture(), carriersFixture())
    assert(out.columns.contains("CarrierName"))
    assert(out.count() == 5) // left join preserves all flight rows
    val aa = out.filter("Reporting_Airline = 'AA'").select("CarrierName").distinct().collect()
    assert(aa.head.getString(0) == "American Airlines")
  }

  test("onlyDelayed keeps flights above the 15-minute BTS threshold", Fast) {
    val out = onlyDelayed(flightsFixture())
    assert(out.count() == 3) // 40, 60, 20
  }

  test("withRoute derives Origin-Dest route key", Transform) {
    val out = withRoute(flightsFixture())
    val routes = out.select("Route").as[String](org.apache.spark.sql.Encoders.STRING).collect().toSet
    assert(routes.contains("ATL-ORD"))
    assert(routes.contains("ORD-LAX"))
  }

  test("delaysByOriginSalted produces salt-invariant aggregates", Transform) {
    // Salting must not change the final numbers — only the shuffle distribution.
    val delayed = onlyDelayed(flightsFixture())
    val a = delaysByOriginSalted(delayed, saltFactor = 16)
    val b = delaysByOriginSalted(delayed, saltFactor = 1)

    def asMap(df: org.apache.spark.sql.DataFrame) =
      df.collect().map(r => r.getAs[String]("Origin") -> r.getAs[Long]("flight_count")).toMap

    assert(asMap(a) == asMap(b), "salt factor must not affect final counts")
    // ATL has 1 delayed (40), DL ATL->DFW is Origin ATL too (60) => ATL count 2
    assert(asMap(a)("ATL") == 2)
    assert(asMap(a)("ORD") == 1)
  }

  test("coalesceForWrite sizes partitions from estimated bytes", Transform) {
    val df = flightsFixture()
    // 300 MB estimate, 128 MB target => ceil(300/128) = 3 partitions
    val out = coalesceForWrite(df, estimatedBytes = 300L * 1024 * 1024, targetFileMB = 128)
    assert(out.rdd.getNumPartitions == 3)

    // Tiny input must still yield at least 1 partition (never 0).
    val tiny = coalesceForWrite(df, estimatedBytes = 1L, targetFileMB = 128)
    assert(tiny.rdd.getNumPartitions == 1)
  }

  test("delaysByOriginSalted rejects non-positive salt factor", Fast) {
    assertThrows[IllegalArgumentException](delaysByOriginSalted(flightsFixture(), saltFactor = 0))
  }
}
