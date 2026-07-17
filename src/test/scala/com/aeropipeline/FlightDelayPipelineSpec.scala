package com.aeropipeline

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.Tag

object Integration extends Tag("integration")

/**
 * End-to-end validation of the build() transformation graph and a full
 * source->transform->write round trip against a temp Parquet target.
 * Tagged 'integration' so it runs on its own CI shard.
 */
class FlightDelayPipelineSpec extends AnyFunSuite with BeforeAndAfterAll {

  @transient private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession.builder()
      .master("local[*]")
      .appName("FlightDelayPipelineSpec")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  test("build() composes enrich->filter->route->salted-agg correctly", Integration) {
    val s = spark
    import s.implicits._

    val flights = Seq(
      ("AA", "ATL", "ORD", 40.0),
      ("AA", "ATL", "ORD", 5.0),
      ("DL", "ORD", "DFW", 90.0)
    ).toDF("Reporting_Airline", "Origin", "Dest", "DepDelayMinutes")

    val carriers = Seq(("AA", "American"), ("DL", "Delta"))
      .toDF("Reporting_Airline", "CarrierName")

    val cfg = FlightDelayPipeline.Config("", "", "", 1L, 16)
    val result = FlightDelayPipeline.build(flights, carriers, cfg)

    val counts = result.collect()
      .map(r => r.getAs[String]("Origin") -> r.getAs[Long]("flight_count")).toMap

    assert(counts("ATL") == 1) // only the 40-min flight passes the 15-min filter
    assert(counts("ORD") == 1)
  }

  test("full run writes an adaptively-partitioned Parquet target", Integration) {
    val s = spark
    import s.implicits._

    val tmp = java.nio.file.Files.createTempDirectory("aeropipe-out").toFile
    val flightsPath = new java.io.File(tmp, "flights.csv").getAbsolutePath
    val carriersPath = new java.io.File(tmp, "carriers.csv").getAbsolutePath
    val outPath = new java.io.File(tmp, "out").getAbsolutePath

    Seq(("AA", "ATL", "ORD", 40.0), ("DL", "ORD", "DFW", 90.0))
      .toDF("Reporting_Airline", "Origin", "Dest", "DepDelayMinutes")
      .coalesce(1).write.option("header", "true").mode("overwrite").csv(flightsPath)

    Seq(("AA", "American"), ("DL", "Delta"))
      .toDF("Reporting_Airline", "CarrierName")
      .coalesce(1).write.option("header", "true").mode("overwrite").csv(carriersPath)

    val cfg = FlightDelayPipeline.Config(flightsPath, carriersPath, outPath, 300L * 1024 * 1024, 16)
    FlightDelayPipeline.run(spark, cfg)

    val readBack = spark.read.parquet(outPath)
    assert(readBack.count() == 2) // ATL + ORD origins
    assert(readBack.columns.contains("avg_dep_delay_minutes"))
  }
}
