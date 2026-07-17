package com.aeropipeline

import com.aeropipeline.transformations.Transformations
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

/**
 * AeroPipeline entrypoint — the universal paradigm: PULL SOURCE -> N-TRANSFORMATIONS -> TARGET WRITE.
 *
 * Source : BTS "Reporting Carrier On-Time Performance" (flights fact) + carrier lookup (dim)
 * Transforms : enrich (broadcast) -> filter delayed -> route features -> salted origin aggregation
 * Target : Parquet, adaptively partitioned to avoid the small-files problem
 *
 * Configuration is passed via --conf and CLI args so the same jar runs unchanged
 * on the on-prem YARN cluster and in local test mode.
 */
object FlightDelayPipeline {

  case class Config(
      flightsPath: String,
      carriersPath: String,
      outputPath: String,
      estimatedInputBytes: Long,
      saltFactor: Int
  )

  def parse(args: Array[String]): Config = {
    val m = args
      .sliding(2, 2)
      .collect { case Array(k, v) if k.startsWith("--") => k.drop(2) -> v }
      .toMap

    Config(
      flightsPath        = m.getOrElse("flights", sys.error("--flights <path> required")),
      carriersPath       = m.getOrElse("carriers", sys.error("--carriers <path> required")),
      outputPath         = m.getOrElse("output", sys.error("--output <path> required")),
      // Feeds the adaptive write sizing (Trigger 3). Default ~10 GB.
      estimatedInputBytes = m.getOrElse("estimatedBytes", (10L * 1024 * 1024 * 1024).toString).toLong,
      saltFactor         = m.getOrElse("saltFactor", "16").toInt
    )
  }

  /** Pure transformation graph — no I/O — so it is fully unit-testable. */
  def build(flights: DataFrame, carriers: DataFrame, cfg: Config): DataFrame = {
    val enriched  = Transformations.enrichWithCarrier(flights, carriers) // broadcast join
    val delayed   = Transformations.onlyDelayed(enriched)
    val routed    = Transformations.withRoute(delayed)
    val aggregated = Transformations.delaysByOriginSalted(routed, cfg.saltFactor) // salting
    aggregated
  }

  def run(spark: SparkSession, cfg: Config): Unit = {
    // PULL SOURCE
    val flights  = spark.read.option("header", "true").option("inferSchema", "true").csv(cfg.flightsPath)
    val carriers = spark.read.option("header", "true").option("inferSchema", "true").csv(cfg.carriersPath)

    // N-TRANSFORMATIONS
    val result = build(flights, carriers, cfg)

    // TARGET WRITE — adaptive partition count (small-files mitigation, Trigger 3)
    Transformations
      .coalesceForWrite(result, cfg.estimatedInputBytes)
      .write
      .mode(SaveMode.Overwrite)
      .parquet(cfg.outputPath)
  }

  def main(args: Array[String]): Unit = {
    val cfg = parse(args)
    // NOTE: do NOT call .appName() here — a programmatic app name overrides the
    // spark-submit --name flag, which would collapse BEFORE/AFTER runs into one name
    // in the History Server. Let --name (or spark.app.name) win instead.
    val spark = SparkSession.builder()
      // These are also set on spark-submit; kept here as a safety net for defaults.
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.skewJoin.enabled", "true")
      .getOrCreate()

    try {
      run(spark, cfg)
    } finally {
      spark.stop()
    }
  }
}
