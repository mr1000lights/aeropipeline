package com.aeropipeline.transformations

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/**
 * N-Transformations for the flight-delay pipeline.
 *
 * Each method is a pure DataFrame -> DataFrame step so it can be unit-tested in
 * isolation (see TransformationsSpec) and composed in FlightDelayPipeline.
 *
 * The three optimization triggers called out in Module 2 are implemented here:
 *   1. Broadcast join      -> enrichWithCarrier
 *   2. Skew salting        -> delaysByOriginSalted
 *   3. Adaptive repartition -> coalesceForWrite  (small-files mitigation)
 */
object Transformations {

  /** Trigger 1 — BROADCAST JOIN.
   * The carrier dimension (~1.6k rows) is tiny vs. the fact table (100M+ rows).
   * Forcing a broadcast turns a shuffle-hash/sort-merge join into a map-side join:
   * no shuffle of the large side, no exchange stage. AQE would often do this
   * automatically, but we make it explicit + deterministic for the hot path.
   */
  def enrichWithCarrier(flights: DataFrame, carriers: DataFrame): DataFrame = {
    flights.join(broadcast(carriers), Seq("Reporting_Airline"), "left")
  }

  /** Trigger 2 — SKEW SALTING.
   * A handful of hub origins (ATL, ORD, DFW) hold a disproportionate share of rows,
   * so a naive groupBy("Origin") overloads a few reduce partitions -> stragglers.
   * We add a salt in [0, saltFactor) to fan the hot keys across more partitions,
   * aggregate partially, then re-aggregate to the true key.
   */
  def delaysByOriginSalted(flights: DataFrame, saltFactor: Int = 16): DataFrame = {
    require(saltFactor > 0, "saltFactor must be positive")

    val salted = flights
      .withColumn("_salt", (rand() * saltFactor).cast("int"))
      .groupBy(col("Origin"), col("_salt"))
      .agg(
        sum(when(col("DepDelayMinutes").isNotNull, col("DepDelayMinutes")).otherwise(lit(0))).as("_partial_delay"),
        count(lit(1)).as("_partial_count")
      )

    salted
      .groupBy(col("Origin"))
      .agg(
        sum("_partial_delay").as("total_dep_delay_minutes"),
        sum("_partial_count").as("flight_count")
      )
      .withColumn(
        "avg_dep_delay_minutes",
        when(col("flight_count") > 0, col("total_dep_delay_minutes") / col("flight_count")).otherwise(lit(0.0))
      )
  }

  /** Filter to delayed flights only (a flight is 'delayed' at > 15 min per BTS). */
  def onlyDelayed(flights: DataFrame, thresholdMinutes: Int = 15): DataFrame =
    flights.filter(col("DepDelayMinutes") > thresholdMinutes)

  /** Derive route-level features used downstream. */
  def withRoute(flights: DataFrame): DataFrame =
    flights.withColumn("Route", concat_ws("-", col("Origin"), col("Dest")))

  /** Trigger 3 — ADAPTIVE REPARTITION (small-files mitigation).
   * Writing after a heavy shuffle with 200 shuffle partitions produces 200 tiny
   * files. We size the output partition count from the estimated data volume so
   * each file lands near targetFileMB, instead of hard-coding coalesce(1) (which
   * serializes the write) or leaving 200 slivers (which hammers the NameNode).
   *
   * partitions = ceil(estimatedBytes / (targetFileMB * 1MB)), clamped to >= 1.
   */
  def coalesceForWrite(df: DataFrame, estimatedBytes: Long, targetFileMB: Int = 128): DataFrame = {
    val targetBytes = targetFileMB.toLong * 1024L * 1024L
    val parts = math.max(1, math.ceil(estimatedBytes.toDouble / targetBytes).toInt)
    // repartition (not coalesce) to get an even distribution before write.
    df.repartition(parts)
  }

  /** Optional cache point for a DataFrame reused by multiple downstream branches. */
  def persistReused(df: DataFrame): DataFrame =
    df.persist(StorageLevel.MEMORY_AND_DISK_SER)
}
