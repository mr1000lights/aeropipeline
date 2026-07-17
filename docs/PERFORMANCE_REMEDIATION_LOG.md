# Module 2 — Performance Remediation Log

Stack: **Scala Spark 3.5.1 on on-prem Hadoop/YARN.** Each entry maps a detected
optimization trigger to a file:line, the remediation, and the recommended config.

Legend: 🟥 wide-transformation / shuffle risk · 🟨 skew · 🟦 small-files · 🟩 resource

---

### R-01 🟥 Broadcast the carrier dimension to eliminate a shuffle join
- **Location:** `src/main/scala/com/aeropipeline/transformations/Transformations.scala:33` (`enrichWithCarrier`)
- **Symptom (pre-fix pattern):** `flights.join(carriers, "Reporting_Airline")` triggers a
  sort-merge join → full shuffle of the 100M-row fact table.
- **Remediation:** wrap the dim in `broadcast(...)` → map-side join, no exchange stage.
- **Config:** `spark.sql.autoBroadcastJoinThreshold=64m` (carrier dim ≪ 64 MB).
- **Expected effect:** removes one shuffle + sort stage from the DAG; ~30–45% wall-clock cut on the join.

```scala
flights.join(broadcast(carriers), Seq("Reporting_Airline"), "left")
```

---

### R-02 🟨 Salt hub-origin keys to eliminate aggregation skew
- **Location:** `src/main/scala/com/aeropipeline/transformations/Transformations.scala:48` (`delaysByOriginSalted`)
- **Symptom:** `groupBy("Origin")` concentrates ATL/ORD/DFW into a few reduce partitions → stragglers, idle executors, tail latency.
- **Remediation:** two-phase agg — salt key in `[0,16)`, partial-aggregate, then re-aggregate to true key.
- **Config:** `spark.sql.adaptive.skewJoin.enabled=true` as a backstop; salting handles the groupBy path AQE won't.
- **Expected effect:** flattens partition-time distribution; node idle time on the reduce stage drops materially.

```scala
.withColumn("_salt", (rand() * saltFactor).cast("int"))
.groupBy(col("Origin"), col("_salt")).agg(...)   // phase 1
.groupBy(col("Origin")).agg(...)                 // phase 2
```

---

### R-03 🟦 Adaptive write partitioning to defeat the small-files problem
- **Location:** `src/main/scala/com/aeropipeline/transformations/Transformations.scala:88` (`coalesceForWrite`)
- **Symptom:** writing after a 400-partition shuffle emits 400 tiny Parquet files → NameNode pressure, slow downstream reads.
- **Remediation:** compute `partitions = ceil(estimatedBytes / 128MB)` and `repartition` before write; never a blind `coalesce(1)`.
- **Config:** `spark.sql.adaptive.coalescePartitions.enabled=true`, `advisoryPartitionSizeInBytes=128m`.
- **Expected effect:** output files land ~128 MB each; file count drops from hundreds to a handful.

```scala
val parts = math.max(1, math.ceil(estimatedBytes.toDouble / (128*1024*1024)).toInt)
df.repartition(parts)
```

---

### R-04 🟩 Executor sizing for ~95% utilization without OOM
- **Location:** `src/main/resources/spark-defaults.conf`, `scripts/spark-submit-onprem-yarn.sh`
- **Symptom:** default 1-core / 1 GB executors under-pack a 16c/64 GB node → wasted cores OR fat executors → GC-driven OOM.
- **Remediation:** 5 cores × 18 GB heap + 3 GB overhead → 3 executors/node × 10 nodes − 1 driver = 29 executors.
- **Config:** see `spark-defaults.conf`; dynamic allocation 4→29 keeps utilization high while draining idle slots.
- **Expected effect:** steady-state ~95% core occupancy; overhead headroom prevents container kills.

---

### R-05 🟩 AQE + G1GC + Kryo as the standing anti-OOM baseline
- **Location:** `src/main/resources/spark-defaults.conf`
- **Remediation:** enable AQE (coalesce + skew join), Kryo serialization, G1GC, speculation for stragglers.
- **Expected effect:** fewer OOMs from oversized shuffle partitions; better tail-latency recovery on heterogeneous nodes.

---

## Summary table

| ID | Type | File:Line | Lever | Config key |
|----|------|-----------|-------|------------|
| R-01 | Broadcast | Transformations.scala:33 | map-side join | autoBroadcastJoinThreshold |
| R-02 | Skew | Transformations.scala:48 | salt keys | adaptive.skewJoin.enabled |
| R-03 | Small files | Transformations.scala:88 | adaptive repartition | advisoryPartitionSizeInBytes |
| R-04 | Resource | spark-defaults.conf | executor sizing | executor.cores/memory |
| R-05 | Resource | spark-defaults.conf | AQE/GC/Kryo | adaptive.enabled |

> Line numbers are current as of this generation. Re-run the scan after edits; the shade
> plugin keeps Spark `provided`, so none of these change the deploy-jar contents.
