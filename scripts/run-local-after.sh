#!/usr/bin/env bash
# AFTER (tuned) — local Spark run.
# All optimization levers on: AQE + coalesce + skew join, broadcast enabled, all
# cores, salting active. This mirrors the on-prem tuning, scaled to a laptop.
set -euo pipefail

JAR="${JAR:-target/aeropipeline-1.0.0.jar}"
DATA="${DATA:-./data}"
EVENTS_DIR="${EVENTS_DIR:-/tmp/spark-events}"
OUT="${OUT:-/tmp/aeropipeline-out-after}"
mkdir -p "${EVENTS_DIR}"
rm -rf "${OUT}"

spark-submit \
  --master "local[*]" \
  --name "AeroPipeline-AFTER" \
  --class com.aeropipeline.FlightDelayPipeline \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir="file://${EVENTS_DIR}" \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.adaptive.advisoryPartitionSizeInBytes=128m \
  --conf spark.sql.adaptive.skewJoin.enabled=true \
  --conf spark.sql.shuffle.partitions=400 \
  --conf spark.sql.autoBroadcastJoinThreshold=64m \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  "${JAR}" \
  --flights "${DATA}/flights.csv" \
  --carriers "${DATA}/carriers.csv" \
  --output "${OUT}" \
  --estimatedBytes 314572800 \
  --saltFactor 16

echo "AFTER run complete. Event log in ${EVENTS_DIR}, output in ${OUT}"
