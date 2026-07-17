#!/usr/bin/env bash
# BEFORE (untuned baseline) — local Spark run.
# Deliberately anti-tuned: AQE off, broadcast threshold disabled, fixed 200 shuffle
# partitions, only 2 cores. This is the "naive defaults" run for the comparison.
set -euo pipefail

JAR="${JAR:-target/aeropipeline-1.0.0.jar}"
DATA="${DATA:-./data}"
EVENTS_DIR="${EVENTS_DIR:-/tmp/spark-events}"
OUT="${OUT:-/tmp/aeropipeline-out-before}"
mkdir -p "${EVENTS_DIR}"
rm -rf "${OUT}"

spark-submit \
  --master "local[2]" \
  --name "AeroPipeline-BEFORE" \
  --class com.aeropipeline.FlightDelayPipeline \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir="file://${EVENTS_DIR}" \
  --conf spark.sql.adaptive.enabled=false \
  --conf spark.sql.adaptive.coalescePartitions.enabled=false \
  --conf spark.sql.adaptive.skewJoin.enabled=false \
  --conf spark.sql.shuffle.partitions=200 \
  --conf spark.sql.autoBroadcastJoinThreshold=-1 \
  "${JAR}" \
  --flights "${DATA}/flights.csv" \
  --carriers "${DATA}/carriers.csv" \
  --output "${OUT}" \
  --estimatedBytes 314572800 \
  --saltFactor 1

echo "BEFORE run complete. Event log in ${EVENTS_DIR}, output in ${OUT}"
