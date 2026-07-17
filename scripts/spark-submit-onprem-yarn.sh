#!/usr/bin/env bash
# AeroPipeline — YARN cluster-mode submit tuned for ~95% utilization.
# Numbers match src/main/resources/spark-defaults.conf (10x16c/64GB reference cluster).
# Override via env vars before calling if your node shape differs.
set -euo pipefail

JAR="${JAR:-target/aeropipeline-1.0.0.jar}"
CLASS="com.aeropipeline.FlightDelayPipeline"

FLIGHTS="${FLIGHTS:-hdfs:///data/bts/ontime/flights/}"
CARRIERS="${CARRIERS:-hdfs:///data/bts/lookup/carriers.csv}"
OUTPUT="${OUTPUT:-hdfs:///data/aeropipeline/delay_by_origin/}"
ESTIMATED_BYTES="${ESTIMATED_BYTES:-10737418240}"   # 10 GB; feeds adaptive write sizing
SALT_FACTOR="${SALT_FACTOR:-16}"

spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name AeroPipeline-FlightDelay \
  --class "${CLASS}" \
  --num-executors 29 \
  --executor-cores 5 \
  --executor-memory 18g \
  --driver-cores 5 \
  --driver-memory 18g \
  --conf spark.executor.memoryOverhead=3g \
  --conf spark.dynamicAllocation.enabled=true \
  --conf spark.dynamicAllocation.shuffleTracking.enabled=true \
  --conf spark.dynamicAllocation.minExecutors=4 \
  --conf spark.dynamicAllocation.maxExecutors=29 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.adaptive.advisoryPartitionSizeInBytes=128m \
  --conf spark.sql.adaptive.skewJoin.enabled=true \
  --conf spark.sql.shuffle.partitions=400 \
  --conf spark.sql.autoBroadcastJoinThreshold=64m \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.executor.extraJavaOptions="-XX:+UseG1GC -XX:+UseStringDeduplication" \
  --conf spark.speculation=true \
  "${JAR}" \
  --flights "${FLIGHTS}" \
  --carriers "${CARRIERS}" \
  --output "${OUTPUT}" \
  --estimatedBytes "${ESTIMATED_BYTES}" \
  --saltFactor "${SALT_FACTOR}"
