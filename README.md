# AeroPipeline

**A Scala Spark pipeline that tunes itself toward ~95% cluster utilization — and proves every claim with before/after metrics.**

![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-E25A1C?logo=apachespark&logoColor=white)
![Scala](https://img.shields.io/badge/Scala-2.12-DC322F?logo=scala&logoColor=white)
![Build](https://img.shields.io/badge/build-Maven-C71A36?logo=apachemaven&logoColor=white)
![CI](https://github.com/mr1000lights/aeropipeline/actions/workflows/ci.yml/badge.svg)
![Runtime](https://img.shields.io/badge/runtime-12.4s%20→%205.6s%20(2.2×)-3fb950)
![License](https://img.shields.io/badge/license-MIT-blue)

---

## Project description

AeroPipeline is a reference implementation of a **performance-engineered Spark batch job**. It
runs a real-world workload — US DOT / BTS airline on-time data, aggregated into delay statistics
per origin airport — through the universal big-data pattern **Pull Source → N-Transformations →
Target Write**, and fixes the three inefficiencies that waste most Spark clusters: shuffle-heavy
joins, data skew, and the small-files problem.

The intent is not the flight-delay answer itself. It is a **repeatable, measurable method for
making a Spark job cheaper and faster**: every optimization is a small, pure, unit-tested
transformation; every cluster setting is derived from the node shape rather than guessed; and
every speedup is shown with numbers pulled from the Spark History Server, not asserted.

It doubles as a template: swap in your own source, transformations and target, keep the
tuning, tests and benchmark harness.

---

## The problem

A naively written Spark job on skewed, high-volume data under-uses the cluster you are paying for.
On the BTS workload this shows up in three specific ways:

| # | Problem | Why it happens | Symptom |
|---|---------|----------------|---------|
| 🅐 | **Shuffle-heavy joins** | A tiny carrier lookup table is joined to a 100M-row fact table with a sort-merge join. | An entire shuffle + sort stage the job doesn't need. |
| 🅑 | **Data skew** | A few hub airports (ATL, ORD, DFW) own a large share of rows, so their reduce tasks get most of the data. | A handful of straggler tasks run long while the rest of the cluster sits idle. |
| 🅒 | **Small-files problem** | Writing straight after a 200/400-way shuffle emits one file per partition. | Hundreds of tiny Parquet files → NameNode pressure and slow downstream reads. |

On top of the code, default executor sizing (1 core / small heap) leaves cluster cores and memory
idle, while aggressive sizing without overhead headroom causes OOM container kills. The goal is a
steady **~95% utilization with no OOM**.

---

## Approach

Each problem maps to one transformation plus one configuration lever. All transformations live in
[`Transformations.scala`](src/main/scala/com/aeropipeline/transformations/Transformations.scala) as
pure `DataFrame → DataFrame` functions, each covered by a unit test.

| # | Fix | How it works | Config lever |
|---|-----|--------------|--------------|
| 🅐 | **Broadcast join** | The carrier dimension is broadcast to every executor, turning the join map-side — the fact table is never shuffled. | `spark.sql.autoBroadcastJoinThreshold=64m` |
| 🅑 | **Skew salting** | Hot keys get a random salt, aggregation runs in two phases (salted, then re-aggregated on the true key), spreading a hub's rows across many tasks. A test proves results are identical with and without salt. | `spark.sql.adaptive.skewJoin.enabled=true` |
| 🅒 | **Adaptive write partitioning** | The output partition count is computed from data volume — `ceil(bytes / 128 MB)` — so files land at ~128 MB instead of hundreds of slivers. | `spark.sql.adaptive.advisoryPartitionSizeInBytes=128m` |
| 🅓 | **Executor sizing for ~95%** | Derived from node shape: reserve 1 core + 1 GB per node for the OS, 5 cores per executor, memory split into heap + 3 GB overhead. Worked example 10 × 16c/64GB → 29 executors @ 5c / 18 GB. | [`spark-defaults.conf`](src/main/resources/spark-defaults.conf), [`spark-submit-onprem-yarn.sh`](scripts/spark-submit-onprem-yarn.sh) |
| 🅔 | **Anti-OOM baseline** | AQE (coalescing + skew-join), dynamic allocation with shuffle tracking, G1GC, Kryo, speculation for stragglers. | `spark.sql.adaptive.*`, `spark.dynamicAllocation.*` |

Every change is logged with file and line references in the
[Performance Remediation Log](docs/PERFORMANCE_REMEDIATION_LOG.md) (R-01 … R-05).

**Build & CI.** The Maven build compiles Scala incrementally with parallel backend phases, and
GitHub Actions ([`ci.yml`](.github/workflows/ci.yml)) runs the test suite as a three-way matrix —
one runner per ScalaTest tag (`fast`, `transform`, `integration`) — before building the shaded
deploy jar.

---

## Architecture

<p align="center"><img src="docs/img/architecture.svg" alt="AeroPipeline architecture" width="900"></p>

```mermaid
flowchart LR
    subgraph SRC["Pull Source"]
        F[flights.csv<br/>BTS fact table]
        C[carriers.csv<br/>dimension]
    end
    subgraph TX["N-Transformations"]
        A["🅐 enrichWithCarrier<br/>broadcast join"] --> D["onlyDelayed<br/>&gt;15 min BTS"] --> R[withRoute] --> B["🅑 delaysByOriginSalted<br/>2-phase salted agg"]
    end
    subgraph TGT["Target Write"]
        W["🅒 coalesceForWrite<br/>ceil(bytes / 128 MB)"] --> P[(Parquet)]
    end
    F --> A
    C -. broadcast .-> A
    B --> W
    G[gen_sample_data.py<br/>skewed synthetic] --> F
    P -.-> EV[Spark event logs] --> HS[History Server<br/>REST API] --> M[collect_metrics.py<br/>metrics.json] --> UI[presentation/<br/>before vs after]
```

| Layer | Technology |
|-------|------------|
| Language / build | Scala 2.12, Maven (scala-maven-plugin, shade, ScalaTest) |
| Engine | Apache Spark 3.5.1 — AQE, dynamic allocation, Kryo, G1GC |
| Runtime | Local `local[*]` for validation; on-prem Hadoop/YARN (cluster mode) for production |
| CI | GitHub Actions — sharded ScalaTest matrix, cached `~/.m2`, shaded jar artifact |
| Observability | Spark UI (:4040), Spark History Server (:18080) REST API → `metrics.json` → static dashboard |

---

## Results & validation

### 1. Measured locally — before vs after

Same job, same 300k skewed rows, untuned defaults vs tuned configuration. Numbers are pulled from
the Spark History Server by [`collect_metrics.py`](scripts/collect_metrics.py).

<p align="center"><img src="docs/img/results.svg" alt="Before vs after results" width="900"></p>

| Metric | Before (untuned) | After (tuned) | Change |
|--------|-----------------:|--------------:|:------:|
| Job runtime | 12.4 s | **5.6 s** | ▼ 55% (2.2× faster) |
| Output tasks | 1,017 | **22** | ▼ 98% |
| Cores used | 2 | 8 | tuned parallelism |
| Query plan | SortMergeJoin | **BroadcastHashJoin + AQE** | shuffle removed |
| Shuffle write | 4 KB | 31 KB | salting's intended cost |

### 2. Correctness — automated tests

| Suite | CI shard | What it proves |
|-------|----------|----------------|
| `TransformationsSpec` | `fast`, `transform` | Broadcast enrichment, 15-minute delay filter, route derivation, partition-count math, rejection of salt ≤ 0, and **salt-invariance**: `delaysByOriginSalted(df, 16) == delaysByOriginSalted(df, 1)` — salting changes data distribution, never the answer. |
| `FlightDelayPipelineSpec` | `integration` | Full `build()` composition and a source → transform → Parquet round trip with adaptively sized output. |

### 3. Modeled for on-prem YARN (not yet measured)

Reference cluster 10 × 16 vCores × 64 GB, medium-to-high BTS workload (~500 MB – 10 GB):

| Metric | Baseline | Optimized |
|--------|----------|-----------|
| Steady-state core utilization | ~55–65% | **~95%** |
| Reduce-stage node idle time | high (hub skew) | **↓ ~40%** |
| Output files | ~400 slivers | **~8 × ~128 MB** |
| OOM / container kills | intermittent | none observed locally |

> **Reading the numbers honestly.** Section 1 is measured; Section 3 is an engineering estimate from
> the config model and DAG analysis, clearly labeled as such. "Core utilization %" is not meaningful in
> `local[*]` mode (one executor), so it must be measured on a multi-executor cluster. The small
> shuffle-write increase is the deliberate cost of salting, which pays for itself against real skew
> at scale. Full details: [Validation & Benchmark Report](docs/VALIDATION_BENCHMARK_REPORT.md).

---

## Quickstart (local, macOS)

The step-by-step guide with checkpoints is in [`docs/RUNBOOK.md`](docs/RUNBOOK.md). Short version:

```bash
# prereqs: Java 17 + Spark 3.5.1 + Maven (RUNBOOK steps 0–1)
mvn -T 1C clean package                                  # build the shaded jar + run tests
python3 scripts/gen_sample_data.py --rows 300000 --out ./data
mkdir -p /tmp/spark-events

bash scripts/run-local-before.sh                         # untuned baseline
SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:/tmp/spark-events" \
  $SPARK_HOME/sbin/start-history-server.sh               # http://localhost:18080
bash scripts/run-local-after.sh                          # tuned run

python3 scripts/collect_metrics.py --out presentation/metrics.json
(cd presentation && python3 -m http.server 8000)         # http://localhost:8000
```

Run a single test shard the way CI does: `mvn test -Dsuite.group=transform`.

---

## Scope for improvement

| Area | Next step | Why it matters |
|------|-----------|----------------|
| **Measured cluster numbers** | Run `spark-submit-onprem-yarn.sh` on a real BTS month in HDFS and replace the modeled table with Spark UI / History Server figures. | Turns the ~95% utilization and ~40% idle-time claims from estimates into evidence. |
| **Databricks target** | Add a cluster spec + job definition for AWS / Azure / GCP Databricks alongside the YARN profile, with Photon and autoscaling. | Covers the cloud migration path, not just on-prem. |
| **Metrics-driven partitioning** | Feed real input size (from file listing or table stats) into `coalesceForWrite` instead of the `--estimatedBytes` argument. | Removes a manual input and keeps files near 128 MB as volumes change. |
| **Adaptive salting** | Detect hot keys from a sample and salt only those, with the salt factor sized from the skew ratio. | Avoids paying the salting shuffle cost on keys that aren't skewed. |
| **PySpark port** | Mirror the transformations and tests in PySpark. | Same method for Python-first teams. |
| **Scale benchmark** | Benchmark Low / Medium / High tiers (OpenFlights → one BTS month → full 1987–2025 history). | Shows how each optimization's payoff grows with data size. |
| **CI performance gate** | Run a small benchmark in CI and fail the build if runtime or task count regresses past a threshold. | Keeps the speedups from silently eroding. |

---

## Repo layout

```
aeropipeline/
├── .github/workflows/ci.yml               # sharded test matrix + shaded jar
├── src/main/scala/com/aeropipeline/
│   ├── FlightDelayPipeline.scala          # entrypoint: pull → transform → write
│   └── transformations/Transformations.scala  # 🅐 broadcast · 🅑 salt · 🅒 adaptive repartition
├── src/main/resources/spark-defaults.conf # ~95%-utilization tuning
├── src/test/scala/...                     # ScalaTest suites (incl. salt-invariance)
├── scripts/
│   ├── spark-submit-onprem-yarn.sh        # production submit (YARN)
│   ├── run-local-before.sh / run-local-after.sh
│   ├── gen_sample_data.py                 # skewed synthetic data
│   └── collect_metrics.py                 # History Server REST → metrics.json
├── presentation/                          # before/after landing page (+ metrics.json)
└── docs/                                  # runbook, remediation log, benchmark report, sources, diagrams
```

## Contributing

Contributions are welcome — pick anything from *Scope for improvement*.
Fork → branch (`feature/…`) → keep transformations pure and unit-tested → `mvn -T 1C clean test`
green → open a PR with before/after numbers from a local run. If a change claims a speedup, prove it.

## License

MIT — see [`LICENSE`](LICENSE).

---
*Data: [BTS Airline On-Time Statistics](https://www.transtats.bts.gov/ontime/). A flight counts as delayed above the 15-minute BTS threshold.*
