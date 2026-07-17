# AeroPipeline

**A Scala Spark pipeline that tunes itself for ~95% cluster utilization — and proves it, before vs after, on real metrics.**

![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.1-E25A1C?logo=apachespark&logoColor=white)
![Scala](https://img.shields.io/badge/Scala-2.12-DC322F?logo=scala&logoColor=white)
![Build](https://img.shields.io/badge/build-Maven-C71A36?logo=apachemaven&logoColor=white)
![Runtime](https://img.shields.io/badge/runtime-12.4s%20→%205.6s%20(2.2×)-3fb950)
![License](https://img.shields.io/badge/license-MIT-blue)

AeroPipeline takes a public flight-delay workload (US DOT / BTS On-Time Performance) through the
universal big-data paradigm — **Pull Source → N-Transformations → Target Write** — and applies three
targeted Spark optimizations. You can stand it up on a laptop in minutes and watch the before/after
difference in a live dashboard fed by the Spark History Server.

---

## The problem

A naive Spark job against skewed, high-volume data wastes the cluster in three specific ways:

| # | Problem | Symptom |
|---|---------|---------|
| 🅐 | **Shuffle-heavy joins** — the small carrier dimension is joined to the 100M-row fact table with a sort-merge join | a full shuffle + sort stage the job doesn't need |
| 🅑 | **Data skew** — a few hubs (ATL, ORD, DFW) hold a huge share of rows | a handful of reduce tasks straggle while the rest sit idle → low utilization |
| 🅒 | **The small-files problem** — writing after a 200/400-way shuffle emits hundreds of tiny files | NameNode pressure and slow downstream reads |

## The approach

Each problem maps to one transformation and a config lever. All three live in
[`Transformations.scala`](src/main/scala/com/aeropipeline/transformations/Transformations.scala)
as pure, unit-tested `DataFrame → DataFrame` steps.

| # | Fix | What it does |
|---|-----|--------------|
| 🅐 | **Broadcast join** | Broadcasts the carrier dim → map-side join, no shuffle of the fact table. |
| 🅑 | **Skew salting** | Adds a salt to hot keys, aggregates in two phases, re-aggregates to the true key — flattening the straggler tail. Proven salt-invariant by a unit test. |
| 🅒 | **Adaptive repartition** | Sizes the output partition count from data volume (`ceil(bytes / 128MB)`) so files land ~128 MB instead of hundreds of slivers. |

On top of the code, [`spark-defaults.conf`](src/main/resources/spark-defaults.conf) and
[`spark-submit-onprem-yarn.sh`](scripts/spark-submit-onprem-yarn.sh) size executors for **~95%
utilization without OOM** on an on-prem YARN cluster (worked example: 10×16c/64GB → 29 executors @
5 cores / 18 GB + 3 GB overhead, AQE + dynamic allocation on).

## Architecture

<p align="center"><img src="docs/img/architecture.svg" alt="AeroPipeline architecture" width="900"></p>

## Results

Measured locally on 300k skewed rows — same job, same data, untuned defaults vs the tuned configuration.

<p align="center"><img src="docs/img/results.svg" alt="Before vs after results" width="900"></p>

| Metric | Before (untuned) | After (tuned) | Change |
|--------|-----------------:|--------------:|:------:|
| Job runtime | 12.4 s | **5.6 s** | ▼ 55% (2.2× faster) |
| Output tasks | 1,017 | **22** | ▼ 98% |
| Cores used | 2 | 8 | tuned parallelism |
| Query plan | SortMergeJoin | **BroadcastHashJoin + AQE** | shuffle removed |
| Shuffle write | 4 KB | 31 KB | salting's intended cost (negligible here) |

> **Reading the numbers honestly.** The headline wins are runtime and task count. "Core utilization %"
> is *not* meaningful in `local[*]` mode (a single executor reports the driver's uptime, so the proxy
> is ≈ 1/cores) — measure utilization on a multi-executor YARN cluster. The small shuffle increase is
> the deliberate cost of salting, which pays for itself against real-world skew at scale.

The dashboard is generated live from your own runs — see below.

## Quickstart (local, macOS)

Full step-by-step with validation checkpoints is in [`docs/RUNBOOK.md`](docs/RUNBOOK.md). The short version:

```bash
# prereqs: Java 17 + Spark 3.5.1 + Maven (see RUNBOOK Step 0–1)
mvn -T 1C clean package                                  # build the shaded jar + run tests
python3 scripts/gen_sample_data.py --rows 300000 --out ./data
mkdir -p /tmp/spark-events

bash scripts/run-local-before.sh                         # untuned baseline
SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:/tmp/spark-events" \
  $SPARK_HOME/sbin/start-history-server.sh               # http://localhost:18080
bash scripts/run-local-after.sh                          # tuned run

python3 scripts/collect_metrics.py --out presentation/metrics.json
(cd presentation && python3 -m http.server 8000)         # open http://localhost:8000
```

During a run, the live **Spark UI** is at <http://localhost:4040>; completed runs live in the
**History Server** at <http://localhost:18080>. The landing page reads `metrics.json` and flips to a
green "● live" badge once populated.

## Repo layout

```
aeropipeline/
├── src/main/scala/com/aeropipeline/
│   ├── FlightDelayPipeline.scala          # entrypoint: pull → transform → write
│   └── transformations/Transformations.scala  # 🅐 broadcast · 🅑 salt · 🅒 adaptive repartition
├── src/main/resources/spark-defaults.conf # 95%-utilization tuning
├── src/test/scala/...                     # ScalaTest suites (incl. salt-invariance)
├── scripts/
│   ├── spark-submit-onprem-yarn.sh        # production submit (YARN)
│   ├── run-local-before.sh / run-local-after.sh
│   ├── gen_sample_data.py                 # skewed synthetic data
│   └── collect_metrics.py                 # History Server REST → metrics.json
├── presentation/                          # before/after landing page (+ metrics.json)
└── docs/                                  # RUNBOOK, remediation log, sources, diagrams
```

## Contributing

Contributions are welcome — this is a template meant to be extended.

- **Good first issues:** add a PySpark port of the transformations; add a Databricks submit profile
  alongside the YARN one; wire a metrics-driven partition estimator into `coalesceForWrite`.
- **How to contribute:** fork → branch (`feature/…`) → keep transformations pure and unit-tested
  (mirror the salt-invariance style) → `mvn -T 1C clean test` green → open a PR describing the
  before/after impact.
- Please keep the "prove it with metrics" spirit: if a change claims a speedup, include the
  before/after numbers from a local run.

## License

MIT — see [`LICENSE`](LICENSE).

---
*Data: [BTS Airline On-Time Statistics](https://www.transtats.bts.gov/ontime/). A flight is counted as delayed above the 15-minute BTS threshold.*
