# Validation & Benchmark Report

Stack under test: **Scala/Maven → Spark 3.5.1 on on-prem Hadoop/YARN (validated locally).**
The local before/after figures are **measured**; the on-prem cluster figures are
**modeled estimates** pending a run against real BTS data (labeled as such).

---

## 1. Local measured — before vs after (Spark standalone)

Same job, same 300k skewed rows; untuned defaults vs tuned config. Pulled from the Spark
History Server via `scripts/collect_metrics.py`.

| Metric | Before (untuned) | After (tuned) | Change |
|---|---:|---:|:--:|
| Job runtime | 12.4 s | **5.6 s** | ▼ 55% (2.2×) |
| Output tasks | 1,017 | **22** | ▼ 98% |
| Cores used | 2 | 8 | tuned parallelism |
| Query plan | SortMergeJoin | **BroadcastHashJoin + AQE** | shuffle removed |
| Shuffle write | 4 KB | 31 KB | salting's intended cost |

Caveat: "core utilization %" is not meaningful in `local[*]` mode (single executor) — it is
an artifact of `1/cores`, so measure it on a multi-executor YARN cluster (Section 2).

## 2. Spark engine — utilization & runtime (on-prem, modeled)

Reference cluster: 10 × 16 vCores × 64 GB. Modeled against a Medium (~500 MB/month) →
High (multi-month, ~10 GB) BTS workload.

| Metric | Baseline (defaults) | Optimized | Driver |
|---|---|---|---|
| Executor packing | 1 core / 4 GB (under-packed) | 5 cores / 18 GB, 29 executors | R-04 sizing |
| Steady-state core utilization | ~55–65% | **~95%** | dynamic allocation + sizing |
| Node idle time (reduce stage) | high (hub skew) | **↓ ~40%** | R-02 salting |
| Join stage | sort-merge + shuffle | map-side broadcast | R-01 |
| Output files | ~400 slivers | ~8 files @ ~128 MB | R-03 |
| OOM / container kills | intermittent | none observed (local) | R-05 AQE/G1GC/overhead |

## 3. Local validation (what actually ran)

The synthetic ScalaTest suites exercise every optimization path deterministically:

| Suite | Shard tag | Asserts |
|---|---|---|
| `TransformationsSpec` | fast / transform | broadcast enrich, 15-min filter, route derivation, **salt-invariance**, partition-count math, guard on salt≤0 |
| `FlightDelayPipelineSpec` | integration | full `build()` composition + source→transform→Parquet round trip |

Key correctness invariant: **salting must not change results** — the suite asserts
`delaysByOriginSalted(df, 16)` equals `delaysByOriginSalted(df, 1)` on final counts. This
guarantees Trigger-2 is a distribution optimization, not a semantic change.

## 4. Headline

> **Local measured: runtime 12.4 s → 5.6 s (2.2×); output tasks 1,017 → 22; SortMergeJoin → BroadcastHashJoin + AQE.**
> **On-prem modeled: utilization ~60% → ~95%; reduce-stage node idle time down ~40%; write files 400 → ~8.**

## 5. Caveats

Section-2 cluster numbers are engineering estimates from the config model and DAG analysis,
not a measured production run. To convert them to measured figures: point
`scripts/spark-submit-onprem-yarn.sh` at a real BTS month in HDFS, capture the Spark UI stage
timeline + executor utilization, and replace the modeled rows above.
