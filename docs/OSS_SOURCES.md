# Module 3.1 — Open-Source Repository & Dataset Sourcing

Execution stack for this turn: **GitHub Actions + Scala/Maven, Spark on on-prem Hadoop/YARN.**
The pipeline is bootstrapped from templates (no user codebase supplied yet), so the
references below are the validation substrate for the benchmarking phase.

## Datasets (by complexity)

| Complexity | Dataset | Scale | Why it fits AeroPipeline | Source |
|---|---|---|---|---|
| **Low** | OpenFlights airports/airlines/routes | ~10 MB, ~67k routes | Clean dimension tables — ideal for the broadcast-join fixture (carrier/airport dims). | https://openflights.org/data.html |
| **Medium** | BTS Reporting Carrier On-Time Performance (single month) | ~200–600 MB/month CSV | Real fact table with `Origin`, `Dest`, `DepDelayMinutes`, `Reporting_Airline` — the exact schema the job reads. | https://www.transtats.bts.gov/ontime/ |
| **High** | BTS On-Time Performance, full 1987–2025 | 100 GB+ across ~460 monthly files | Stresses shuffle sizing, skew at hub origins (ATL/ORD/DFW), and the small-files problem on write. | https://www.transtats.bts.gov/DL_SelectFields.aspx |
| **High (alt)** | OpenSky Network state-vectors | TB-scale, hourly | For streaming/near-real-time extensions of Module 2. | https://opensky-network.org/data/datasets |

A flight is counted as delayed at **> 15 minutes**, per the BTS definition — this is
the threshold hard-wired into `Transformations.onlyDelayed`.

## Reference repositories (patterns, not dependencies)

| Complexity | Repo | What we borrow |
|---|---|---|
| Low | `apache/spark` → `examples/` (Scala) | Canonical `SparkSession` bootstrap + submit conventions. |
| Medium | `holdenk/spark-testing-base` | Patterns for local `SparkSession` unit tests (our suites use a lighter hand-rolled fixture). |
| Medium | `databricks/LearningSparkV2` | Broadcast-join / AQE examples that informed the Trigger-1/Trigger-3 design. |
| High | `awesome-spark/awesome-spark` | Index of production tuning references for skew + partition sizing. |

## How these map to the local test suite

- **Broadcast join (Trigger 1)** is validated with the OpenFlights-style carrier dim in `TransformationsSpec`.
- **Skew salting (Trigger 2)** is validated by asserting salt-invariance of aggregates (hub-origin skew mimics BTS).
- **Adaptive repartition (Trigger 3)** is validated by the `coalesceForWrite` partition-count math.

---
Sources: [BTS Airline On-Time Statistics](https://www.transtats.bts.gov/ontime/), [BTS TranStats download](https://www.transtats.bts.gov/DL_SelectFields.aspx), [OpenFlights data](https://openflights.org/data.html), [OpenSky datasets](https://opensky-network.org/data/datasets)
