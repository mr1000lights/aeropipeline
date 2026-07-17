# AeroPipeline — Local Setup Runbook (macOS)

You stand this up yourself and validate each step. Every step ends with a **✅ Validate**
box — don't move on until it passes.

**What you'll have at the end:** the Spark job built and running locally, a BEFORE
(untuned) and AFTER (tuned) run captured by the Spark History Server, and a presentation
landing page that auto-reads your real before/after metrics.

Run everything from the repo root unless noted:
```bash
cd aeropipeline
```

> Version discipline matters: the jar is built for **Scala 2.12 / Spark 3.5.1**. Install
> exactly Spark 3.5.x, or the run will fail with a Scala version mismatch. Spark 4.x uses
> Scala 2.13 — don't use it here.

---

## Step 0 — Prerequisites

Install Homebrew if you don't have it (https://brew.sh), then Java 17 and Maven. Spark 3.5
supports Java 8/11/17 — **not** 21+, so pin 17.

```bash
brew install --cask temurin@17          # Java 17 JDK
brew install maven                       # build tool
```

Point JAVA_HOME at 17 (add to `~/.zshrc` to persist):
```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
export PATH="$JAVA_HOME/bin:$PATH"
```

**✅ Validate**
```bash
java -version     # should say 17.x
mvn -version      # should report Java 17.x as the runtime
```

---

## Step 1 — Install Spark 3.5.1

Download the prebuilt binary (matches the jar's Scala/Spark versions):
```bash
cd ~
curl -fLO https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz
tar xzf spark-3.5.1-bin-hadoop3.tgz
```

Add to your shell (`~/.zshrc`):
```bash
export SPARK_HOME="$HOME/spark-3.5.1-bin-hadoop3"
export PATH="$SPARK_HOME/bin:$SPARK_HOME/sbin:$PATH"
```
Reload: `source ~/.zshrc`

**✅ Validate**
```bash
spark-submit --version    # banner should show version 3.5.1, Scala 2.12
```

---

## Step 2 — Build the deploy jar

```bash
cd /path/to/aeropipeline
mvn -T 1C clean package
```
This compiles, runs the ScalaTest suites, and shades a jar with Spark/Scala excluded
(`provided` scope) — `spark-submit` supplies them at runtime.

**✅ Validate**
```bash
ls -lh target/aeropipeline-1.0.0.jar          # jar exists, a few hundred KB (NOT hundreds of MB)
# Tests should show all green. To run one shard only:
mvn -Dsuite.group=transform test
```
If the jar is huge, the shade `provided`-exclusion didn't apply — recheck `pom.xml` scopes.

---

## Step 3 — Generate sample data (with realistic skew)

```bash
python3 scripts/gen_sample_data.py --rows 300000 --out ./data
```

**✅ Validate**
```bash
head -3 data/flights.csv
# Confirm the hub skew that makes tuning matter:
tail -n +2 data/flights.csv | cut -d, -f2 | sort | uniq -c | sort -rn | head
# ATL, ORD, DFW should dominate.
```

---

## Step 4 — Enable event logging (so runs land in the History Server)

The submit scripts already set `spark.eventLog.enabled=true` and write to
`/tmp/spark-events`. Just create the directory once:
```bash
mkdir -p /tmp/spark-events
```

**✅ Validate**
```bash
test -d /tmp/spark-events && echo "events dir ready"
```

---

## Step 5 — BEFORE run (untuned baseline)

```bash
bash scripts/run-local-before.sh
```
This runs with AQE off, 200 fixed shuffle partitions, broadcast disabled, 2 cores —
the "naive defaults" baseline. App name: **AeroPipeline-BEFORE**.

**While it runs**, open the live Spark UI: <http://localhost:4040>
- **Jobs / Stages** tabs: watch the stage timeline. Note the long tail on the group-by
  stage (hub skew) and the 200-task shuffle stage.
- **SQL** tab: click the query → see the physical plan (SortMergeJoin, no AQE node).

**✅ Validate**
```bash
ls /tmp/spark-events/     # a new eventlog file (e.g. local-...-BEFORE) appeared
ls /tmp/aeropipeline-out-before/   # parquet output written
```
> The live UI at :4040 only exists **during** a run. After it exits, use the History
> Server (next step) to inspect it.

---

## Step 6 — Start the Spark History Server

```bash
SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:/tmp/spark-events" \
  $SPARK_HOME/sbin/start-history-server.sh
```

**✅ Validate**
Open <http://localhost:18080> — you should see the completed **AeroPipeline-BEFORE** app.
Click it → Executors tab shows cores, task time, GC. This is the same data the collector
script reads via REST.
```bash
curl -s http://localhost:18080/api/v1/applications | python3 -m json.tool | head
```

---

## Step 7 — AFTER run (tuned)

```bash
bash scripts/run-local-after.sh
```
AQE + coalesce + skew join on, broadcast enabled, all cores, salting active (saltFactor 16).
App name: **AeroPipeline-AFTER**.

**While it runs**, refresh <http://localhost:4040> and compare in the **SQL** tab:
you'll now see `AdaptiveSparkPlan` and `BroadcastHashJoin` nodes, and the coalesced
shuffle partition count instead of a flat 200.

**✅ Validate**
Refresh <http://localhost:18080> — both **AeroPipeline-BEFORE** and **-AFTER** are listed.
Eyeball the AFTER duration; it should be noticeably shorter than BEFORE.

---

## Step 8 — Collect metrics into the landing page

```bash
python3 scripts/collect_metrics.py --history http://localhost:18080 --out presentation/metrics.json
```
This pulls both apps' REST metrics and writes real before/after numbers.

> **If both runs show the same name** (e.g. `AeroPipeline-FlightDelay`) in the History
> Server, that's the pre-fix jar overriding `--name` in code. The collector handles it:
> it falls back to the two most recent runs and treats the **earlier start as BEFORE, the
> later as AFTER**. To be explicit instead, pass the App IDs from the History Server table:
> ```bash
> python3 scripts/collect_metrics.py \
>   --before-id local-1784301640307 --after-id local-1784301713444 \
>   --out presentation/metrics.json
> ```
> Rebuilding the jar (`mvn -T 1C clean package`) restores proper `AeroPipeline-BEFORE` /
> `-AFTER` names for future runs.

**✅ Validate**
```bash
python3 -c "import json;d=json.load(open('presentation/metrics.json'));print(d['source'], d['before']['durationMs'],'->',d['after']['durationMs'])"
# source should now be 'spark-history-server' (not 'modeled-sample')
```

---

## Step 9 — Open the presentation landing page

The page fetches `metrics.json`, so serve the folder over HTTP (a `file://` open can't fetch):
```bash
cd presentation
python3 -m http.server 8000
```
Open <http://localhost:8000/>.

**✅ Validate**
- Badge top-right reads **● live — from History Server** (green), not "modeled sample".
- KPI cards, both charts, and the metric table show your real numbers.
- The two Spark UI links at the bottom open :4040 (live) and :18080 (history).

This page is your presentation asset: runtime, shuffle, GC, task count —
before vs after, side by side.

---

## Step 10 — Spark UI quick tour (what to point at in the demo)

| Tab | What to show | Before vs After |
|---|---|---|
| **SQL** | Physical plan of the query | SortMergeJoin → **BroadcastHashJoin**; plain plan → **AdaptiveSparkPlan** |
| **Stages** | Stage timeline + task distribution | 200 even-but-idle tasks → fewer, fuller tasks; skew tail flattens |
| **Executors** | Task time, GC time, cores | higher utilization, lower GC after tuning |
| **Jobs** | Wall-clock per job | shorter after tuning |

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `NoSuchMethodError` / Scala version error | You're on Spark 4.x or Java 21. Use Spark **3.5.1** + Java **17**. |
| :4040 shows nothing | The live UI only exists during a run; use :18080 afterward. |
| History Server empty | `spark.eventLog.dir` must match `spark.history.fs.logDirectory` (both `/tmp/spark-events`); confirm the run finished. |
| Landing page badge stuck on "modeled sample" | Re-run `collect_metrics.py`; confirm it wrote `presentation/metrics.json` with `source: spark-history-server`. |
| Page can't load metrics.json | Serve via `python3 -m http.server`; don't open the file directly. |
| Port already in use | `$SPARK_HOME/sbin/stop-history-server.sh`, or change `--conf spark.ui.port` / http.server port. |

## Teardown
```bash
$SPARK_HOME/sbin/stop-history-server.sh
rm -rf /tmp/spark-events /tmp/aeropipeline-out-before /tmp/aeropipeline-out-after
```

---

### One-page command sequence (after Steps 0–1 are done once)
```bash
cd aeropipeline
mvn -T 1C clean package
python3 scripts/gen_sample_data.py --rows 300000 --out ./data
mkdir -p /tmp/spark-events
bash scripts/run-local-before.sh
SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:/tmp/spark-events" $SPARK_HOME/sbin/start-history-server.sh
bash scripts/run-local-after.sh
python3 scripts/collect_metrics.py --out presentation/metrics.json
(cd presentation && python3 -m http.server 8000)   # open http://localhost:8000
```
