#!/usr/bin/env python3
"""Pull real metrics from the Spark History Server REST API and write metrics.json
for the presentation landing page.

Role resolution (BEFORE vs AFTER), in priority order:
  1. --before-id / --after-id            (explicit app IDs — most reliable)
  2. apps literally named AeroPipeline-BEFORE / AeroPipeline-AFTER
  3. fallback: the two most-recently-started apps matching --prefix, with the
     EARLIER start treated as BEFORE and the LATER as AFTER.

Case 3 exists because a programmatic .appName() in older jars overrode the
spark-submit --name, so both runs can share one name (e.g. AeroPipeline-FlightDelay).
Rebuild the jar to get proper per-run names; until then, ordering resolves it.

Stdlib only (urllib). Runs server-side, so no browser CORS issue.

Usage:
  python3 scripts/collect_metrics.py --history http://localhost:18080 --out presentation/metrics.json
  python3 scripts/collect_metrics.py --before-id local-1784301640307 --after-id local-1784301713444
  python3 scripts/collect_metrics.py --self-test
"""
import argparse
import json
import sys
import urllib.request
from datetime import datetime, timezone


def _get(base, path):
    url = base.rstrip("/") + path
    with urllib.request.urlopen(url, timeout=15) as r:
        return json.loads(r.read().decode("utf-8"))


def start_of(app):
    """Latest attempt start epoch for an app (ms since epoch)."""
    return max((att.get("startTimeEpoch", 0) for att in app.get("attempts", [])), default=0)


def pick_by_name(apps, name):
    matches = [a for a in apps if a.get("name") == name]
    if not matches:
        return None
    matches.sort(key=start_of, reverse=True)
    return matches[0]["id"]


def latest_two_by_prefix(apps, prefix):
    """Return (before_id, after_id) from the two most-recently-started apps whose
    name starts with `prefix`. Earlier start = BEFORE, later start = AFTER."""
    matches = [a for a in apps if a.get("name", "").startswith(prefix)]
    if len(matches) < 2:
        return None
    matches.sort(key=start_of)          # ascending by start time
    before, after = matches[-2], matches[-1]  # two most recent, still ascending
    return before["id"], after["id"]


def resolve_ids(apps, args):
    """Figure out which app is BEFORE and which is AFTER. Returns (before_id, after_id, how)."""
    if args.before_id and args.after_id:
        return args.before_id, args.after_id, "explicit --before-id/--after-id"

    b = pick_by_name(apps, "AeroPipeline-BEFORE")
    a = pick_by_name(apps, "AeroPipeline-AFTER")
    if b and a:
        return b, a, "matched names AeroPipeline-BEFORE / -AFTER"

    pair = latest_two_by_prefix(apps, args.prefix)
    if pair:
        return pair[0], pair[1], f"inferred by start time from prefix '{args.prefix}' (earlier=BEFORE, later=AFTER)"

    raise SystemExit(
        f"Could not resolve BEFORE/AFTER apps. Found {len(apps)} app(s). "
        f"Pass --before-id/--after-id explicitly, or check the runs completed with event logging on."
    )


def summarize(app_meta, executors, stages):
    """Derive comparable metrics from raw REST payloads. Pure function -> unit-testable."""
    attempts = app_meta.get("attempts", [{}])
    duration_ms = max((a.get("duration", 0) for a in attempts), default=0)

    total_cores = sum(e.get("totalCores", 0) for e in executors) or 1
    total_task_ms = sum(e.get("totalDuration", 0) for e in executors)
    total_gc_ms = sum(e.get("totalGCTime", 0) for e in executors)
    shuffle_read = sum(e.get("totalShuffleRead", 0) for e in executors)
    shuffle_write = sum(e.get("totalShuffleWrite", 0) for e in executors)

    input_bytes = sum(s.get("inputBytes", 0) for s in stages)
    num_tasks = sum(s.get("numTasks", 0) for s in stages)

    wall_core_ms = duration_ms * total_cores
    utilization = round(100.0 * total_task_ms / wall_core_ms, 1) if wall_core_ms else 0.0
    utilization = min(utilization, 100.0)

    return {
        "durationMs": duration_ms,
        "totalCores": total_cores,
        "totalTaskMs": total_task_ms,
        "gcMs": total_gc_ms,
        "shuffleReadBytes": shuffle_read,
        "shuffleWriteBytes": shuffle_write,
        "inputBytes": input_bytes,
        "numTasks": num_tasks,
        "utilizationPct": utilization,
    }


def collect_by_id(base, apps, app_id):
    app_meta = next((a for a in apps if a["id"] == app_id), None)
    if app_meta is None:
        raise SystemExit(f"App id '{app_id}' not found in the History Server.")
    executors = _get(base, f"/api/v1/applications/{app_id}/executors")
    stages = _get(base, f"/api/v1/applications/{app_id}/stages")
    summary = summarize(app_meta, executors, stages)
    summary["appId"] = app_id
    summary["appName"] = app_meta.get("name", "")
    return summary


def run(args):
    apps = _get(args.history, "/api/v1/applications")
    before_id, after_id, how = resolve_ids(apps, args)
    print(f"Resolution: {how}")
    print(f"  BEFORE -> {before_id}")
    print(f"  AFTER  -> {after_id}")
    if before_id == after_id:
        raise SystemExit("BEFORE and AFTER resolved to the same app id. "
                         "Run both jobs, or pass distinct --before-id/--after-id.")

    before = collect_by_id(args.history, apps, before_id)
    after = collect_by_id(args.history, apps, after_id)

    # Sanity check the direction: the tuned AFTER run should not be slower than BEFORE.
    if after["durationMs"] > before["durationMs"]:
        print("WARNING: AFTER ran slower than BEFORE. If roles are swapped, pass "
              "--before-id/--after-id explicitly.")

    doc = {
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "source": "spark-history-server",
        "historyUrl": args.history,
        "resolution": how,
        "before": before,
        "after": after,
    }
    with open(args.out, "w") as f:
        json.dump(doc, f, indent=2)
    print(f"wrote {args.out}")
    print(f"  BEFORE: {before['durationMs']}ms  util={before['utilizationPct']}%  tasks={before['numTasks']}")
    print(f"  AFTER : {after['durationMs']}ms  util={after['utilizationPct']}%  tasks={after['numTasks']}")


def self_test():
    app_meta = {"id": "app-1", "attempts": [{"duration": 60000, "startTimeEpoch": 100}]}
    executors = [{"totalCores": 2, "totalDuration": 90000, "totalGCTime": 5000,
                  "totalShuffleRead": 1000, "totalShuffleWrite": 900}]
    stages = [{"inputBytes": 50000, "numTasks": 200}, {"inputBytes": 0, "numTasks": 400}]
    s = summarize(app_meta, executors, stages)
    assert s["durationMs"] == 60000 and s["numTasks"] == 600
    assert s["utilizationPct"] == 75.0            # 90000 / (60000*2)
    assert s["shuffleReadBytes"] == 1000 and s["gcMs"] == 5000

    apps = [
        {"id": "before", "name": "AeroPipeline-FlightDelay", "attempts": [{"startTimeEpoch": 1000}]},
        {"id": "after",  "name": "AeroPipeline-FlightDelay", "attempts": [{"startTimeEpoch": 2000}]},
        {"id": "old",    "name": "AeroPipeline-FlightDelay", "attempts": [{"startTimeEpoch": 5}]},
    ]
    assert latest_two_by_prefix(apps, "AeroPipeline") == ("before", "after")
    assert pick_by_name(apps, "Nope") is None

    class A: before_id=after_id=None; prefix="AeroPipeline"
    bid, aid, how = resolve_ids(apps, A)
    assert (bid, aid) == ("before", "after"), (bid, aid)
    print("self-test OK")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--history", default="http://localhost:18080")
    ap.add_argument("--out", default="presentation/metrics.json")
    ap.add_argument("--before-id", dest="before_id", default=None)
    ap.add_argument("--after-id", dest="after_id", default=None)
    ap.add_argument("--prefix", default="AeroPipeline",
                    help="name prefix used for the start-time fallback")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        self_test()
        sys.exit(0)
    run(args)
