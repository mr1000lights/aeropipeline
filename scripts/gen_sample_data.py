#!/usr/bin/env python3
"""Generate skewed synthetic flight data so local BEFORE/AFTER runs show a real
difference (hub origins ATL/ORD/DFW are deliberately over-represented -> the kind
of skew Trigger-2 salting is built for).

Pure stdlib, no pandas. Writes two CSVs matching the BTS-derived schema the job reads.

Usage:
  python3 scripts/gen_sample_data.py --rows 300000 --out ./data
Outputs:
  <out>/flights.csv   (Reporting_Airline, Origin, Dest, DepDelayMinutes)
  <out>/carriers.csv  (Reporting_Airline, CarrierName)
"""
import argparse
import csv
import os
import random

CARRIERS = [
    ("AA", "American Airlines"), ("DL", "Delta Air Lines"), ("UA", "United Airlines"),
    ("WN", "Southwest Airlines"), ("B6", "JetBlue Airways"), ("AS", "Alaska Airlines"),
    ("NK", "Spirit Airlines"), ("F9", "Frontier Airlines"), ("HA", "Hawaiian Airlines"),
    ("G4", "Allegiant Air"),
]

# Origin weights: the first few hubs dominate -> intentional skew.
HUB_ORIGINS = [
    ("ATL", 28), ("ORD", 20), ("DFW", 16),   # heavy hubs
    ("DEN", 6), ("LAX", 6), ("CLT", 5), ("PHX", 4), ("IAH", 4),
    ("SEA", 3), ("MSP", 2), ("BOS", 2), ("EWR", 2), ("SFO", 2),
]
DESTS = [a for a, _ in HUB_ORIGINS] + ["JFK", "MIA", "LAS", "MCO", "SLC", "DTW"]


def weighted_origins():
    pool = []
    for code, w in HUB_ORIGINS:
        pool.extend([code] * w)
    return pool


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=300_000)
    ap.add_argument("--out", default="./data")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    random.seed(args.seed)
    os.makedirs(args.out, exist_ok=True)
    origin_pool = weighted_origins()

    flights_path = os.path.join(args.out, "flights.csv")
    with open(flights_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Reporting_Airline", "Origin", "Dest", "DepDelayMinutes"])
        for _ in range(args.rows):
            carrier = random.choice(CARRIERS)[0]
            origin = random.choice(origin_pool)
            dest = random.choice(DESTS)
            while dest == origin:
                dest = random.choice(DESTS)
            # Delay distribution: mostly small, a long right tail (real-world-ish).
            r = random.random()
            if r < 0.55:
                delay = round(random.uniform(0, 15), 0)       # on-time-ish
            elif r < 0.9:
                delay = round(random.uniform(15, 90), 0)      # delayed
            else:
                delay = round(random.uniform(90, 600), 0)     # long tail
            w.writerow([carrier, origin, dest, delay])

    carriers_path = os.path.join(args.out, "carriers.csv")
    with open(carriers_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Reporting_Airline", "CarrierName"])
        for code, name in CARRIERS:
            w.writerow([code, name])

    print(f"wrote {args.rows:,} flight rows -> {flights_path}")
    print(f"wrote {len(CARRIERS)} carriers   -> {carriers_path}")


if __name__ == "__main__":
    main()
