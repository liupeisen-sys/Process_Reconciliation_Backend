"""Compare the full-table and linear-space solvers on multiple deterministic scales."""

import argparse
import gc
import json
import platform
import random
import statistics
import sys
import time
import tracemalloc
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.alignment import MAX_BASIC_CELLS, MAX_CELLS, solve_alignment
from app.policies import digest, get_policy_snapshot

SEED = 570
DEFAULT_SIZES = (100, 500, 1000, 2000)


def measure(left, right, snapshot, engine, time_trials, allocation_trials):
    costs, timings, allocations = set(), [], []
    for _ in range(time_trials):
        gc.collect()
        started = time.perf_counter()
        cost, columns = solve_alignment(left, right, snapshot, engine)
        timings.append((time.perf_counter() - started) * 1000)
        costs.add(cost)
        del columns
    for _ in range(allocation_trials):
        gc.collect()
        tracemalloc.start()
        try:
            cost, columns = solve_alignment(left, right, snapshot, engine)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        allocations.append(peak / 1024)
        costs.add(cost)
        del columns
    if len(costs) != 1:
        raise RuntimeError("solver returned inconsistent costs across trials")
    return {
        "cost": costs.pop(),
        "wall_time_median_ms": round(statistics.median(timings), 2),
        "python_traced_peak_median_kib": round(statistics.median(allocations), 2),
    }


def benchmark(sizes=DEFAULT_SIZES, policy="workflow-v2", time_trials=3, allocation_trials=1):
    snapshot = get_policy_snapshot(policy)
    rng = random.Random(SEED)
    rows = []
    for size in sizes:
        left = rng.choices(snapshot["events"], k=size)
        right = rng.choices(snapshot["events"], k=size)
        basic = measure(left, right, snapshot, "basic", time_trials, allocation_trials)
        efficient = measure(left, right, snapshot, "efficient", time_trials, allocation_trials)
        if basic["cost"] != efficient["cost"]:
            raise RuntimeError(f"engines disagree for {size} x {size} events")
        cells = size * size
        rows.append({
            "left_events": size, "right_events": size, "cells": cells,
            "accepted_by_api": {"basic": cells <= MAX_BASIC_CELLS, "efficient": cells <= MAX_CELLS},
            "basic": basic, "efficient": efficient,
            "traced_peak_reduction_percent": round(
                (1 - efficient["python_traced_peak_median_kib"] / basic["python_traced_peak_median_kib"]) * 100, 2,
            ),
        })
    return {
        "environment": {
            "python": platform.python_version(), "implementation": platform.python_implementation(),
            "os": platform.system(), "architecture": platform.machine(),
        },
        "fixture": {"seed": SEED, "policy_version": policy, "policy_digest": digest(snapshot)},
        "measurement": {
            "wall_time": "in-process solver core, uninstrumented",
            "allocations": "peak Python allocations, separately instrumented with tracemalloc",
            "time_trials": time_trials, "allocation_trials": allocation_trials,
            "excludes": "HTTP, rule validation, queue wait, worker startup, database and process RSS",
        },
        "equal_optimal_cost_at_every_scale": True, "rows": rows,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="Print the complete result as JSON")
    parser.add_argument("--sizes", nargs="+", type=int, default=DEFAULT_SIZES)
    parser.add_argument("--policy", default="workflow-v2")
    parser.add_argument("--time-trials", type=int, default=3)
    parser.add_argument("--allocation-trials", type=int, default=1)
    args = parser.parse_args()
    if not all(1 <= size <= 2000 for size in args.sizes) or min(args.time_trials, args.allocation_trials) < 1:
        parser.error("sizes must be within 1–2000 and trial counts must be positive")
    result = benchmark(args.sizes, args.policy, args.time_trials, args.allocation_trials)
    if args.json:
        print(json.dumps(result, indent=2, allow_nan=False))
        return
    print(f"Policy {args.policy}, identical optimal costs at all measured scales")
    for row in result["rows"]:
        print(f"{row['left_events']:4} × {row['right_events']:<4}", end="")
        for engine in ("basic", "efficient"):
            sample = row[engine]
            print(f"  {engine}: {sample['wall_time_median_ms']:8.2f} ms"
                  f" / {sample['python_traced_peak_median_kib']:10.2f} KiB", end="")
        print()


if __name__ == "__main__":
    main()
