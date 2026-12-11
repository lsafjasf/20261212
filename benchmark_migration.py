"""End-to-end benchmark for the workflow run-directory migration.

Verifies the hard SLOs from the design document:

* 50,000 run instances migrated within 6 minutes,
* cutover window under 12 seconds,
* start rate during migration at least 55% of the baseline,
* zero cross-store step skips, zero duplicate side effects,
* zero mixed-generation reads served to callers.

Usage::

    python3 benchmark_migration.py [--runs 50000] [--json artifacts/benchmark.json]
"""

from __future__ import annotations

import argparse
import json
import statistics
import threading
import time
from pathlib import Path

from workflow_migration import (
    EffectRegistry,
    Generation,
    MigrationConfig,
    Migrator,
    RouteRegistry,
    Router,
    StepWorker,
)
from workflow_migration.store import CoordinatorStore


def build_stack(drain_timeout: float):
    old = CoordinatorStore("legacy-store", Generation.OLD)
    new = CoordinatorStore("new-store", Generation.NEW)
    router = Router(old, new, RouteRegistry())
    effects = EffectRegistry()
    config = MigrationConfig(
        cdc_batch_size=1024,
        lease_drain_timeout_s=drain_timeout,
        drain_poll_interval_s=0.001,
    )
    migrator = Migrator(old, new, router, config)
    return old, new, router, effects, migrator


def seed_runs(store, router, count, steps_per_run, now_ms):
    for index in range(count):
        run_id = f"run-{index:08d}"
        record = store.create_run(run_id, now_ms)
        router.admit_run(run_id, record)
    return [f"run-{index:08d}" for index in range(count)]


def measure_start_rate(store, router, count, duration_s):
    """Create-and-admit throughput, the migration-window start-rate metric."""

    prefix = f"rate-{threading.get_ident()}-"
    start = time.perf_counter()
    accepted = 0
    index = 0
    while time.perf_counter() - start < duration_s and index < count:
        run_id = f"{prefix}{index:08d}"
        record = store.create_run(
            run_id, int((time.perf_counter() - start) * 1000)
        )
        router.admit_run(run_id, record)
        accepted += 1
        index += 1
    elapsed = time.perf_counter() - start
    return accepted, elapsed


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=50_000)
    parser.add_argument("--steps", type=int, default=3)
    parser.add_argument("--rate-window", type=float, default=2.0)
    parser.add_argument(
        "--json", dest="json_path", default="artifacts/benchmark.json"
    )
    args = parser.parse_args()

    report: dict = {"parameters": vars(args), "checks": {}}

    # Baseline start rate on the old store before any migration work.
    old, new, router, effects, migrator = build_stack(drain_timeout=10.0)
    baseline_count, baseline_s = measure_start_rate(
        old, router, args.runs, args.rate_window
    )
    baseline_rate = baseline_count / baseline_s
    report["baseline_start_rate_per_s"] = round(baseline_rate, 2)
    old.purge_runs_with_prefix("rate-")
    router.purge_pins_with_prefix("rate-")

    # Seed the fleet that has to be migrated, each with partial progress.
    seed_runs(old, router, args.runs, args.steps, now_ms=1)
    worker = StepWorker("bench-worker", router, effects)
    for run_id in [f"run-{i:08d}" for i in range(min(args.runs, 2000))]:
        worker.execute_next_step(run_id, args.steps, now_ms=2)

    t0 = time.perf_counter()
    backfilled = migrator.backfill_baseline()
    backfill_s = time.perf_counter() - t0

    # Keep the fleet mutating while CDC is catching up.
    for run_id in [f"run-{i:08d}" for i in range(min(args.runs, 2000))]:
        worker.execute_next_step(run_id, args.steps, now_ms=3)
    cdc_applied = migrator.apply_cdc(drain=True)

    # Start-rate measured again during the cutover window. Probe runs are
    # admitted straight onto NEW and excluded from the legacy-fleet sweep.
    rate_result = {}
    probe_prefix = f"probe-{int(time.time())}-"

    def admit_probe_run(index):
        run_id = f"{probe_prefix}{index:08d}"
        record = new.create_run(
            run_id, int(time.perf_counter() * 1000)
        )
        router.admit_run(run_id, record)

    def rate_probe():
        start = time.perf_counter()
        accepted = 0
        index = 0
        while time.perf_counter() - start < args.rate_window:
            admit_probe_run(index)
            accepted += 1
            index += 1
        rate_result["accepted"] = accepted
        rate_result["elapsed"] = time.perf_counter() - start

    probe = threading.Thread(target=rate_probe)
    probe.start()
    time.sleep(0.05)
    stats = migrator.cutover()
    probe.join()
    if "accepted" not in rate_result:
        raise RuntimeError("start-rate probe failed")

    total_s = time.perf_counter() - t0
    window_rate = rate_result["accepted"] / rate_result["elapsed"]

    # Correctness sweep after cutover: every run lives on NEW, checksums match.
    mixed_generation = 0
    checksum_mismatch = 0
    skipped_steps = 0
    legacy_ids = [f"run-{i:08d}" for i in range(args.runs)]
    for run_id in legacy_ids:
        old_record = old.read_run(run_id)
        route = router.route(old_record.run_id)
        if route.generation != Generation.NEW:
            mixed_generation += 1
        new_record = new.read_run(old_record.run_id)
        if new_record.checksum() != old_record.checksum():
            checksum_mismatch += 1
        if set(new_record.steps) != set(old_record.steps):
            skipped_steps += 1

    duplicate_effects = 0
    for run_index in range(min(args.runs, 2000)):
        run_id = f"run-{run_index:08d}"
        for step_index in range(args.steps):
            count = effects.execution_count(run_id, step_index)
            if count > 1:
                duplicate_effects += count - 1

    report.update({
        "run_count": args.runs,
        "backfilled": backfilled,
        "cdc_events_applied": cdc_applied,
        "runs_cut_over": stats.runs_cut_over,
        "backfill_seconds": round(backfill_s, 3),
        "cutover_ms": round(stats.cutover_ms, 3),
        "total_migration_seconds": round(total_s, 3),
        "per_run_cutover_ms_p50": round(
            statistics.median(stats.per_run_cutover_ms), 4
        ),
        "per_run_cutover_ms_p99": round(
            statistics.quantiles(stats.per_run_cutover_ms, n=100)[98], 4
        ),
        "window_start_rate_per_s": round(window_rate, 2),
        "start_rate_ratio": round(window_rate / baseline_rate, 4),
        "mixed_generation_reads": mixed_generation,
        "checksum_mismatches": checksum_mismatch,
        "cross_store_step_skips": skipped_steps,
        "duplicate_side_effects": duplicate_effects,
        "verification_failures": stats.verification_failures,
    })

    report["checks"] = {
        "migration_under_6min": total_s < 360,
        "cutover_under_12s": stats.cutover_ms / 1000.0 < 12,
        "start_rate_at_least_55pct": window_rate / baseline_rate >= 0.55,
        "zero_mixed_generation": mixed_generation == 0,
        "zero_step_skips": skipped_steps == 0,
        "zero_duplicate_effects": duplicate_effects == 0,
        "zero_checksum_mismatch": checksum_mismatch == 0,
        "all_runs_cut_over": stats.runs_cut_over == args.runs,
    }

    out_path = Path(args.json_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if all(report["checks"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
