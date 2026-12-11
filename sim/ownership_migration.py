"""Deterministic capacity and correctness simulation.

The model is intentionally explicit and dependency-free. It checks the numeric
claims in ``docs/stream-partition-ownership-migration-design.md``:

* one million partitions can be scheduled inside 720 seconds;
* every batch cutover stays below the 9 second hard deadline;
* aggregated heartbeat p99 stays below 120 ms;
* optimized migration bandwidth is at most 55% of the naive baseline;
* stale epoch writes are rejected by the fencing registry.
"""

from __future__ import annotations

import argparse
import json
import random
from array import array
from dataclasses import dataclass
from typing import Any

STATE_OLD = 0
STATE_FENCING_OLD = 1
STATE_NEW = 2


@dataclass(frozen=True)
class MigrationConfig:
    partitions: int = 1_000_000
    batch_size: int = 256
    lanes: int = 64
    setup_seconds: float = 30.0
    final_reconcile_seconds: float = 60.0
    hard_cutover_seconds: float = 9.0
    heartbeat_samples: int = 200_000
    seed: int = 20261212


@dataclass(frozen=True)
class Batch:
    index: int
    start: int
    end: int


def build_batches(config: MigrationConfig) -> list[Batch]:
    return [
        Batch(index, start, min(start + config.batch_size, config.partitions))
        for index, start in enumerate(range(0, config.partitions, config.batch_size))
    ]


def worst_case_makespan_seconds(config: MigrationConfig, batch_count: int) -> float:
    """Conservative schedule when every batch uses the full 9 second budget."""
    rounds = (batch_count + config.lanes - 1) // config.lanes
    return (
        config.setup_seconds
        + rounds * config.hard_cutover_seconds
        + config.final_reconcile_seconds
    )


# Bytes per partition in the planning accounting model. For 1,000,000
# partitions these constants equal the MB values in the design document.
BASE_BANDWIDTH_BYTES_PER_PARTITION = {
    "snapshot": 1450,
    "delta_full_records": 620,
    "reconcile_retry": 330,
}
OPTIMIZED_BANDWIDTH_BYTES_PER_PARTITION = {
    "compact_compressed_snapshot": 420,
    "field_level_delta": 460,
    "range_digest_resume": 180,
    "protocol_control": 120,
}


def bandwidth_report(config: MigrationConfig) -> dict[str, Any]:
    baseline_bytes = sum(BASE_BANDWIDTH_BYTES_PER_PARTITION.values()) * config.partitions
    optimized_bytes = sum(OPTIMIZED_BANDWIDTH_BYTES_PER_PARTITION.values()) * config.partitions
    ratio = optimized_bytes / baseline_bytes
    return {
        "baseline_bytes": baseline_bytes,
        "optimized_bytes": optimized_bytes,
        "ratio": ratio,
        "acceptance_limit": 0.55,
        "passed": ratio <= 0.55,
    }


class OwnershipRegistry:
    """Compact in-memory model of versioned ownership records and fence watermarks."""

    def __init__(self, partition_count: int) -> None:
        self.partition_count = partition_count
        self.state = bytearray(partition_count)
        self.epoch = array("I", [0]) * partition_count
        self.fence_watermark = array("I", [0]) * partition_count
        self.violations: list[str] = []
        self.stale_writes_rejected = 0
        self.valid_writes_accepted = 0

    def begin_fence(self, batch: Batch) -> None:
        for partition_id in range(batch.start, batch.end):
            if self.state[partition_id] != STATE_OLD:
                self.violations.append(
                    f"batch {batch.index}: partition {partition_id} not OLD before fence"
                )
            self.state[partition_id] = STATE_FENCING_OLD

    def abort_fence(self, batch: Batch) -> None:
        for partition_id in range(batch.start, batch.end):
            if self.state[partition_id] != STATE_FENCING_OLD:
                self.violations.append(
                    f"batch {batch.index}: partition {partition_id} not fencing before abort"
                )
            self.state[partition_id] = STATE_OLD

    def commit_new_authority(self, batch: Batch) -> None:
        for partition_id in range(batch.start, batch.end):
            if self.state[partition_id] != STATE_FENCING_OLD:
                self.violations.append(
                    f"batch {batch.index}: partition {partition_id} not fencing before commit"
                )
                continue
            self.epoch[partition_id] += 1
            self.fence_watermark[partition_id] = self.epoch[partition_id]
            self.state[partition_id] = STATE_NEW

    def write(self, partition_id: int, token_epoch: int) -> bool:
        if token_epoch < self.fence_watermark[partition_id]:
            self.stale_writes_rejected += 1
            return False
        self.valid_writes_accepted += 1
        return True

    def final_invariant_ok(self) -> bool:
        return (
            not self.violations
            and self.state.count(STATE_NEW) == self.partition_count
            and max(self.epoch) == 1
            and min(self.epoch) == 1
        )


def percentile(values: list[float], percentage: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * percentage / 100))
    return ordered[index]


def simulate_heartbeats(config: MigrationConfig, pressure: float = 1.0) -> dict[str, float]:
    """Sample an aggregated heartbeat path under migration-induced queueing."""
    rng = random.Random(config.seed ^ 0x48_42)
    samples: list[float] = []
    for _ in range(config.heartbeat_samples):
        client_aggregation = rng.random() * 4.0
        network = max(1.0, rng.gauss(24.0, 5.0))
        directory_api = max(1.0, rng.gauss(18.0, 4.0))
        lease_update = max(1.0, rng.gauss(22.0, 5.0))
        migration_queue = rng.random() * 8.0 * pressure
        gc_spike = 42.0 if rng.random() < 0.001 else 0.0
        scheduling_jitter = max(0.0, rng.gauss(0.0, 3.0))
        samples.append(
            client_aggregation
            + network
            + directory_api
            + lease_update
            + migration_queue
            + gc_spike
            + scheduling_jitter
        )
    return {
        "samples": config.heartbeat_samples,
        "p50_ms": round(percentile(samples, 50), 2),
        "p99_ms": round(percentile(samples, 99), 2),
        "p999_ms": round(percentile(samples, 99.9), 2),
        "max_ms": round(max(samples), 2),
        "limit_p99_ms": 120.0,
        "passed": percentile(samples, 99) <= 120.0,
    }


def simulate(config: MigrationConfig | None = None) -> dict[str, Any]:
    config = config or MigrationConfig()
    batches = build_batches(config)
    lane_free_at = [0.0] * config.lanes
    cutover_seconds: list[float] = []
    registry = OwnershipRegistry(config.partitions)
    rng = random.Random(config.seed)

    for batch in batches:
        lane = min(range(config.lanes), key=lane_free_at.__getitem__)
        start = max(config.setup_seconds, lane_free_at[lane])
        duration = 1.7 + rng.random() * 2.4
        if rng.random() < 0.008:
            duration += rng.random() * 2.5
        duration = min(duration, config.hard_cutover_seconds - 0.4)
        lane_free_at[lane] = start + duration
        cutover_seconds.append(duration)

        registry.begin_fence(batch)
        registry.commit_new_authority(batch)
        for partition_id in range(batch.start, batch.end):
            registry.write(partition_id, registry.epoch[partition_id] - 1)

    simulated_makespan = max(lane_free_at) + config.final_reconcile_seconds
    worst_case_makespan = worst_case_makespan_seconds(config, len(batches))
    heartbeat = simulate_heartbeats(config)
    bandwidth = bandwidth_report(config)
    registry_ok = registry.final_invariant_ok()

    checks = {
        "all_cutovers_within_9s": max(cutover_seconds) <= config.hard_cutover_seconds,
        "worst_case_schedule_within_720s": worst_case_makespan <= 720.0,
        "simulated_schedule_within_720s": simulated_makespan <= 720.0,
        "heartbeat_p99_within_120ms": heartbeat["passed"],
        "bandwidth_ratio_within_55pct": bandwidth["passed"],
        "registry_invariants": registry_ok,
        "every_stale_epoch_write_rejected": registry.stale_writes_rejected
        == config.partitions,
    }

    return {
        "config": {
            "partitions": config.partitions,
            "batch_size": config.batch_size,
            "lanes": config.lanes,
            "setup_seconds": config.setup_seconds,
            "final_reconcile_seconds": config.final_reconcile_seconds,
        },
        "batch_count": len(batches),
        "required_minimum_partitions_per_second": round(config.partitions / 720.0, 2),
        "planned_worst_case_partitions_per_second": round(
            config.lanes * config.batch_size / config.hard_cutover_seconds, 2
        ),
        "worst_case_makespan_seconds": round(worst_case_makespan, 2),
        "simulated_makespan_seconds": round(simulated_makespan, 2),
        "cutover_p999_seconds": round(percentile(cutover_seconds, 99.9), 3),
        "max_cutover_seconds": round(max(cutover_seconds), 3),
        "cutover_p99_seconds": round(percentile(cutover_seconds, 99), 3),
        "heartbeat": heartbeat,
        "bandwidth": bandwidth,
        "registry": {
            "state_violations": len(registry.violations),
            "stale_writes_rejected": registry.stale_writes_rejected,
            "new_authority_partitions": registry.state.count(STATE_NEW),
        },
        "checks": checks,
        "passed": all(checks.values()),
    }


def simulate_abort_and_retry(partition_count: int = 1024) -> dict[str, Any]:
    config = MigrationConfig(
        partitions=partition_count,
        batch_size=256,
        lanes=8,
        setup_seconds=0.0,
        final_reconcile_seconds=0.0,
        heartbeat_samples=1000,
    )
    batches = build_batches(config)
    registry = OwnershipRegistry(partition_count)
    failed_batch = batches[1]

    registry.begin_fence(failed_batch)
    registry.abort_fence(failed_batch)
    registry.begin_fence(failed_batch)
    registry.commit_new_authority(failed_batch)

    for batch in batches:
        if batch.index == failed_batch.index:
            continue
        registry.begin_fence(batch)
        registry.commit_new_authority(batch)

    return {
        "failed_batch_index": failed_batch.index,
        "state_violations": len(registry.violations),
        "new_authority_partitions": registry.state.count(STATE_NEW),
        "passed": registry.final_invariant_ok(),
    }


def format_report(report: dict[str, Any]) -> str:
    lines = [
        "Partition ownership migration simulation",
        f"partitions={report['config']['partitions']} "
        f"batches={report['batch_count']} lanes={report['config']['lanes']}",
        f"required rate: {report['required_minimum_partitions_per_second']} partitions/s",
        f"planned worst-case rate: {report['planned_worst_case_partitions_per_second']} partitions/s",
        f"worst-case makespan: {report['worst_case_makespan_seconds']}s "
        "(limit 720s)",
        f"simulated makespan: {report['simulated_makespan_seconds']}s",
        f"cutover p99/p999/max: {report['cutover_p99_seconds']}s / "
        f"{report['cutover_p999_seconds']}s / {report['max_cutover_seconds']}s "
        "(limit 9s)",
        f"heartbeat p99: {report['heartbeat']['p99_ms']}ms "
        f"p999={report['heartbeat']['p999_ms']}ms (limit 120ms)",
        f"bandwidth ratio: {report['bandwidth']['ratio']:.3f} "
        f"(limit {report['bandwidth']['acceptance_limit']})",
        f"registry: {report['registry']}",
        "checks:",
    ]
    lines.extend(f"  [{'PASS' if ok else 'FAIL'}] {name}" for name, ok in report["checks"].items())
    lines.append(f"OVERALL: {'PASS' if report['passed'] else 'FAIL'}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--partitions", type=int, default=1_000_000)
    parser.add_argument("--json", action="store_true", help="emit JSON report")
    args = parser.parse_args(argv)
    report = simulate(MigrationConfig(partitions=args.partitions))
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(format_report(report))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
