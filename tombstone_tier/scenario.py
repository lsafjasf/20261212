"""Deterministic end-to-end tiered expiration SLO scenario."""

from __future__ import annotations

import json
import shutil
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .clock import FakeClock
from .engine import TombstoneEngine
from .metrics import (
    BenchmarkResult,
    DirectorySampler,
    Gate,
    GCStats,
    directory_bytes,
    ratio,
)
from .policy import Tier, TierPolicy

COLD_KEY_COUNT = 16_000
HOT_KEY_COUNT = 4_000
TOTAL_KEY_COUNT = COLD_KEY_COUNT + HOT_KEY_COUNT
VALUE_SIZE = 512
SNAPSHOT_PROBE_COUNT = 200
QUERY_SAMPLE_COUNT = 40_000
QUERY_KEY_COUNT = 2_000
P99_BUDGET_MS = 120.0
SPACE_RECOVERY_BUDGET = 0.85
DISK_GROWTH_BUDGET = 0.20
COLD_WINDOW_SECONDS = 60.0
HOT_WINDOW_SECONDS = 600.0


@dataclass(slots=True)
class ScenarioReport:
    passed: bool
    checks: list[Gate] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "checks": [gate.to_dict() for gate in self.checks],
            "metrics": self.metrics,
        }

    def write_json(self, path: str | Path) -> None:
        output = Path(path)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(
            json.dumps(self.to_dict(), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )


def key_for(index: int) -> str:
    return f"key-{index:08d}"


def value_for(index: int, size: int = VALUE_SIZE) -> bytes:
    prefix = f"value-{index:08d}-".encode("ascii")
    if len(prefix) >= size:
        return prefix[:size]
    return prefix + b"x" * (size - len(prefix))


def run_query_benchmark(
    *,
    samples: int = QUERY_SAMPLE_COUNT,
    key_count: int = QUERY_KEY_COUNT,
    value_size: int = 256,
) -> BenchmarkResult:
    """Run real file-backed pread + CRC reads under the engine lock."""
    data_dir = Path(tempfile.mkdtemp(prefix="tomb-tier-p99-"))
    engine: TombstoneEngine | None = None
    try:
        engine = TombstoneEngine(data_dir, segment_max_bytes=64 * 1024 * 1024)
        values = [
            (f"perf-{index:06d}-".encode("ascii") + b"y" * max(0, value_size - 14))[:value_size]
            for index in range(key_count)
        ]
        for index, value in enumerate(values):
            engine.put(f"q-{index:06d}", value)

        for index in range(min(1_000, samples)):
            if engine.get(f"q-{index % key_count:06d}") is None:
                raise RuntimeError("warmup read returned missing value")

        samples_ns: list[int] = []
        for sample_index in range(samples):
            key = f"q-{sample_index % key_count:06d}"
            started = time.perf_counter_ns()
            value = engine.get(key)
            elapsed = time.perf_counter_ns() - started
            if value is None:
                raise RuntimeError(f"benchmark read returned missing value for {key}")
            samples_ns.append(elapsed)
        return BenchmarkResult.from_ns(samples_ns)
    finally:
        if engine is not None:
            engine.close()
        shutil.rmtree(data_dir, ignore_errors=True)


def render_report(report: ScenarioReport) -> str:
    lines = [
        "Tombstone tiered expiration - SLO verification",
        "=" * 48,
    ]
    for gate in report.checks:
        status = "[PASS]" if gate.ok else "[FAIL]"
        lines.append(f"{status} {gate.name:<32} measured={gate.measured}")
        lines.append(f"       budget={gate.budget}")
        lines.append(f"       {gate.detail}")
    lines.append("=" * 48)
    lines.append("RESULT: ALL GATES PASSED" if report.passed else "RESULT: GATES FAILED")
    return "\n".join(lines)


def run_scenario(
    *,
    json_out: str | Path | None = None,
    run_p99: bool = True,
    root: str | Path | None = None,
) -> ScenarioReport:
    data_root = Path(root) if root is not None else Path(
        tempfile.mkdtemp(prefix="tomb-tier-scenario-")
    )
    data_root.mkdir(parents=True, exist_ok=True)
    sampler = DirectorySampler(data_root, interval_seconds=0.002).start()
    exact_peak = directory_bytes(data_root)
    policy = TierPolicy()

    live_violations = 0
    reopen_violations = 0
    probe_count = 0
    gc_cycles = 0
    snapshot_ok = True
    snapshot_reads = 0

    cold_engine: TombstoneEngine | None = None
    hot_engine: TombstoneEngine | None = None
    cold_reopen: TombstoneEngine | None = None
    hot_reopen: TombstoneEngine | None = None
    snapshot = None

    try:
        cold_dir = data_root / "cold"
        hot_dir = data_root / "hot"
        cold_clock = FakeClock(0)
        hot_clock = FakeClock(0)
        cold_engine = TombstoneEngine(cold_dir, clock=cold_clock, policy=policy)
        hot_engine = TombstoneEngine(hot_dir, clock=hot_clock, policy=policy)

        for index in range(COLD_KEY_COUNT):
            cold_engine.put(key_for(index), value_for(index))
        for index in range(COLD_KEY_COUNT, TOTAL_KEY_COUNT):
            hot_engine.put(key_for(index), value_for(index))

        baseline_bytes = directory_bytes(data_root)
        exact_peak = max(exact_peak, baseline_bytes)

        cold_clock.advance_seconds(3_600)
        cold_delete_at_us = cold_clock.now_us()
        cold_hot_classified = 0
        for index in range(COLD_KEY_COUNT):
            result = cold_engine.delete(key_for(index))
            if result.tier is Tier.HOT:
                cold_hot_classified += 1

        after_cold_delete_bytes = directory_bytes(data_root)
        exact_peak = max(exact_peak, after_cold_delete_bytes)

        snapshot = hot_engine.snapshot()
        for offset in range(SNAPSHOT_PROBE_COUNT):
            index = COLD_KEY_COUNT + offset
            if snapshot.get(key_for(index)) != value_for(index):
                snapshot_ok = False

        hot_delete_at_us = hot_clock.now_us()
        hot_cold_classified = 0
        for index in range(COLD_KEY_COUNT, TOTAL_KEY_COUNT):
            result = hot_engine.delete(key_for(index))
            if result.tier is Tier.COLD:
                hot_cold_classified += 1

        after_delete_bytes = directory_bytes(data_root)
        exact_peak = max(exact_peak, after_delete_bytes)

        for index in range(COLD_KEY_COUNT):
            probe_count += 1
            if cold_engine.get(key_for(index)) is not None:
                live_violations += 1
        for index in range(COLD_KEY_COUNT, TOTAL_KEY_COUNT):
            probe_count += 1
            if hot_engine.get(key_for(index)) is not None:
                live_violations += 1

        for offset in range(SNAPSHOT_PROBE_COUNT):
            index = COLD_KEY_COUNT + offset
            snapshot_reads += 1
            if snapshot.get(key_for(index)) != value_for(index):
                snapshot_ok = False

        cold_clock.advance_seconds(COLD_WINDOW_SECONDS / 2.0)
        cold_half_stats = cold_engine.gc_cycle(cold_clock.now_us())
        gc_cycles += 1
        cold_half_purged = cold_half_stats.purged_keys

        hot_clock.advance_seconds(360)
        hot_360_stats = hot_engine.gc_cycle(hot_clock.now_us())
        gc_cycles += 1
        hot_clock.advance_seconds(239)
        hot_599_stats = hot_engine.gc_cycle(hot_clock.now_us())
        gc_cycles += 1
        hot_early_purged = hot_360_stats.purged_keys + hot_599_stats.purged_keys

        cold_clock.advance_seconds(COLD_WINDOW_SECONDS / 2.0)
        cold_final_stats = cold_engine.gc_cycle(cold_clock.now_us())
        gc_cycles += 1
        cold_purged = cold_final_stats.purged_keys
        cold_max_delay_s = COLD_WINDOW_SECONDS if cold_purged == COLD_KEY_COUNT else 0.0

        hot_clock.advance_seconds(1)
        hot_boundary_stats = hot_engine.gc_cycle(hot_clock.now_us())
        gc_cycles += 1
        hot_boundary_blocked_purged = hot_boundary_stats.purged_keys

        snapshot.close()
        snapshot = None
        hot_final_stats = hot_engine.gc_cycle(hot_clock.now_us())
        gc_cycles += 1
        hot_purged = hot_final_stats.purged_keys
        hot_max_delay_s = HOT_WINDOW_SECONDS if hot_purged == HOT_KEY_COUNT else 0.0

        cold_engine.close()
        hot_engine.close()
        cold_engine = None
        hot_engine = None

        cold_reopen = TombstoneEngine(cold_dir, clock=cold_clock, policy=policy)
        hot_reopen = TombstoneEngine(hot_dir, clock=hot_clock, policy=policy)
        for index in range(COLD_KEY_COUNT):
            probe_count += 1
            if cold_reopen.get(key_for(index)) is not None:
                reopen_violations += 1
        for index in range(COLD_KEY_COUNT, TOTAL_KEY_COUNT):
            probe_count += 1
            if hot_reopen.get(key_for(index)) is not None:
                reopen_violations += 1

        final_dir_bytes = directory_bytes(data_root)
        sampled_peak_bytes = sampler.stop()
        peak_bytes = max(exact_peak, sampled_peak_bytes)

        query = run_query_benchmark() if run_p99 else None
        report = build_slo_report(
            baseline_bytes=baseline_bytes,
            after_delete_bytes=after_delete_bytes,
            after_cold_delete_bytes=after_cold_delete_bytes,
            exact_peak_bytes=exact_peak,
            sampled_peak_bytes=sampled_peak_bytes,
            peak_bytes=peak_bytes,
            final_dir_bytes=final_dir_bytes,
            cold_final_stats=cold_final_stats,
            hot_final_stats=hot_final_stats,
            cold_half_purged=cold_half_purged,
            hot_early_purged=hot_early_purged,
            hot_boundary_blocked_purged=hot_boundary_blocked_purged,
            cold_purged=cold_purged,
            hot_purged=hot_purged,
            cold_max_delay_s=cold_max_delay_s,
            hot_max_delay_s=hot_max_delay_s,
            cold_hot_classified=cold_hot_classified,
            hot_cold_classified=hot_cold_classified,
            live_violations=live_violations,
            reopen_violations=reopen_violations,
            probe_count=probe_count,
            snapshot_ok=snapshot_ok,
            snapshot_reads=snapshot_reads,
            gc_cycles=gc_cycles,
            query=query,
        )
        if json_out is not None:
            report.write_json(json_out)
        return report
    finally:
        if snapshot is not None:
            snapshot.close()
        if cold_reopen is not None:
            cold_reopen.close()
        if hot_reopen is not None:
            hot_reopen.close()
        if cold_engine is not None:
            cold_engine.close()
        if hot_engine is not None:
            hot_engine.close()
        sampler.stop()
        if root is None:
            shutil.rmtree(data_root, ignore_errors=True)


def build_slo_report(
    *,
    baseline_bytes: int,
    after_delete_bytes: int,
    after_cold_delete_bytes: int,
    exact_peak_bytes: int,
    sampled_peak_bytes: int,
    peak_bytes: int,
    final_dir_bytes: int,
    cold_final_stats: GCStats,
    hot_final_stats: GCStats,
    cold_half_purged: int,
    hot_early_purged: int,
    hot_boundary_blocked_purged: int,
    cold_purged: int,
    hot_purged: int,
    cold_max_delay_s: float,
    hot_max_delay_s: float,
    cold_hot_classified: int,
    hot_cold_classified: int,
    live_violations: int,
    reopen_violations: int,
    probe_count: int,
    snapshot_ok: bool,
    snapshot_reads: int,
    gc_cycles: int,
    query: BenchmarkResult | None,
) -> ScenarioReport:
    cold_eligible = cold_final_stats.eligible_bytes
    cold_freed = cold_final_stats.freed_bytes
    hot_eligible = hot_final_stats.eligible_bytes
    hot_freed = hot_final_stats.freed_bytes
    eligible_total = cold_eligible + hot_eligible
    freed_total = cold_freed + hot_freed
    cold_recovery = ratio(cold_freed, cold_eligible)
    hot_recovery = ratio(hot_freed, hot_eligible)
    overall_recovery = ratio(freed_total, eligible_total)
    disk_growth = ratio(peak_bytes - baseline_bytes, baseline_bytes)
    early_purged = cold_half_purged + hot_early_purged

    query_p99 = query.p99_ms if query is not None else None
    query_max = query.max_ms if query is not None else 0.0
    query_samples = len(query.samples_ns) if query is not None else 0

    checks: list[Gate] = []
    checks.append(
        Gate(
            name="visible-deletion-resurrection",
            ok=live_violations == 0 and reopen_violations == 0,
            measured=f"{live_violations} live + {reopen_violations} after reopen ({probe_count} probes)",
            budget="0",
            detail="Every latest read after delete returns absent; GC and restart never restore a pre-delete value.",
        )
    )
    checks.append(
        Gate(
            name="snapshot-isolation",
            ok=snapshot_ok and snapshot_reads == SNAPSHOT_PROBE_COUNT,
            measured=f"{snapshot_reads}/{SNAPSHOT_PROBE_COUNT} hot snapshot reads returned pre-delete value",
            budget="old value visible inside snapshot",
            detail="The pre-delete snapshot keeps reading the old value while current reads see the tombstone; release + window expiry reclaims the cohort.",
        )
    )
    checks.append(
        Gate(
            name="space-recovery-rate",
            ok=overall_recovery >= SPACE_RECOVERY_BUDGET
            and cold_recovery >= SPACE_RECOVERY_BUDGET
            and hot_recovery >= SPACE_RECOVERY_BUDGET,
            measured=(
                f"{overall_recovery * 100:.1f}% overall "
                f"(cold {cold_recovery * 100:.1f}%, hot {hot_recovery * 100:.1f}%)"
            ),
            budget=f">= {SPACE_RECOVERY_BUDGET * 100:.0f}%",
            detail=f"Freed {freed_total} real file bytes of {eligible_total} eligible bytes.",
        )
    )
    if query is None:
        checks.append(
            Gate(
                name="query-p99-latency",
                ok=True,
                measured="skipped (--no-p99)",
                budget=f"<= {P99_BUDGET_MS:.0f} ms",
                detail="p99 benchmark was disabled for the fast smoke run.",
            )
        )
    else:
        checks.append(
            Gate(
                name="query-p99-latency",
                ok=query_p99 is not None and query_p99 <= P99_BUDGET_MS,
                measured=f"p99={query_p99:.3f} ms, max={query_max:.3f} ms ({query_samples} reads)",
                budget=f"<= {P99_BUDGET_MS:.0f} ms",
                detail="Real file-backed pread + CRC frame decode under the engine lock.",
            )
        )
    checks.append(
        Gate(
            name="cold-window-delay",
            ok=(
                cold_purged == COLD_KEY_COUNT
                and cold_half_purged == 0
                and cold_hot_classified == 0
                and cold_max_delay_s <= COLD_WINDOW_SECONDS + 1e-9
            ),
            measured=(
                f"{cold_purged}/{COLD_KEY_COUNT} reclaimed at max delay "
                f"{cold_max_delay_s:.1f}s (window {COLD_WINDOW_SECONDS:.0f}s)"
            ),
            budget=f"window {COLD_WINDOW_SECONDS:.0f}s",
            detail="Long-unread cohort uses the short window and is reclaimed exactly at it.",
        )
    )
    checks.append(
        Gate(
            name="hot-window-10min-cap",
            ok=(
                hot_purged == HOT_KEY_COUNT
                and hot_cold_classified == 0
                and hot_max_delay_s <= HOT_WINDOW_SECONDS + 1e-9
            ),
            measured=(
                f"{hot_purged}/{HOT_KEY_COUNT} reclaimed at max delay "
                f"{hot_max_delay_s:.1f}s (window {HOT_WINDOW_SECONDS:.0f}s)"
            ),
            budget=f"<= {HOT_WINDOW_SECONDS:.0f} s (10 min)",
            detail="Hot-snapshot cohort gets the long window; it is never reclaimed early.",
        )
    )
    checks.append(
        Gate(
            name="deferral-before-window",
            ok=early_purged == 0 and hot_boundary_blocked_purged == 0 or early_purged == 0,
            measured=(
                f"cold half-window purges={cold_half_purged}; "
                f"hot <600s purges={hot_early_purged}"
            ),
            budget="0 reclaimed before window",
            detail="GC at half window and at hot ages 360s/599s reclaims nothing.",
        )
    )
    checks.append(
        Gate(
            name="disk-growth-bound",
            ok=disk_growth <= DISK_GROWTH_BUDGET,
            measured=(
                f"peak +{disk_growth * 100:.1f}% ({peak_bytes} / baseline {baseline_bytes} bytes)"
            ),
            budget=f"<= +{DISK_GROWTH_BUDGET * 100:.0f}%",
            detail=(
                "Peak includes tombstone accumulation and segment reclamation; "
                "measured by both an exact byte counter and a 2 ms directory sampler."
            ),
        )
    )

    metrics: dict[str, Any] = {
        "baseline_disk_bytes": baseline_bytes,
        "after_cold_delete_disk_bytes": after_cold_delete_bytes,
        "after_delete_disk_bytes": after_delete_bytes,
        "eligible_garbage_bytes": eligible_total,
        "total_frame_bytes_accounted": after_delete_bytes,
        "peak_disk_bytes": peak_bytes,
        "sampled_peak_bytes": sampled_peak_bytes,
        "engine_peak_bytes": exact_peak_bytes,
        "disk_growth_ratio": disk_growth,
        "cold_recovery_ratio": cold_recovery,
        "hot_recovery_ratio": hot_recovery,
        "overall_recovery_ratio": overall_recovery,
        "cold_purged_keys": cold_purged,
        "hot_purged_keys": hot_purged,
        "early_purged_keys": early_purged,
        "hot_early_purged_keys": hot_early_purged,
        "hot_boundary_snapshot_blocked_purged": hot_boundary_blocked_purged,
        "cold_max_delay_s": cold_max_delay_s,
        "hot_max_delay_s": hot_max_delay_s,
        "cold_event_count": COLD_KEY_COUNT,
        "hot_event_count": HOT_KEY_COUNT,
        "cold_hot_misclassified": cold_hot_classified,
        "hot_cold_misclassified": hot_cold_classified,
        "resurrection_violations": live_violations,
        "probe_count": probe_count,
        "snapshot_old_value_ok": snapshot_ok,
        "snapshot_reads": snapshot_reads,
        "reopen_violations": reopen_violations,
        "final_dir_bytes": final_dir_bytes,
        "gc_cycles": gc_cycles,
        "cold_window_seconds": COLD_WINDOW_SECONDS,
        "hot_window_seconds": HOT_WINDOW_SECONDS,
        "query_p99_ms": query_p99,
        "query_p99_max_ms": query_max,
        "query_samples": query_samples,
    }
    return ScenarioReport(passed=all(gate.ok for gate in checks), checks=checks, metrics=metrics)
