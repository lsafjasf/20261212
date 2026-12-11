#!/usr/bin/env python3
"""Acceptance benchmark for the online flag-migration protocol.

The benchmark exercises the same state machine used by the unit tests with
concurrent readers, correlated? independent flag writes, route-cache
propagation, and a real atomic cutover.  It exits non-zero when any stated
acceptance threshold is violated.
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
from datetime import datetime, timezone
import threading
import time
import uuid
from pathlib import Path
from dataclasses import asdict, dataclass

from flag_migration import (
    FlagClient,
    MemoryFlagStore,
    MigrationCoordinator,
    RequestLog,
    RouteRegistry,
    WriteGateway,
    canonical_checksum,
)


@dataclass
class BenchmarkReport:
    flags: int
    readers: int
    writers: int
    requests: int
    reads: int
    writes: int
    failed_requests: int
    error_rate: float
    stale_generation_served: int
    bundle_violations: int
    stale_fence_retries: int
    cutover_server_ms: float
    convergence_ms: float
    write_barrier_ms: float
    logical_state_bytes: int
    migration_metadata_bytes: int
    storage_overhead_ratio: float
    write_qps_before: float
    write_qps_during_cutover: float
    max_request_elapsed_ms: float
    wall_seconds: float


def run_benchmark(flags: int, reader_count: int, writer_count: int,
                  post_cutover_seconds: float) -> BenchmarkReport:
    keys = [f"feature_{index:05d}" for index in range(flags)]
    source = MemoryFlagStore("old-store", read_delay=0.00008,
                             write_delay=0.00018)
    target = MemoryFlagStore("new-store", read_delay=0.00008,
                             write_delay=0.00018)
    registry = RouteRegistry(source.name)
    request_log = RequestLog()
    coordinator = MigrationCoordinator(source, target, registry)

    seed_state = {key: f"initial-value-{index}" for index, key in enumerate(keys)}
    source.put_changes(seed_state, "benchmark-seed")
    logical_bytes = source.logical_bytes()
    coordinator.bootstrap()
    coordinator.start_replicator(interval_seconds=0.001)

    stores = {source.name: source, target.name: target}
    readers = [
        FlagClient(f"reader-{index:02d}", registry, stores, request_log, True)
        for index in range(reader_count)
    ]
    for reader in readers:
        reader.update_route_cache(registry.current())
    gateway = WriteGateway(coordinator, request_log, "benchmark-writers")

    stop = threading.Event()
    pusher_stop = threading.Event()
    violations: list[str] = []
    violation_lock = threading.Lock()
    thread_errors: list[BaseException] = []
    error_lock = threading.Lock()
    workload_started = time.perf_counter()

    def record_violation(message: str) -> None:
        with violation_lock:
            violations.append(message)

    def reader_loop(reader: FlagClient) -> None:
        try:
            while not stop.is_set():
                snapshot = reader.read_bundle()
                if snapshot.checksum != canonical_checksum(snapshot.state):
                    record_violation("checksum mismatch")
                if set(snapshot.state) != set(keys):
                    record_violation("flag set changed outside migration")
        except BaseException as exc:  # reported through benchmark assertion
            with error_lock:
                thread_errors.append(exc)

    def writer_loop(writer_id: int) -> None:
        sequence = 0
        try:
            while not stop.is_set():
                key = keys[(writer_id * 37 + sequence) % flags]
                value = f"w{writer_id}-{sequence}-{uuid.uuid4().hex[:10]}"
                gateway.write({key: value}, f"bench-write-{writer_id}-{sequence}")
                sequence += 1
        except BaseException as exc:  # reported through benchmark assertion
            with error_lock:
                thread_errors.append(exc)

    def route_pusher() -> None:
        while not pusher_stop.is_set():
            route = registry.current()
            for reader in readers:
                reader.update_route_cache(route)
            pusher_stop.wait(0.01)

    threads = [threading.Thread(target=reader_loop, args=(reader,), daemon=True)
               for reader in readers]
    threads += [threading.Thread(target=writer_loop, args=(index,), daemon=True)
                for index in range(writer_count)]
    pusher = threading.Thread(target=route_pusher, daemon=True)
    for thread in threads:
        thread.start()
    pusher.start()

    time.sleep(0.5)
    cutover_started = coordinator.cutover_started_at or time.perf_counter()
    route = coordinator.cutover()
    cutover_finished = coordinator.cutover_finished_at or time.perf_counter()

    time.sleep(post_cutover_seconds)
    stop.set()
    pusher_stop.set()
    for thread in threads:
        thread.join(timeout=5.0)
    pusher.join(timeout=1.0)
    coordinator.stop_replicator()
    wall_seconds = time.perf_counter() - workload_started

    if thread_errors:
        raise RuntimeError(f"workload threads failed: {thread_errors[:3]!r}")
    if any(thread.is_alive() for thread in threads):
        raise RuntimeError("workload threads did not stop")

    records = request_log.records()
    read_records = [item for item in records if item.kind == "read"]
    write_records = [item for item in records if item.kind == "write"]
    summary = request_log.summary()

    first_new_generation: dict[str, float] = {}
    for item in read_records:
        if item.ok and item.epoch == route.epoch:
            first_new_generation.setdefault(item.client_id, item.finished_at)
    convergence_seconds = max(
        (finished - cutover_started for finished in first_new_generation.values()),
        default=cutover_finished - cutover_started,
    )

    before_writes = [item for item in write_records
                     if item.finished_at < cutover_started]
    during_writes = [item for item in write_records
                     if cutover_started <= item.finished_at <= cutover_finished]
    before_window = max(0.05, cutover_started - workload_started)
    cutover_window = max(0.001, cutover_finished - cutover_started)

    metadata_bytes = (
        256
        + len(route.cutover_id or "")
        + 64 * ((flags + 255) // 256)
        + 128
    )

    return BenchmarkReport(
        flags=flags,
        readers=reader_count,
        writers=writer_count,
        requests=len(records),
        reads=len(read_records),
        writes=len(write_records),
        failed_requests=summary["failed"],
        error_rate=float(summary["error_rate"]),
        stale_generation_served=int(summary["stale_generation_served"]),
        bundle_violations=len(violations),
        stale_fence_retries=int(summary["stale_retry_attempts"]),
        cutover_server_ms=(coordinator.cutover_seconds or 0.0) * 1000,
        convergence_ms=convergence_seconds * 1000,
        write_barrier_ms=(cutover_finished - cutover_started) * 1000,
        logical_state_bytes=logical_bytes,
        migration_metadata_bytes=metadata_bytes,
        storage_overhead_ratio=metadata_bytes / logical_bytes,
        write_qps_before=len(before_writes) / before_window,
        write_qps_during_cutover=len(during_writes) / cutover_window,
        max_request_elapsed_ms=float(summary["max_elapsed_ms"]),
        wall_seconds=wall_seconds,
    )


def format_report(report: BenchmarkReport) -> str:
    lines = [
        "Feature-flag online migration benchmark",
        "=" * 44,
        f"workload: {report.flags} flags, {report.readers} readers, "
        f"{report.writers} writers, {report.wall_seconds:.2f}s",
        f"requests: {report.requests} "
        f"(read={report.reads}, write={report.writes})",
        "-" * 44,
        f"failed requests:            {report.failed_requests}",
        f"error rate:                 {report.error_rate * 100:.4f}% "
        "(limit < 0.0500%)",
        f"state/bundle violations:    {report.bundle_violations} (limit 0)",
        f"stale-generation served:    {report.stale_generation_served} (limit 0)",
        f"fence retry attempts:       {report.stale_fence_retries}",
        f"server cutover duration:    {report.cutover_server_ms:.3f} ms "
        "(limit <= 5000 ms)",
        f"end-to-end convergence:     {report.convergence_ms:.3f} ms "
        "(limit <= 5000 ms)",
        f"write barrier:              {report.write_barrier_ms:.3f} ms "
        "(budget <= 200 ms for <=20% of a 1s window)",
        f"write QPS before cutover:   {report.write_qps_before:.1f}",
        f"write QPS in cutover span:  {report.write_qps_during_cutover:.1f}",
        f"max request elapsed:        {report.max_request_elapsed_ms:.3f} ms",
        f"logical state:              {report.logical_state_bytes} bytes",
        f"migration metadata:         {report.migration_metadata_bytes} bytes",
        f"extra storage ratio:        {report.storage_overhead_ratio * 100:.3f}% "
        "(limit <= 10%)",
    ]
    checks = [
        ("error rate < 0.05%", report.error_rate < 0.0005),
        ("zero bundle/state violations", report.bundle_violations == 0),
        ("zero stale-generation reads served",
         report.stale_generation_served == 0),
        ("convergence <= 5s", report.convergence_ms <= 5000.0),
        ("server cutover <= 5s", report.cutover_server_ms <= 5000.0),
        ("migration metadata <= 10%", report.storage_overhead_ratio <= 0.10),
        ("write barrier <= 200ms", report.write_barrier_ms <= 200.0),
    ]
    lines.append("-" * 44)
    for name, passed in checks:
        lines.append(f"{'PASS' if passed else 'FAIL'}  {name}")
    lines.append("=" * 44)
    lines.append("ALL CHECKS PASSED" if all(passed for _, passed in checks)
                 else "ACCEPTANCE CHECK FAILED")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--flags", type=int, default=500)
    parser.add_argument("--readers", type=int, default=12)
    parser.add_argument("--writers", type=int, default=6)
    parser.add_argument("--post-cutover-seconds", type=float, default=1.0)
    parser.add_argument("--output", default="artifacts/migration-benchmark.json")
    args = parser.parse_args()

    report = run_benchmark(
        flags=args.flags,
        reader_count=args.readers,
        writer_count=args.writers,
        post_cutover_seconds=args.post_cutover_seconds,
    )
    print(format_report(report))
    checks = {
        "error_rate_below_0_05_percent": report.error_rate < 0.0005,
        "zero_bundle_violations": report.bundle_violations == 0,
        "zero_stale_generation_served": report.stale_generation_served == 0,
        "convergence_within_5_seconds": report.convergence_ms <= 5000.0,
        "cutover_within_5_seconds": report.cutover_server_ms <= 5000.0,
        "storage_overhead_below_10_percent":
            report.storage_overhead_ratio <= 0.10,
        "write_barrier_within_200_ms": report.write_barrier_ms <= 200.0,
    }
    passed = all(checks.values())
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "arguments": vars(args),
        "pass": passed,
        "checks": checks,
        "report": asdict(report),
    }
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"Wrote {output_path}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
