#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import platform
import resource
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from distributed_semaphore import (
    ClusterCoordinator,
    SemaphoreError,
    SharedLeaseView,
    StaleFenceError,
    StateMigrator,
)


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(len(ordered) * fraction)))
    return ordered[index]


def latency_summary(values_ms: list[float]) -> dict[str, float | int]:
    if not values_ms:
        return {
            "count": 0,
            "p50_ms": 0.0,
            "p95_ms": 0.0,
            "p99_ms": 0.0,
            "max_ms": 0.0,
            "mean_ms": 0.0,
        }
    return {
        "count": len(values_ms),
        "p50_ms": percentile(values_ms, 0.50),
        "p95_ms": percentile(values_ms, 0.95),
        "p99_ms": percentile(values_ms, 0.99),
        "max_ms": max(values_ms),
        "mean_ms": statistics.fmean(values_ms),
    }


class StressHarness:
    def __init__(
        self,
        *,
        operations: int,
        workers: int,
        capacity: int,
        rounds: int,
        seed: int,
    ) -> None:
        self.operations = operations
        self.workers = workers
        self.capacity = capacity
        self.rounds = rounds
        self.seed = seed
        self.view = SharedLeaseView(
            capacity, view_id="stress-view", initial_cluster="a"
        )
        self.clusters = {
            "a": ClusterCoordinator("a", self.view),
            "b": ClusterCoordinator("b", self.view),
        }
        self.counter_lock = threading.Lock()
        self.successful = 0
        self.failed = 0
        self.inflight = 0
        self.delivered_waiters = 0
        self.errors: list[str] = []
        self.migration_ms: list[float] = []
        self.completed_migrations = 0
        self.worker_stop = threading.Event()

    def worker(self, worker_id: int) -> None:
        local = 0
        while True:
            with self.counter_lock:
                if self.successful + self.inflight >= self.operations:
                    return
                self.inflight += 1
            local += 1
            request_id = f"s-{self.seed}-{worker_id}-{local}"
            holder = f"holder-{worker_id}"
            try:
                grant, delivered = self._acquire_until_granted(
                    holder, request_id
                )
            except Exception as exc:  # pragma: no cover - reported in JSON
                with self.counter_lock:
                    self.inflight -= 1
                    self.failed += 1
                    if len(self.errors) < 20:
                        self.errors.append(
                            f"worker {worker_id}: {type(exc).__name__}: {exc}"
                        )
                return
            if delivered:
                with self.counter_lock:
                    self.delivered_waiters += 1
            with self.counter_lock:
                self.inflight -= 1
                self.successful += 1
            time.sleep(0.0005)
            released = self.view.release(
                grant.lease_id,
                holder=holder,
                cluster_id=f"worker-{worker_id}",
            )
            if not released:
                with self.counter_lock:
                    self.failed += 1
                    if len(self.errors) < 20:
                        self.errors.append(
                            f"worker {worker_id}: release rejected for "
                            f"{grant.lease_id}"
                        )
                return

    def _acquire_until_granted(
        self, holder: str, request_id: str
    ) -> tuple[object, bool]:
        deadline = time.monotonic() + 5.0
        delivered = False
        while time.monotonic() < deadline:
            route = self.view.route()
            coordinator = self.clusters[route.active_cluster]
            try:
                coordinator.enqueue(holder, request_id=request_id)
            except StaleFenceError:
                continue
            delivered = True
            while self.view.route().frozen:
                if time.monotonic() >= deadline:
                    break
                time.sleep(0.0005)
            route = self.view.route()
            coordinator = self.clusters[route.active_cluster]
            try:
                coordinator.pump(limit=self.capacity)
            except StaleFenceError:
                continue
            grant = self.view.grant_for_request(request_id)
            if grant is not None:
                return grant, delivered
            time.sleep(0.0005)
        raise TimeoutError(f"request {request_id} was not granted")

    def migrate(self) -> None:
        try:
            time.sleep(0.005)
            while self.completed_migrations < self.rounds:
                route = self.view.route()
                source = self.clusters[route.active_cluster]
                target_id = "b" if source.cluster_id == "a" else "a"
                target = self.clusters[target_id]
                started = time.monotonic_ns()
                StateMigrator(source, target).migrate()
                elapsed_ms = (time.monotonic_ns() - started) / 1_000_000
                self.migration_ms.append(elapsed_ms)
                self.completed_migrations += 1
                time.sleep(0.005)
        except Exception as exc:  # pragma: no cover - reported in JSON
            with self.counter_lock:
                if len(self.errors) < 20:
                    self.errors.append(
                        f"migrator: {type(exc).__name__}: {exc}"
                    )
        finally:
            self.worker_stop.set()

    def run(self) -> dict[str, object]:
        started = time.monotonic()
        threads = [
            threading.Thread(
                target=self.worker, args=(index,), name=f"stress-{index}"
            )
            for index in range(self.workers)
        ]
        for thread in threads:
            thread.start()
        migration_thread = threading.Thread(
            target=self.migrate, name="migrator"
        )
        migration_thread.start()
        for thread in threads:
            thread.join(timeout=30)
        migration_thread.join(timeout=30)
        if any(thread.is_alive() for thread in threads) or migration_thread.is_alive():
            with self.counter_lock:
                self.errors.append("worker or migrator thread did not finish")
        duration_ms = (time.monotonic() - started) * 1000
        report = self.view.events.validate()
        release_stats = self.view.release_stats
        pass_ok = (
            self.successful == self.operations
            and self.failed == 0
            and self.completed_migrations == self.rounds
            and report.grants == self.operations
            and report.releases == self.operations
            and report.ok
            and report.duplicate_holds == 0
            and report.early_releases == 0
            and release_stats["early"] == 0
            and release_stats["duplicate"] == 0
            and report.max_active_slots <= self.capacity
        )
        return {
            "scenario": "concurrent_migration_correctness",
            "pass": pass_ok,
            "config": {
                "operations": self.operations,
                "workers": self.workers,
                "capacity": self.capacity,
                "migration_rounds": self.rounds,
                "seed": self.seed,
            },
            "duration_ms": duration_ms,
            "counters": {
                "successful_operations": self.successful,
                "failed_operations": self.failed,
                "migrations_completed": self.completed_migrations,
                "grants": report.grants,
                "releases": report.releases,
                "delivered_waiter_handles": self.delivered_waiters,
                "max_active_slots": report.max_active_slots,
            },
            "timings_ms": {
                "migration_switch_max": max(self.migration_ms, default=0.0),
                "migration_switch_mean": statistics.fmean(self.migration_ms)
                if self.migration_ms
                else 0.0,
            },
            "audit": report.as_dict(),
            "release_stats": release_stats,
            "errors": self.errors,
        }


def _admission_task(
    index: int,
    view: SharedLeaseView,
    clusters: dict[str, ClusterCoordinator],
    stop: threading.Event,
) -> float:
    started = time.monotonic_ns()
    request_id = f"cutover-admission-{index}"
    while not stop.is_set() or time.monotonic_ns() - started < 3_000_000_000:
        route = view.route()
        coordinator = clusters[route.active_cluster]
        try:
            coordinator.enqueue(
                f"late-{index}", request_id=request_id
            )
            return (time.monotonic_ns() - started) / 1_000_000
        except StaleFenceError:
            continue
    raise TimeoutError(f"admission {request_id} did not complete within 3s")


def run_scale(
    *,
    waiters: int,
    capacity: int,
    new_requests: int,
    drain_queue: bool,
) -> dict[str, object]:
    view = SharedLeaseView(
        capacity, view_id="scale-view", initial_cluster="a"
    )
    source = ClusterCoordinator("a", view)
    target = ClusterCoordinator("b", view)
    clusters = {"a": source, "b": target}
    timings: dict[str, float] = {}

    started = time.monotonic()
    phase = time.monotonic()
    for index in range(waiters):
        source.enqueue(
            f"preload-{index}",
            request_id=f"preload-{index}",
            waiter_id=f"preload-w-{index}",
        )
    timings["preload"] = (time.monotonic() - phase) * 1000

    migrator = StateMigrator(source, target)
    phase = time.monotonic()
    plan = migrator.prepare()
    timings["prepare"] = (time.monotonic() - phase) * 1000
    initial_recovered = plan.target_recovered_handles

    migrator.freeze(plan)
    admission_stop = threading.Event()
    admission_ms: list[float] = []
    admission_errors: list[str] = []
    with ThreadPoolExecutor(max_workers=min(new_requests, 32)) as pool:
        futures = [
            pool.submit(
                _admission_task, index, view, clusters, admission_stop
            )
            for index in range(new_requests)
        ]
        phase = time.monotonic()
        migrator.switch(plan)
        timings["atomic_switch"] = (time.monotonic() - phase) * 1000
        admission_stop.set()
        for future in futures:
            try:
                admission_ms.append(future.result(timeout=3.5))
            except Exception as exc:  # pragma: no cover - reported in JSON
                admission_errors.append(f"{type(exc).__name__}: {exc}")
    late_recovery_ms = max(admission_ms, default=0.0)

    phase = time.monotonic()
    recovered = migrator.recover_target(plan)
    timings["target_recovery"] = (time.monotonic() - phase) * 1000
    timings["switch_to_ready"] = (
        timings["atomic_switch"] + timings["target_recovery"]
    )
    source.crash()

    drain_cycles = 0
    pump_grants = 0
    releases = 0
    phase = time.monotonic()
    if drain_queue:
        while view.queued_count or view.used_permits:
            grants = target.pump(limit=capacity)
            for grant in grants:
                if not target.release(grant.lease_id, holder=grant.holder):
                    raise SemaphoreError(
                        f"release rejected for {grant.lease_id}"
                    )
                releases += 1
            pump_grants += len(grants)
            drain_cycles += 1
            if not grants and not view.used_permits:
                break
    timings["queue_drain"] = (time.monotonic() - phase) * 1000

    phase = time.monotonic()
    final_snapshot = view.snapshot()
    report = view.events.validate()
    release_stats = view.release_stats
    timings["final_reconcile"] = (time.monotonic() - phase) * 1000
    timings["total_scenario"] = (time.monotonic() - started) * 1000

    expected_handles = waiters + new_requests - len(admission_errors)
    pass_ok = (
        not admission_errors
        and timings["switch_to_ready"] <= 8000
        and timings["target_recovery"] <= 120_000
        and max(admission_ms, default=0.0) <= 3000
        and report.ok
        and report.duplicate_holds == 0
        and report.early_releases == 0
        and report.enqueues == expected_handles
        and release_stats["early"] == 0
        and release_stats["duplicate"] == 0
        and report.max_active_slots <= capacity
        and recovered == expected_handles
        and (
            not drain_queue
            or (
                report.grants == expected_handles
                and report.releases == expected_handles
                and final_snapshot.pending_waiters == 0
                and final_snapshot.used_permits == 0
                and target.completed_handle_count == expected_handles
            )
        )
    )
    return {
        "scenario": "100k_waiter_shared_lease_cutover",
        "pass": pass_ok,
        "limits_ms": {
            "switch_to_ready": 8000.0,
            "waiter_recovery": 120000.0,
            "new_request_admission": 3000.0,
        },
        "config": {
            "waiters": waiters,
            "capacity": capacity,
            "new_requests": new_requests,
            "drain_queue": drain_queue,
        },
        "timings_ms": timings,
        "admission_during_cutover_ms": latency_summary(admission_ms),
        "recovery": {
            "recovered_queued_handles": recovered,
            "recovered_active_grants": target.recovered_active_grant_count,
            "initial_recovered_queued": initial_recovered,
            "late_recovered_queued": recovered - initial_recovered,
            "source_cluster_crashed": source.crashed,
            "target_waiter_handles": target.recovered_handle_count,
            "target_completed_handles": target.completed_handle_count,
            "late_admission_recovery": late_recovery_ms,
        },
        "drain": {
            "cycles": drain_cycles,
            "pump_grants": pump_grants,
            "releases": releases,
        },
        "invariants": {
            "audit_ok": report.ok,
            "violations": report.violations,
            "event_count": report.event_count,
            "grants": report.grants,
            "releases": report.releases,
            "duplicate_holds": report.duplicate_holds,
            "early_releases": report.early_releases,
            "max_active_slots": report.max_active_slots,
            "release_stats": release_stats,
            "admission_errors": admission_errors,
        },
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Shared-lease distributed semaphore migration benchmark"
    )
    parser.add_argument("--waiters", type=int, default=100_000)
    parser.add_argument("--capacity", type=int, default=1024)
    parser.add_argument("--new-requests", type=int, default=200)
    parser.add_argument("--stress-operations", type=int, default=2000)
    parser.add_argument("--stress-workers", type=int, default=32)
    parser.add_argument("--stress-rounds", type=int, default=12)
    parser.add_argument("--seed", type=int, default=40025)
    parser.add_argument("--skip-stress", action="store_true")
    parser.add_argument("--skip-scale", action="store_true")
    parser.add_argument(
        "--no-drain", action="store_true", help="skip draining the waiter queue"
    )
    parser.add_argument(
        "--output", type=Path, default=Path("artifacts/benchmark.json")
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.waiters <= 0 or args.capacity <= 0:
        raise SystemExit("waiters and capacity must be positive")
    result: dict[str, object] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "arguments": {
            "waiters": args.waiters,
            "capacity": args.capacity,
            "new_requests": args.new_requests,
            "stress_operations": args.stress_operations,
            "stress_workers": args.stress_workers,
            "stress_rounds": args.stress_rounds,
            "skip_stress": args.skip_stress,
            "skip_scale": args.skip_scale,
            "output": str(args.output),
        },
    }
    overall = True
    if not args.skip_stress:
        stress = StressHarness(
            operations=args.stress_operations,
            workers=args.stress_workers,
            capacity=max(2, min(args.stress_workers, args.capacity)),
            rounds=args.stress_rounds,
            seed=args.seed,
        )
        result["correctness_stress"] = stress.run()
        overall = overall and bool(
            result["correctness_stress"]["pass"]  # type: ignore[index]
        )
    if not args.skip_scale:
        scale = run_scale(
            waiters=args.waiters,
            capacity=args.capacity,
            new_requests=args.new_requests,
            drain_queue=not args.no_drain,
        )
        result["scale"] = scale
        overall = overall and bool(scale["pass"])
    result["pass"] = overall
    result["process_max_rss_mb"] = round(
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(result, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if overall else 1


if __name__ == "__main__":
    sys.exit(main())
