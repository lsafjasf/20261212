"""端到端迁移仿真与 SLO 校验。

运行::

    python3 -m sim.run_migration

输出关键指标: 临界区切换耗时(<=8s)、查询 p99(<=120ms)、压缩延后
(<=5min)、额外内存峰值(<=256MB), 以及零缺口/零重复/单权威的不变量断言。
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from retention_migration.compressor import Compressor
from retention_migration.coordinator import Coordinator
from retention_migration.manifest import (NEW, OLD, Manifest,
                                          OwnershipState)
from retention_migration.replicator import Replicator
from retention_migration.router import Router
from retention_migration.segment import Window
from sim.workload import build_dataset, default_components


@dataclass
class SloResult:
    name: str
    target: str
    observed: str
    passed: bool


@dataclass
class MigrationResult:
    slos: list[SloResult] = field(default_factory=list)
    cutovers: list = field(default_factory=list)
    invariants: list[tuple[str, bool, str]] = field(default_factory=list)
    fully_migrated: bool = True


def run(seed: int = 20261212, batch_size: int = 6,
        inject_failures: bool = True,
        width_ms: int = 60_000,
        tail_bytes_limit: int = 8 * 1024 * 1024,
        background_cap: int | None = None) -> MigrationResult:
    rng, clock, old, new, manifest = default_components(seed)
    replicator = Replicator(old, new, manifest, clock, rng,
                            tail_bytes_limit=tail_bytes_limit,
                            background_window_cap=background_cap)
    compressor = Compressor(new, clock)
    coordinator = Coordinator(old, new, manifest, replicator, compressor, clock)
    router = Router(old, new, manifest, clock, rng)

    keys = build_dataset(old, manifest, rng, width_ms=width_ms)
    total_points = sum(old.get(key).count for key in keys)

    for index, key in enumerate(keys):
        coordinator.begin_replication(key)
        if inject_failures and index % 7 == 0:
            replicator.fail_next = 1
        coordinator.background_sync(key)

    reports = []
    for offset in range(0, len(keys), batch_size):
        batch = keys[offset:offset + batch_size]
        reports.append(coordinator.cutover_batch(batch))
        for key in batch:
            if manifest.get(key).state == OwnershipState.NEW_SOLE:
                compressor.mark_arrived(key)
        compressor.compress_due(rng)

    released = coordinator.reconcile_and_release(keys)
    clock.advance(60_000)
    compressor.compress_due(rng)

    query_traces_before = len(router.traces)
    _run_query_workload(router, rng, keys, width_ms)
    assert len(router.traces) > query_traces_before

    result = MigrationResult(cutovers=reports)
    result.fully_migrated = all(
        manifest.get(key).state == OwnershipState.RELEASED for key in keys)
    _collect_slos(result, reports, router, compressor, replicator, clock)
    _check_invariants(result, manifest, old, new, keys, total_points,
                      released, width_ms, result.fully_migrated)
    return result


def _run_query_workload(router: Router, rng: random.Random,
                        keys: list[tuple[str, int, int]],
                        width_ms: int) -> None:
    series = sorted({key[0] for key in keys})
    max_start = max(key[1] for key in keys)
    for _ in range(400):
        series_id = rng.choice(series)
        start = rng.randint(0, max_start)
        span = rng.choice([1, 2, 3, 5]) * width_ms
        router.range_query(series_id, start, start + span, width_ms)


def _collect_slos(result: MigrationResult, reports, router: Router,
                  compressor: Compressor, replicator: Replicator,
                  clock) -> None:
    worst_cutover = max((report.critical_ms for report in reports), default=0)
    all_within = all(report.within_budget for report in reports)
    result.slos.append(SloResult(
        "切换临界区耗时", "<= 8000 ms",
        f"worst={worst_cutover} ms, 全部批次={all_within}",
        worst_cutover <= 8_000 and all_within))
    p99 = router.percentile_latency_ms(99.0)
    result.slos.append(SloResult(
        "查询延迟 p99", "<= 120 ms", f"p99={p99} ms", p99 <= 120))
    max_lag = compressor.max_lag_ms()
    result.slos.append(SloResult(
        "压缩延后", "<= 300000 ms", f"max_lag={max_lag} ms",
        max_lag <= 300_000))
    peak = replicator.stats.max_inflight_bytes
    result.slos.append(SloResult(
        "额外内存峰值", "<= 256 MiB",
        f"peak={peak} B ({peak / 1024 / 1024:.1f} MiB)",
        peak <= 256 * 1024 * 1024))
    result.slos.append(SloResult(
        "重试后零失败", "全部窗口完成切换",
        f"retries={replicator.stats.retries}, "
        f"injected={replicator.stats.failures_injected}",
        all(not report.rolled_back for report in reports)))


def _check_invariants(result: MigrationResult, manifest: Manifest,
                      old, new, keys, total_points: int,
                      released: list, width_ms: int,
                      fully_migrated: bool) -> None:
    sole_owner = True
    for key in keys:
        entry = manifest.get(key)
        owners = [name for name, cluster in ((OLD, old), (NEW, new))
                  if cluster.has(key)]
        if len(owners) != 1 or owners[0] != entry.owner:
            sole_owner = False
            break
    result.invariants.append(
        ("单权威版本", sole_owner, "每窗口物理副本恰为清单属主一侧"))

    if not fully_migrated:
        old_remains_authority = all(
            manifest.authoritative_owner(key) == OLD
            and old.has(key) for key in keys)
        result.invariants.append(
            ("回滚后旧集群仍权威", old_remains_authority,
             "所有窗口保持 OLD 属主且旧副本完好"))
        return

    all_released = all(
        manifest.get(key).state == OwnershipState.RELEASED for key in keys)
    result.invariants.append(
        ("旧副本全释放", all_released,
         f"released={len(released)}/{len(keys)}"))

    new_points = sum(new.get(key).count for key in keys)
    result.invariants.append(
        ("零缺口", new_points == total_points,
         f"new_points={new_points}, source_points={total_points}"))

    dup_free = True
    gap_free = True
    series = sorted({key[0] for key in keys})
    for series_id in series:
        series_keys = sorted(key for key in keys if key[0] == series_id)
        timestamps: list[int] = []
        prev_end = None
        for key in series_keys:
            segment = new.get(key)
            window = Window(series_id, key[1], key[2])
            if prev_end is not None and window.start_ms != prev_end:
                gap_free = False
            prev_end = window.end_ms
            timestamps.extend(point.ts_ms for point in segment.points)
        if len(timestamps) != len(set(timestamps)):
            dup_free = False
    result.invariants.append(("零重复", dup_free, "新集群无重复时间戳"))
    result.invariants.append(("窗口首尾相接", gap_free, "左闭右开窗口无空洞"))


def print_report(result: MigrationResult) -> None:
    print("=" * 68)
    print("时序保留层热存储迁移仿真报告")
    print("=" * 68)
    print("\n[SLO 指标]")
    for slo in result.slos:
        flag = "PASS" if slo.passed else "FAIL"
        print(f"  [{flag}] {slo.name}: target {slo.target} | {slo.observed}")
    print("\n[不变量]")
    for name, ok, detail in result.invariants:
        flag = "PASS" if ok else "FAIL"
        print(f"  [{flag}] {name}: {detail}")
    print("\n[切换批次]")
    for index, report in enumerate(result.cutovers):
        print(f"  batch-{index}: critical={report.critical_ms}ms "
              f"phases={report.phases} rolled_back={report.rolled_back}")


def main() -> int:
    result = run()
    print_report(result)
    ok = (all(slo.passed for slo in result.slos)
          and all(item[1] for item in result.invariants))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
