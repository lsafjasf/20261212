"""对比场景: 无故障、注入瞬时故障、尾部超限回滚。"""

from __future__ import annotations

from sim.run_migration import print_report, run


def main() -> int:
    print("\n### 场景 A: 无故障基线")
    baseline = run(seed=20261212, inject_failures=False)
    print_report(baseline)

    print("\n### 场景 B: 注入瞬时网络故障(自动重试)")
    faulty = run(seed=20261212, inject_failures=True)
    print_report(faulty)

    same_points = (
        baseline.invariants[2][1] == faulty.invariants[2][1]
        and baseline.invariants[3][1] == faulty.invariants[3][1])
    print(f"\n故障前后数据一致性(零缺口/零重复均成立): {same_points}")

    print("\n### 场景 C: 尾部预算过紧 -> 回滚, 旧集群保持权威")
    rolled = run(seed=20261212, inject_failures=False,
                 tail_bytes_limit=1024,
                 background_cap=64 * 1024)
    rollback_seen = any(report.rolled_back for report in rolled.cutovers)
    print(f"触发回滚的批次数: "
          f"{sum(report.rolled_back for report in rolled.cutovers)}")
    print(f"回滚保护生效: {rollback_seen}")
    return 0 if same_points and rollback_seen else 1


if __name__ == "__main__":
    raise SystemExit(main())
