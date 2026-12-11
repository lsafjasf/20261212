"""三阶段切换协调器。

阶段一(后台, 不计入 8 秒): 旧独占 -> 复制中, 全量分片后台复制到新集群。
阶段二(临界区, 硬预算 8 秒): 复制中 -> 尾部追赶 -> 新独占, 每一步都
对照预算检查, 超额或失败立即回滚到复制中/旧独占, 查询不受影响。
阶段三(切换后): 对账通过后释放旧集群副本, 新集群成为唯一物理副本。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .clock import SimClock
from .cluster import Cluster
from .compressor import Compressor
from .manifest import Manifest, ManifestConflict, OwnershipState
from .replicator import Replicator, TailTooLarge


class CutoverBudgetExceeded(RuntimeError):
    pass


@dataclass
class CutoverReport:
    batch: tuple[str, ...]
    critical_ms: int
    budget_ms: int
    phases: dict[str, int] = field(default_factory=dict)
    rolled_back: bool = False
    reason: str = ""

    @property
    def within_budget(self) -> bool:
        return self.critical_ms <= self.budget_ms and not self.rolled_back


@dataclass
class Coordinator:
    old: Cluster
    new: Cluster
    manifest: Manifest
    replicator: Replicator
    compressor: Compressor
    clock: SimClock
    critical_budget_ms: int = 8_000
    freeze_ms: int = 60
    metadata_ms: int = 40
    fence_ms: int = 80

    def begin_replication(self, key: tuple[str, int, int]) -> None:
        self.manifest.transition(key, OwnershipState.REPLICATING)

    def background_sync(self, key: tuple[str, int, int],
                        rounds: int = 20) -> bool:
        for _ in range(rounds):
            if self.replicator.replicate_window(key):
                self.compressor.mark_arrived(key)
                return True
            self.clock.advance(200)
        return self.new.has(key)

    def _check_budget(self, started_ms: int) -> None:
        if self.clock.since(started_ms) > self.critical_budget_ms:
            raise CutoverBudgetExceeded(
                f"critical section exceeded {self.critical_budget_ms}ms")

    def _rollback_batch(self,
                        entered_copying: set[tuple[str, int, int]]) -> None:
        for key in entered_copying:
            if self.manifest.get(key).state == OwnershipState.COPYING:
                self.manifest.rollback(key)

    def cutover_batch(self, keys: list[tuple[str, int, int]]) -> CutoverReport:
        report = CutoverReport(tuple(map(str, keys)), 0,
                               self.critical_budget_ms)
        started = self.clock.now_ms()
        copying: set[tuple[str, int, int]] = set()
        try:
            for key in keys:
                if self.manifest.get(key).state != OwnershipState.REPLICATING:
                    raise ManifestConflict(
                        f"{key} not in REPLICATING, refuse cutover")
            phase_start = self.clock.now_ms()
            for key in keys:
                self.manifest.transition(key, OwnershipState.COPYING)
                copying.add(key)
            self.clock.advance(self.freeze_ms)
            report.phases["freeze"] = self.clock.since(phase_start)
            self._check_budget(started)

            phase_start = self.clock.now_ms()
            tail_ms = self.replicator.catch_up_tail(keys)
            report.phases["tail_catch_up"] = tail_ms
            self._check_budget(started)

            phase_start = self.clock.now_ms()
            for key in keys:
                if self.manifest.get(key).state != OwnershipState.COPYING:
                    raise ManifestConflict(f"{key} left COPYING unexpectedly")
                self.manifest.transition(key, OwnershipState.NEW_SOLE)
                self.clock.advance(self.metadata_ms)
            report.phases["ownership_flip"] = self.clock.since(phase_start)
            self._check_budget(started)

            phase_start = self.clock.now_ms()
            self.clock.advance(self.fence_ms)
            report.phases["fence"] = self.clock.since(phase_start)
            self._check_budget(started)
        except (CutoverBudgetExceeded, TailTooLarge, ManifestConflict,
                ConnectionError) as exc:
            self._rollback_batch(copying)
            report.rolled_back = True
            report.reason = f"{type(exc).__name__}: {exc}"
        finally:
            report.critical_ms = self.clock.since(started)
        return report

    def reconcile_and_release(
            self, keys: list[tuple[str, int, int]]) -> list[tuple[str, int, int]]:
        """阶段三: 新独占窗口对账通过后删除旧副本, 返回已释放窗口。"""
        released: list[tuple[str, int, int]] = []
        for key in keys:
            entry = self.manifest.get(key)
            if entry.state != OwnershipState.NEW_SOLE:
                continue
            source = self.old.get(key)
            replica = self.new.get(key)
            if source.checksum != replica.checksum:
                raise RuntimeError(f"reconciliation checksum mismatch {key}")
            if source.points != replica.points:
                raise RuntimeError(f"reconciliation data mismatch {key}")
            self.clock.advance(self.metadata_ms)
            self.old.delete(key)
            self.manifest.transition(key, OwnershipState.RELEASED)
            released.append(key)
        return released
