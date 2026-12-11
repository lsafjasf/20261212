from __future__ import annotations

from dataclasses import dataclass

from .config import PriorityConfig
from .latency import RollingLatency


@dataclass(frozen=True, slots=True)
class Decision:
    index_share: float
    mode: str
    write_p99_ms: float
    oldest_write_ms: float
    backlog: int
    pause_elapsed_s: float
    reason: str


class AdaptivePriorityController:
    """Select the disk share for background indexing.

    Foreground writes receive the remaining share. The policy is deliberately
    hysteretic: a latency guard can borrow all background capacity, but only
    until ``max_index_pause_s``. At that point a short forced-service quantum
    runs before another pause can begin.
    """

    def __init__(self, config: PriorityConfig) -> None:
        self.config = config
        self._latency = RollingLatency(
            window_s=config.latency_window_s,
            bucket_ms=config.latency_bucket_ms,
            max_latency_ms=max(config.write_p99_slo_ms * 4, 1_000.0),
        )
        self._pause_started_s: float | None = None
        self._force_until_s = -1.0
        self._last_decision = self._idle_decision()

    @property
    def last_decision(self) -> Decision:
        return self._last_decision

    def observe_write(self, latency_ms: float, at_s: float) -> None:
        self._latency.observe(max(0.0, latency_ms), at_s)

    def decide(
        self,
        now_s: float,
        backlog: int,
        oldest_write_ms: float = 0.0,
    ) -> Decision:
        cfg = self.config
        backlog = max(0, backlog)
        oldest_write_ms = max(0.0, oldest_write_ms)
        p99 = self._latency.p99(now_s)

        if backlog == 0:
            self._pause_started_s = None
            decision = Decision(
                index_share=0.0,
                mode="idle",
                write_p99_ms=p99,
                oldest_write_ms=oldest_write_ms,
                backlog=0,
                pause_elapsed_s=0.0,
                reason="index queue empty",
            )
            self._last_decision = decision
            return decision

        if now_s < self._force_until_s:
            decision = self._forced_decision(backlog, p99, oldest_write_ms)
            self._last_decision = decision
            return decision

        urgent = (
            p99 > cfg.urgent_latency_ms
            or oldest_write_ms > cfg.urgent_latency_ms
        )
        if urgent:
            if self._pause_started_s is None:
                self._pause_started_s = now_s
            paused_s = now_s - self._pause_started_s
            pause_guard_s = min(
                cfg.max_index_pause_s,
                5.0 * cfg.control_interval_s,
            )
            if paused_s < cfg.max_index_pause_s - pause_guard_s:
                decision = Decision(
                    index_share=0.0,
                    mode="write-protect",
                    write_p99_ms=p99,
                    oldest_write_ms=oldest_write_ms,
                    backlog=backlog,
                    pause_elapsed_s=paused_s,
                    reason="foreground latency guard",
                )
                self._last_decision = decision
                return decision

            self._pause_started_s = None
            self._force_until_s = now_s + cfg.anti_starvation_quantum_s
            decision = self._forced_decision(backlog, p99, oldest_write_ms)
            self._last_decision = decision
            return decision

        self._pause_started_s = None
        pressure = self._backlog_pressure(backlog)
        catchup_ceiling = max(cfg.index_share_floor, cfg.catchup_share_cap)
        share = cfg.index_share_floor + (
            catchup_ceiling - cfg.index_share_floor
        ) * pressure
        decision = Decision(
            index_share=share,
            mode="catch-up" if pressure > 0 else "steady",
            write_p99_ms=p99,
            oldest_write_ms=oldest_write_ms,
            backlog=backlog,
            pause_elapsed_s=0.0,
            reason=f"backlog pressure {pressure:.2f}",
        )
        self._last_decision = decision
        return decision

    def _backlog_pressure(self, backlog: int) -> float:
        cfg = self.config
        low = cfg.catchup_start_ratio * cfg.backlog_limit
        high = cfg.catchup_full_ratio * cfg.backlog_limit
        if backlog <= low:
            return 0.0
        if backlog >= high:
            return 1.0
        return (backlog - low) / (high - low)

    def _forced_decision(
        self,
        backlog: int,
        p99: float,
        oldest_write_ms: float,
    ) -> Decision:
        cfg = self.config
        share = max(cfg.index_share_floor, 0.50)
        return Decision(
            index_share=share,
            mode="anti-starvation",
            write_p99_ms=p99,
            oldest_write_ms=oldest_write_ms,
            backlog=backlog,
            pause_elapsed_s=cfg.max_index_pause_s,
            reason="maximum index pause reached",
        )

    def _idle_decision(self) -> Decision:
        return Decision(
            index_share=0.0,
            mode="idle",
            write_p99_ms=0.0,
            oldest_write_ms=0.0,
            backlog=0,
            pause_elapsed_s=0.0,
            reason="not evaluated",
        )
