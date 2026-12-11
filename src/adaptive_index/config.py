from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class PriorityConfig:
    """Safety envelope for the shared disk controller.

    ``index_baseline_rate`` is the previously observed index catch-up rate.
    The controller may temporarily borrow all of that capacity for foreground
    writes, but normal operation reserves at least ``index_rate_floor``.
    """

    write_p99_slo_ms: float = 120.0
    index_baseline_rate: float = 600.0
    min_index_rate_ratio: float = 0.60
    backlog_limit: int = 1_000_000
    max_index_pause_s: float = 300.0

    disk_capacity_ms_per_s: float = 1_000.0
    index_item_cost_ms: float = 0.5

    latency_window_s: float = 10.0
    latency_bucket_ms: float = 1.0
    control_interval_s: float = 0.01
    urgent_latency_ratio: float = 0.75
    catchup_start_ratio: float = 0.25
    catchup_full_ratio: float = 0.90
    catchup_share_cap: float = 0.75
    anti_starvation_quantum_s: float = 2.0

    def __post_init__(self) -> None:
        if self.write_p99_slo_ms <= 0:
            raise ValueError("write_p99_slo_ms must be positive")
        if self.index_baseline_rate <= 0:
            raise ValueError("index_baseline_rate must be positive")
        if not 0 < self.min_index_rate_ratio <= 1:
            raise ValueError("min_index_rate_ratio must be in (0, 1]")
        if self.backlog_limit < 1:
            raise ValueError("backlog_limit must be at least 1")
        if self.max_index_pause_s <= 0:
            raise ValueError("max_index_pause_s must be positive")
        if self.disk_capacity_ms_per_s <= 0:
            raise ValueError("disk_capacity_ms_per_s must be positive")
        if self.index_item_cost_ms <= 0:
            raise ValueError("index_item_cost_ms must be positive")
        if self.control_interval_s <= 0:
            raise ValueError("control_interval_s must be positive")
        if self.latency_window_s <= 0 or self.latency_bucket_ms <= 0:
            raise ValueError("latency window and bucket must be positive")
        if self.anti_starvation_quantum_s <= 0:
            raise ValueError("anti_starvation_quantum_s must be positive")
        if not 0 < self.urgent_latency_ratio < 1:
            raise ValueError("urgent_latency_ratio must be in (0, 1)")
        if not 0 <= self.catchup_start_ratio < self.catchup_full_ratio <= 1:
            raise ValueError("catch-up watermarks must be ordered in [0, 1]")
        if not 0 < self.catchup_share_cap <= 1:
            raise ValueError("catchup_share_cap must be in (0, 1]")
        floor_share = (
            self.index_rate_floor
            * self.index_item_cost_ms
            / self.disk_capacity_ms_per_s
        )
        if floor_share >= 1:
            raise ValueError("index rate floor consumes the entire disk")

    @property
    def index_rate_floor(self) -> float:
        return self.index_baseline_rate * self.min_index_rate_ratio

    @property
    def index_share_floor(self) -> float:
        share = (
            self.index_rate_floor
            * self.index_item_cost_ms
            / self.disk_capacity_ms_per_s
        )
        return min(1.0, max(0.0, share))

    @property
    def urgent_latency_ms(self) -> float:
        return self.write_p99_slo_ms * self.urgent_latency_ratio
