"""确定性时钟: 仿真时间由调度器推进, 避免真实 sleep 造成 SLO 测量抖动。"""

from __future__ import annotations


class SimClock:
    """单调仿真时钟, 单位毫秒。"""

    def __init__(self, now_ms: int = 0) -> None:
        self._now = int(now_ms)

    def now_ms(self) -> int:
        return self._now

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("clock cannot move backwards")
        self._now += int(delta_ms)
        return self._now

    def since(self, earlier_ms: int) -> int:
        return self._now - int(earlier_ms)
