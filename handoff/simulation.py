from __future__ import annotations

from dataclasses import dataclass

from .model import Priority


@dataclass
class DeterministicTask:
    task_id: str
    priority: Priority
    enqueued_at: float
    service_seconds: float
    sequence: int
    claimed_at: float | None = None
    completed_at: float | None = None
    promoted: bool = False


class LowPriorityDeadlineSimulation:
    """Event-driven boundary check for priority aging.

    Eighty high-priority tasks each occupy the single worker for 0.2 seconds.
    The low-priority task is submitted at t=0 and is promoted exactly at the
    allowed 10 second boundary.  Since 10 / 0.2 = 50 service slots, the worker
    reaches a scheduling boundary at exactly t=10 and must select the promoted
    low task before the next ordinary high task.
    """

    def __init__(
        self,
        high_task_count: int = 80,
        service_seconds: float = 0.2,
        low_deadline_seconds: float = 10.0,
    ) -> None:
        self.high_task_count = high_task_count
        self.service_seconds = service_seconds
        self.low_deadline_seconds = low_deadline_seconds

    def run(self) -> dict[str, object]:
        tasks: list[DeterministicTask] = [
            DeterministicTask(
                task_id=f"high-{index:03d}",
                priority=Priority.HIGH,
                enqueued_at=0.0,
                service_seconds=self.service_seconds,
                sequence=index,
            )
            for index in range(self.high_task_count)
        ]
        low_task = DeterministicTask(
            task_id="low-deadline",
            priority=Priority.LOW,
            enqueued_at=0.0,
            service_seconds=self.service_seconds,
            sequence=self.high_task_count,
        )
        tasks.append(low_task)
        pending = list(tasks)
        running: tuple[float, DeterministicTask] | None = None
        now = 0.0

        while pending or running is not None:
            if running is not None and now >= running[0]:
                finish_at, task = running
                task.completed_at = finish_at
                running = None

            if not pending:
                break

            if running is None:
                selected = self._select(pending, now)
                selected.claimed_at = now
                pending.remove(selected)
                finish_at = round(now + selected.service_seconds, 9)
                running = (finish_at, selected)
            else:
                now = round(running[0], 9)

        low_wait = (
            low_task.claimed_at - low_task.enqueued_at
            if low_task.claimed_at is not None
            else float("inf")
        )
        within = low_wait <= self.low_deadline_seconds + 1e-9
        return {
            "high_task_count": self.high_task_count,
            "service_seconds": self.service_seconds,
            "low_priority_delay_seconds": self.low_deadline_seconds,
            "low_task": {
                "task_id": low_task.task_id,
                "claimed_at_s": low_task.claimed_at,
                "queue_wait_s": low_wait,
                "promoted": low_task.promoted,
            },
            "max_low_priority_wait_s": low_wait,
            "within_deadline": within,
        }

    def _select(
        self, pending: list[DeterministicTask], now: float
    ) -> DeterministicTask:
        def sort_key(task: DeterministicTask) -> tuple[int, int, str]:
            promoted = (
                task.priority is Priority.LOW
                and now - task.enqueued_at + 1e-9 >= self.low_deadline_seconds
            )
            if promoted:
                task.promoted = True
                return (-1, task.sequence, task.task_id)
            return (task.priority.value, task.sequence, task.task_id)

        return min(pending, key=sort_key)
