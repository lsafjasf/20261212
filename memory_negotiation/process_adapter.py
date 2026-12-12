"""Optional Linux process bridge for the negotiation kernel.

The coordinator is authoritative for integer memory leases and quota
transactions.  This adapter maps a bound task process to Linux controls:

* dynamic quota -> ``RLIMIT_AS`` soft limit via ``resource.prlimit``;
* low-priority pause -> ``SIGSTOP``;
* resume -> ``SIGCONT``.

``RLIMIT_AS`` is a virtual-address-space backstop rather than a precise RSS
or cgroup accounting mechanism.  Production deployments should prefer a
delegated cgroup v2 directory and write ``memory.max``; the same coordinator
transaction and priority policy remain unchanged.
"""

from __future__ import annotations

import os
import resource
import signal
from dataclasses import dataclass
from typing import Protocol

from .coordinator import MemoryCoordinator


class ProcessAdapterError(RuntimeError):
    """A process control operation failed."""


@dataclass(frozen=True)
class ProcessBinding:
    task_id: str
    pid: int
    hard_limit_bytes: int


class ProcessControl(Protocol):
    def apply_quota(self, task_id: str, limit_bytes: int) -> None: ...

    def pause(self, task_id: str) -> None: ...

    def resume(self, task_id: str) -> None: ...


class LinuxProcessAdapter:
    """Bind coordinator task IDs to local Linux PIDs."""

    def __init__(self) -> None:
        self._bindings: dict[str, ProcessBinding] = {}

    def bind(self, task_id: str, pid: int, hard_limit_bytes: int) -> ProcessBinding:
        if not isinstance(pid, int) or pid <= 0:
            raise ProcessAdapterError("pid must be a positive integer")
        if hard_limit_bytes <= 0:
            raise ProcessAdapterError("hard_limit_bytes must be positive")
        if task_id in self._bindings:
            raise ProcessAdapterError(f"task {task_id} is already bound")
        binding = ProcessBinding(task_id=task_id, pid=pid, hard_limit_bytes=hard_limit_bytes)
        self._bindings[task_id] = binding
        return binding

    def unbind(self, task_id: str) -> ProcessBinding:
        try:
            return self._bindings.pop(task_id)
        except KeyError as exc:
            raise ProcessAdapterError(f"task {task_id} is not bound") from exc

    def binding(self, task_id: str) -> ProcessBinding:
        try:
            return self._bindings[task_id]
        except KeyError as exc:
            raise ProcessAdapterError(f"task {task_id} is not bound") from exc

    def pid_for(self, task_id: str) -> int:
        return self.binding(task_id).pid

    def is_alive(self, task_id: str) -> bool:
        pid = self.pid_for(task_id)
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True

    def apply_quota(self, task_id: str, limit_bytes: int) -> None:
        binding = self.binding(task_id)
        soft_limit = max(1, int(limit_bytes))
        if soft_limit > binding.hard_limit_bytes:
            raise ProcessAdapterError(
                f"coordinator limit {soft_limit} exceeds OS hard {binding.hard_limit_bytes}"
            )
        try:
            resource.prlimit(
                binding.pid,
                resource.RLIMIT_AS,
                (soft_limit, binding.hard_limit_bytes),
            )
        except (OSError, ValueError) as exc:
            raise ProcessAdapterError(
                f"failed to apply RLIMIT_AS for {task_id} pid {binding.pid}: {exc}"
            ) from exc

    def pause(self, task_id: str) -> None:
        pid = self.pid_for(task_id)
        try:
            os.kill(pid, signal.SIGSTOP)
        except OSError as exc:
            raise ProcessAdapterError(f"failed to SIGSTOP {task_id}: {exc}") from exc

    def resume(self, task_id: str) -> None:
        pid = self.pid_for(task_id)
        try:
            os.kill(pid, signal.SIGCONT)
        except OSError as exc:
            raise ProcessAdapterError(f"failed to SIGCONT {task_id}: {exc}") from exc


class CoordinatorProcessBridge:
    """Push coordinator quota/state changes to bound OS processes."""

    def __init__(
        self, coordinator: MemoryCoordinator, adapter: LinuxProcessAdapter
    ) -> None:
        self.coordinator = coordinator
        self.adapter = adapter

    def sync_task(self, task_id: str) -> None:
        task = self.coordinator.get_task(task_id)
        self.adapter.apply_quota(task_id, task.limit_bytes)
        if task.state.value == "paused":
            self.adapter.pause(task_id)
        else:
            self.adapter.resume(task_id)

    def sync_all(self) -> None:
        for task in self.coordinator.list_tasks():
            if task.id in self.adapter._bindings:  # noqa: SLF001 - same package bridge
                self.sync_task(task.id)
