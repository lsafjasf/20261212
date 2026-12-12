import subprocess
import sys
import time
import unittest

from memory_negotiation import MemoryCoordinator, Priority
from memory_negotiation.models import MiB
from memory_negotiation.process_adapter import CoordinatorProcessBridge, LinuxProcessAdapter


def process_state(pid: int) -> str:
    try:
        with open(f"/proc/{pid}/status", encoding="ascii") as handle:
            text = handle.read()
    except FileNotFoundError:
        return "missing"
    for line in text.splitlines():
        if line.startswith("State:"):
            return line
    return "unknown"


def address_space_limits(pid: int) -> tuple[int, int]:
    with open(f"/proc/{pid}/limits", encoding="ascii") as handle:
        text = handle.read()
    for line in text.splitlines():
        if line.startswith("Max address space"):
            parts = line.split()
            return int(parts[3]), int(parts[4])
    raise AssertionError("Max address space limit not found")


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux process adapter requires /proc")
class LinuxProcessAdapterTests(unittest.TestCase):
    def test_bridge_applies_quota_and_pause_signals(self) -> None:
        child = subprocess.Popen(
            ["sleep", "30"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            adapter = LinuxProcessAdapter()
            adapter.bind("sleep-task", child.pid, 512 * MiB)

            coordinator = MemoryCoordinator(1 * 1024 * MiB)
            coordinator.register_task(
                "sleep-task",
                256 * MiB,
                priority=Priority.NORMAL,
                max_limit_bytes=512 * MiB,
            )
            bridge = CoordinatorProcessBridge(coordinator, adapter)
            bridge.sync_task("sleep-task")
            self.assertEqual(address_space_limits(child.pid), (256 * MiB, 512 * MiB))

            coordinator.request_limit("sleep-task", 512 * MiB, request_id="grow")
            bridge.sync_task("sleep-task")
            self.assertEqual(address_space_limits(child.pid), (512 * MiB, 512 * MiB))
            self.assertNotIn("T (stopped)", process_state(child.pid))

            coordinator.pause_task("sleep-task", reason="test")
            bridge.sync_task("sleep-task")
            time.sleep(0.05)
            self.assertIn("T (stopped)", process_state(child.pid))
            self.assertTrue(adapter.is_alive("sleep-task"))

            adapter.resume("sleep-task")
            time.sleep(0.05)
            self.assertNotIn("T (stopped)", process_state(child.pid))
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
