"""存储集群仿真(旧热存储 / 新集群)。

每个集群保存不可变分片, 写入按 (窗口键, 校验和) 幂等, 读取时重新校验
摘要以拦截静默损坏。操作延迟通过可注入的 :class:`LatencyModel` 建模,
内存预算按逻辑字节累计, 与仿真进程的真实内存解耦。
"""

from __future__ import annotations

from dataclasses import dataclass

from .segment import Segment


@dataclass
class LatencyModel:
    """操作延迟模型(毫秒), 取固定值加抖动, 便于确定性复现实验。"""

    put_base_ms: int = 40
    get_base_ms: int = 8
    delete_base_ms: int = 20
    verify_base_ms: int = 12
    jitter_ms: int = 4

    def cost(self, rng, base_ms: int, logical_bytes: int,
             per_mb_ms: float) -> int:
        mb = max(1.0, logical_bytes / (1024 * 1024))
        linear = int(per_mb_ms * mb)
        return base_ms + linear + rng.randint(0, self.jitter_ms)


class ChecksumMismatch(RuntimeError):
    pass


class Cluster:
    def __init__(self, name: str, latency: LatencyModel,
                 put_per_mb_ms: float = 6.0,
                 get_per_mb_ms: float = 1.5) -> None:
        self.name = name
        self.latency = latency
        self._put_per_mb_ms = put_per_mb_ms
        self._get_per_mb_ms = get_per_mb_ms
        self._segments: dict[tuple, Segment] = {}
        self.resident_bytes = 0
        self.op_count = 0

    def has(self, key: tuple[str, int, int]) -> bool:
        return key in self._segments

    def get(self, key: tuple[str, int, int]) -> Segment:
        segment = self._segments[key]
        if segment._digest() != segment.checksum:
            raise ChecksumMismatch(f"{self.name} corrupt segment {key}")
        self.op_count += 1
        return segment

    def get_latency_ms(self, rng, logical_bytes: int) -> int:
        return self.latency.cost(
            rng, self.latency.get_base_ms, logical_bytes,
            self._get_per_mb_ms)

    def put(self, segment: Segment) -> None:
        """幂等写入: 同键同摘要直接复用, 同键不同摘要视为冲突。"""
        existing = self._segments.get(segment.key())
        if existing is not None:
            if existing.checksum != segment.checksum:
                raise ChecksumMismatch(
                    f"{self.name} conflicting checksum for {segment.key()}")
            return 0
        if segment._digest() != segment.checksum:
            raise ChecksumMismatch("refusing to write corrupt segment")
        self._segments[segment.key()] = segment
        self.resident_bytes += segment.logical_bytes
        self.op_count += 1
        return None

    def put_latency_ms(self, rng, logical_bytes: int) -> int:
        return self.latency.cost(
            rng, self.latency.put_base_ms, logical_bytes,
            self._put_per_mb_ms)

    def replace_compressed(self, segment: Segment) -> None:
        existing = self._segments[segment.key()]
        if existing.checksum != segment.checksum:
            raise ChecksumMismatch("compression must preserve checksum")
        self._segments[segment.key()] = segment

    def delete(self, key: tuple[str, int, int]) -> int:
        segment = self._segments.pop(key)
        self.resident_bytes -= segment.logical_bytes
        self.op_count += 1
        return self.latency.delete_base_ms

    def keys(self) -> list[tuple[str, int, int]]:
        return list(self._segments.keys())

    def __contains__(self, key: tuple[str, int, int]) -> bool:
        return self.has(key)
