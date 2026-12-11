"""LSM 多租户独立业务空间最小原型。

仅验证设计文档中的核心语义：
- 键范围互不相交，越界写构造级拒绝（S1）；
- 读路径按鉴权身份物理隔离，跨业务读取为零（S2）；
- 在线开通为元数据快路径，惰性建资源，切换耗时有界（S3）；
- bulk ingest 离线构表 + 原子挂载（S4），挂载前后读一致性。
"""

from .errors import KeyspaceError, KeyOutOfRange, KeyspaceNotReady, EpochStale
from .range_allocator import RangeAllocator, RANGE_UNIT
from .manifest import Manifest
from .engine import KeyspaceEngine

__all__ = [
    "KeyspaceError",
    "KeyOutOfRange",
    "KeyspaceNotReady",
    "EpochStale",
    "RangeAllocator",
    "RANGE_UNIT",
    "Manifest",
    "KeyspaceEngine",
]
