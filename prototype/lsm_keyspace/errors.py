"""原型使用的错误码，与设计文档中的错误命名保持一致。"""


class KeyspaceError(Exception):
    """所有 keyspace 相关错误的基类。"""


class KeyOutOfRange(KeyspaceError):
    """用户键不属于当前 keyspace 的键区间（对应 S1 第一道防线）。"""


class KeyspaceNotReady(KeyspaceError):
    """路由尚未在本节点收敛，客户端应带 epoch 重试。"""


class EpochStale(KeyspaceError):
    """请求携带了过期 epoch，被 fencing 拒绝。"""


class KeyspaceNotFound(KeyspaceError):
    """keyspace 不存在或已删除。"""


class BoundaryAssertionFailed(KeyspaceError):
    """SST 键区间断言失败，产物作废并进入 quarantine（fail-closed）。"""
