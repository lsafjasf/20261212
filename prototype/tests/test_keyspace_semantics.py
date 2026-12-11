"""核心语义验收：S1 零串键、S2 零跨读、S3 秒级切换、S4 挂载一致性、恢复与 fencing。"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsm_keyspace import (  # noqa: E402
    EpochStale,
    KeyOutOfRange,
    KeyspaceEngine,
    KeyspaceNotReady,
    RANGE_UNIT,
)
from lsm_keyspace.errors import BoundaryAssertionFailed  # noqa: E402


def _keys_in_range(engine, keyspace_id):
    meta = engine.manifest.get(keyspace_id)
    runtime = engine._runtimes[keyspace_id]
    for key in list(runtime.memtable) + [
        k for sst in runtime.ssts for k in sst.records
    ]:
        assert meta.key_range.contains(key), f"串键: ks={keyspace_id} key={key}"


def test_ranges_are_disjoint():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    engine.create_keyspace(2, "req-2")
    r1 = engine.manifest.get(1).key_range
    r2 = engine.manifest.get(2).key_range
    assert r1.end == r2.start
    assert r1.start == 0 and r1.end == RANGE_UNIT
    assert r2.start == RANGE_UNIT and r2.end == 2 * RANGE_UNIT


def test_s1_no_cross_range_write():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    engine.put(1, 1, 5, b"in-range")
    try:
        engine.put(1, 1, RANGE_UNIT, b"out-of-range")
    except KeyOutOfRange:
        pass
    else:
        raise AssertionError("越界写未被拒绝")
    _keys_in_range(engine, 1)


def test_s1_ingest_boundary_assertion():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    try:
        engine.bulk_ingest(1, 1, {RANGE_UNIT + 1: b"x", RANGE_UNIT + 9: b"y"})
    except BoundaryAssertionFailed:
        pass
    else:
        raise AssertionError("越界 SST 未被拦截")
    assert engine.manifest.get(1).sst_files == []  # 失败产物未挂载


def test_s2_no_cross_tenant_read():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    engine.create_keyspace(2, "req-2")
    engine.bulk_ingest(1, 1, {1: b"a1", 2: b"a2"})
    engine.bulk_ingest(2, 1, {RANGE_UNIT + 1: b"b1"})
    engine.put(2, 1, RANGE_UNIT + 2, b"b2")

    scan_a = engine.scan(1, 1)
    scan_b = engine.scan(2, 1)
    assert set(scan_a) == {1, 2}
    assert set(scan_b) == {RANGE_UNIT + 1, RANGE_UNIT + 2}
    # A 的读路径触达 B 的键时 fail-closed 拒绝，物理上拿不到对方数据
    for ks, foreign_key in ((1, RANGE_UNIT + 1), (2, 1)):
        try:
            engine.get(ks, 1, foreign_key)
        except KeyOutOfRange:
            pass
        else:
            raise AssertionError(f"ks={ks} 越界读未被拒绝")


def test_s3_switch_under_five_seconds_and_idempotent():
    engine = KeyspaceEngine()
    elapsed = engine.create_keyspace(7, "req-7")
    assert elapsed < 5.0
    assert engine.create_keyspace(7, "req-7") == 0.0  # 重复请求幂等
    # 路由未收敛的新空间返回 NOT_READY（先造一个未广播的空间）
    engine.allocator.allocate(9)
    try:
        engine.get(9, 1, 123)
    except KeyspaceNotReady:
        pass
    else:
        raise AssertionError("未收敛空间应返回 NOT_READY")


def test_s3_existing_tenant_unaffected():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    engine.put(1, 1, 1, b"before")
    engine.create_keyspace(2, "req-2")  # 开通新空间
    assert engine.get(1, 1, 1) == b"before"  # 存量租户零中断


def test_s4_ingest_million_key_budget_shape():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    total = 1_000_000
    shard_size = total // 16
    start = time.perf_counter()
    for shard in range(16):
        base = shard * shard_size
        records = {base + i: f"v{base + i}".encode() for i in range(shard_size)}
        engine.bulk_ingest(1, 1, records)
    elapsed = time.perf_counter() - start
    assert len(engine.scan(1, 1)) == total
    assert engine.manifest.committed_revisions == 17  # 1 CREATE + 16 INGEST
    print(f"\n百万键 16 分片挂载耗时（原型环境）: {elapsed:.2f}s")


def test_epoch_fencing_after_drop():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    engine.put(1, 1, 1, b"v1")
    engine.drop_keyspace(1)
    try:
        engine.put(1, 1, 1, b"stale")
    except (KeyspaceNotReady, EpochStale):
        pass
    else:
        raise AssertionError("删除后旧路由必须被 fencing")


def test_rebuild_after_crash():
    engine = KeyspaceEngine()
    engine.create_keyspace(1, "req-1")
    engine.bulk_ingest(1, 1, {1: b"a", 2: b"b"})
    engine.recover()  # 模拟重启：Manifest 重放
    assert engine.get(1, 1, 1) == b"a"
    assert engine.get(1, 1, 2) == b"b"


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for fn in fns:
        fn()
        print(f"PASS {fn.__name__}")
    print(f"\n全部 {len(fns)} 项验收通过")
