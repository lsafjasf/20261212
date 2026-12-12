# 超时写入提交确认设计

## 1. 目标

本实现解决 LSM 写入在调用方超时后的结果不确定问题。核心约束是：

1. 只有 WAL 同步成功且 MemTable 已应用，才允许返回 `persisted`；
2. 调用方超时不会取消已经接受的提交；
3. 同一 `request_id` 在超时、崩溃、恢复、刷盘、压缩后都只应用一次；
4. 恢复只接受 WAL 的完整有效前缀，撕裂或校验失败的尾部不能产生提交；
5. 恢复后的键值状态必须与崩溃前已确认成功的结果一致；
6. 确认等待最多 8 秒，确认期间的写 p99 不超过 140 ms；
7. 逻辑内存和 Go heap 不超过 384 MiB。

## 2. 三态确认

```text
                 accepted
                    |
                    v
              +-----------+
  unknown --->|  pending  |---- fsync + apply ----> persisted
  ID          | recovery  |
              +-----+-----+
                    |
          failure before durable bytes
                    |
                    v
              not_committed
```

- `not_committed`：当前进程没有该 ID 的持久记录，也没有仍可能提交的已接受操作。
- `pending_recovery`：请求已进入提交队列，但尚未同时满足“WAL 同步”和“已应用”。
  也可能表示 fsync 结果不确定；此时必须恢复后再确认，不能重放副作用。
- `persisted`：WAL 记录已同步，MemTable 已应用。后续同 ID 请求直接返回幂等命中。

`Confirm(ctx, id)` 等待状态稳定，最长 `ConfirmTimeout`（默认 8 秒）；
`Status`/`ConfirmStatus` 立即返回当前状态。调用方超时后应使用同一 ID 查询或重试，
绝不能以新 ID 重放同一业务动作。

## 3. 写协议

所有写请求进入单写者通道，单写者按批次执行：

```text
register(request_id, fingerprint)
        |
        v
reserve memory / enqueue
        |
        v
assign monotonic seq -> append WAL frames
        |
        v
one fsync for the batch
        |
        +---- failure ----> pending_recovery (never applied)
        |
        v
apply MemTable -> persisted -> notify all joined waiters
```

同一 ID 的并发调用只创建一条 `requestEntry`，其余调用等待同一个 `done` 通道。
成功时只有一个 waiter 看到 `Duplicate=false`，其余是 `Duplicate=true`，但底层只执行
一次 WAL 追加和一次 MemTable 应用。

`request_id` 的指纹覆盖 tombstone 标志、键和值。相同 ID 携带不同内容返回
`ErrRequestIDConflict`，不会覆盖第一次决议。

## 4. 持久化格式

### WAL

WAL 文件按帧顺序追加：

```text
payloadLen uint32 | crc32c uint32 | payload
payload = version | flags | seq | requestID | key | value
```

恢复时：

- 头或 payload 不完整：属于撕裂尾，截断到最后一个有效帧；
- 最后一帧 CRC 错误：按不可信尾部截断；
- 中间帧 CRC 错误：返回 `ErrCorruptWAL`；
- 截断后调用 `fsync`，保证下一次追加不会接在残帧后面。

### SST

SST 使用固定 magic/version 头，后接与 WAL 相同的 CRC 记录帧。记录按键、序号升序
写入。SST 先写 `*.tmp`，`fsync` 后原子改名，再同步目录。

压缩使用 k 路归并迭代器流式读写，不在内存中装载全量输入。为保持请求幂等索引，
当前实现保留所有记录版本；恢复时按请求 ID 选择最高序号。

## 5. 刷盘与压缩

活动 MemTable 达到 `MemTableBytes` 后：

1. 快照并排序记录；
2. 写新 SST、同步、改名；
3. 在状态锁内把新 SST 加入版本并把活动 MemTable 替换为空表；
4. 删除该 MemTable 对应的 WAL 和遗留 WAL；
5. 同步目录。

第 3 步之前读取仍看到旧 MemTable；第 3 步之后读取看到新 SST，不存在数据空窗。
崩溃发生在 SST 改名后、WAL 删除前只会造成恢复时重复见到同一记录，按序号和请求 ID
合并后仍只有一次应用。

压缩只在单写者线程中发布结果。新表完整落盘后才替换表集合，因此旧表在构建期间
始终可读；替换后删除旧表。

## 6. 恢复

打开数据库时：

1. 删除未发布的 `*.tmp`；
2. 扫描并校验所有 SST，重建键值版本和请求索引；
3. 按文件名顺序重放 WAL，解析到最后一个完整 CRC 帧；
4. 恢复期间 MemTable 达到阈值时写成新的 SST；全部有效 WAL 记录落入 SST 后才删除旧
   WAL；
5. 全局序号取 SST 与 WAL 的最大序号；
6. 重建 `request_id -> (fingerprint, seq)`，所以重启后的同 ID 重试仍是幂等命中。

恢复完成后，`persisted` 请求的可见键值与崩溃前一致；缺失请求为 `not_committed`；
若重启过程中仍可观察到未完成的恢复，则状态保持 `pending_recovery`。

## 7. 崩溃矩阵

| 崩溃位置 | 磁盘残留 | 恢复结果 |
| --- | --- | --- |
| WAL 帧写了一半 | 残帧，无持久提交 | 截断尾部，请求 `not_committed` |
| WAL 写完，未 fsync | 可能是完整帧，也可能丢失 | 完整则发布，缺失则 `not_committed` |
| fsync 失败 | 结果不确定 | 当前 `pending_recovery`，重启后落到两个终态之一 |
| fsync 成功，未 apply | 完整持久帧 | 重放后 `persisted` |
| apply 后，未返回 | 完整持久帧 | 重放后 `persisted`，同 ID 重试幂等 |
| SST 临时期 | `.tmp` 不参与恢复 | 删除临时文件，由 WAL 重放 |
| SST 改名后，删除 WAL 前 | SST 与 WAL 同时存在 | 序号仲裁，仍只应用一次 |
| 压缩输出未发布 | 新旧 SST 都在 | 读取全部表，按最高序号取最新值 |

## 8. 内存与延迟

- 写请求在登记时按记录长度和内索引开销预留预算；预留失败直接返回
  `not_committed`/`ErrMemoryLimit`。
- 每批 WAL 帧最多约 4 MiB，避免大值并发时额外分配无界缓冲区。
- MemTable 默认 4 MiB，超过阈值立即刷成 SST，逻辑驻留内存在预算内。
- 压缩使用流式归并，额外内存与表数量和单条记录大小相关，而非全量数据大小。
- 确认路径只读取请求表并等待通道，不持有写锁，不扫描 SST。

默认预算：

```text
MemTableBytes  = 4 MiB
MaxMemoryBytes = 384 MiB
ConfirmTimeout = 8 s
```

## 9. 边界

- `SyncWAL=true` 是持久化语义的前提；显式关闭后只能保证进程内顺序，不保证掉电恢复。
- 当前基线是单机单数据目录；多进程同时打开同一目录需要外部目录锁，未实现跨机协调。
- 请求索引为去重保留全部历史版本；若业务请求量极大，应增加持久化请求账本和按业务
  保留期回收，而不能直接删除仍可能被重试的 ID。
- 恢复时长与 WAL/SST 总量线性相关；8 秒门槛按本仓库验收规模测量，生产环境应按数据
  规模和磁盘带宽预留容量。
