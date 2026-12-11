# 设计：本地仓库的原子代际交接

## 1. 目标与口径

| 项 | 硬约束 | 计数口径 |
| --- | --- | --- |
| 清单一致性 | 混代 = 0 | 一个请求固定到的 generation 与返回清单/层的 generation 必须相同 |
| 摘要一致性 | 错配 = 0 | 写入字节的 SHA-256、长度必须等于描述符；拉取再次校验 |
| 切换 | ≤ 18 s | 从 `Activate` 开始到新指针对后续 `Pin` 可见 |
| 迁移 | 100k 层 ≤ 12 min | 复制、目标复核、切换预检、原子发布的总时长 |
| 拉取吞吐 | ≥ 基线 75% | 迁移窗口吞吐 / 紧邻迁移前基线窗口吞吐 |
| 临时空间 | ≤ 有效层总字节 12% | `.part` 文件预留字节峰值 / 去重后有效层总字节 |

吞吐和空间都按“层字节”计，不从 manifest JSON 或数据库元数据中扣除。切换时间只
包含流量发布本身；旧代际的在途请求不为切换让路，后台自然排空。

## 2. 不变量

系统运行期间维持以下不变量：

1. 一个 `Generation` 被构造后，其 sequence、repository、manifest 字节、manifest
   摘要和层索引不再改变。
2. `Catalog.current` 永远指向已通过完整预检的代际，绝不指向复制中的目标。
3. 一个 `Lease` 的整个生命周期只引用一个 `source`；`Pin` 之后不再读取
   `Catalog.current`。
4. `Lease.PullLayer` 只能在 lease 所属代的层索引中解析 digest，并只打开该代
   store。没有第二仓库 fallback。
5. 目标仓库中可被 `Generation.Verify` 找到的每个 blob，其路径摘要、长度和
   SHA-256 均已匹配。
6. 所有 `.part` 文件的空间在写入前已向空间账本预留；账本上限是有效层总量的
   12% 向下取整。
7. generation 严格递增。过期、相同或未完成的候选不能替换当前代际。

## 3. 写入路径：内容可见性

`FSStore.Install` 的步骤固定为：

```text
validate digest/size
  -> reserve full layer size in SpaceLimiter
  -> create staging/<digest>-*.part
  -> stream bytes: count + SHA-256(size cap = expected+1)
  -> compare exact size and SHA-256
  -> fsync file
  -> rename to blobs/sha256/xx/<digest>
  -> fsync parent directory
  -> chmod 0444
  -> release reservation
```

目标 blob 路径由摘要直接生成。任何长度不足、超长、摘要不符、进程中断或
`rename` 前失败的情况，都只留下不可达的 `.part`；延迟清理可删除它，但它
不会出现在目标清单可解析的路径上。若目标路径已存在，安装器先重新计算摘要：
匹配则去重，不匹配则重新复制覆盖，避免把历史损坏内容带入新代际。

目录采用两位十六进制分片（`blobs/sha256/xx/`），十万层不会集中进入一个超大
目录。测试覆盖摘要错误、原子不可见、截断/损坏修复和并发空间预留。

## 4. 读取路径：为什么不会混代

请求开始时执行：

```go
lease, _ := catalog.Pin()
defer lease.Release()
```

`Pin` 只做一次原子指针 load 和一次引用计数增加。此后：

- manifest 摘要来自 lease 内的不可变 `Generation`；
- layer descriptor 来自该代的层索引；
- blob 打开地址来自该代绑定的 store；
- 返回结果记录该代 generation；
- 所有拉取字节再次经过长度和 SHA-256 校验。

因此一个请求即使跨越多次发布，也不存在“清单读旧代、层读新代”或反向组合。
代码没有全局锁保护热路径，也没有任何跨仓库 fallback；某层不在固定代内就直接
失败，而不是偷偷从另一套仓库补齐。

旧代处于 retired 状态时仍在内存中保持完整。切换路径不等待在途请求，也不修改
旧代数据；只有引用归零后才关闭 drain 信号。即便发生指针发布与 `Pin` 的极小
竞态，请求也可能落到旧代，但它仍然只看到旧代完整快照，符合一致性约束。

`catalog_test.go` 用两道测试证明该性质：

- 阻塞旧代第一次 blob 读取，在阻塞期间切换，确认该请求的 generation、仓库和
  全部字节仍属于旧代；
- 8 个 reader 循环 300 次、同时连续切换 11 次，逐次核验 generation 对应的
  仓库与总字节，混代计数为 0。

## 5. 切换路径：18 秒预算花在哪里

迁移分两段：

```text
Prepare:
  validate candidate sequence > active sequence
  verify every target blob (size + SHA-256)
  build immutable Generation

Activate:
  lock control plane
  confirm active baseline unchanged
  atomic.Pointer.Store(candidate)
  retire old source
  unlock
```

耗时的层复制和全量摘要复核都在 `Prepare` 之前完成。`Activate` 不扫描层、不复制
文件、不等待 reader，只发布一个已构造好的指针，因此其耗时与层数基本无关。

正式运行的 100,000 层验收中：

| 阶段 | 耗时 |
| --- | ---: |
| 复制 | 1,802.509 ms |
| 目标逐层复核 | 441.120 ms |
| 切换预检 | 790.970 ms |
| 原子发布 | 0.000158 ms |
| 迁移合计 | 3,486.040 ms |

切换预检包含候选代全量复核，也远低于 18 秒；真正的发布路径低于 1 微秒。
`Prepared` 只能消费一次，激活失败或基线变化不会改变当前代。

## 6. 临时空间：硬上限而不是事后检查

设有效层总字节为 `A`，迁移目标的空间账本上限：

```text
B = floor(0.12 * A)
```

每个 worker 在创建 `.part` 前预留该层完整 `size`，只有 `rename` 完成或失败清理
后才释放。若同时有 `k` 个层在途，则：

```text
temp_peak <= sum(reserved_i) <= B
temp_ratio = temp_peak / A <= 0.12
```

这是阻塞式预留而非采样估算，不需要在迁移结束后“检查一下有没有超”。若单层本身
大于 `B`，预留直接返回 `ErrTempBudgetExceeded`，迁移在发布前失败；系统不会用
内存缓冲、无界 `.part` 或提前覆盖目标 blob 来绕过约束。

100,000 × 4 KiB 验收中 `A = 409,600,000` 字节、`B = 49,152,000` 字节，实测
峰值为 16,384 字节（0.004%）。峰值只对应 4 个 worker 的在途层。

## 7. 吞吐与迁移速率

拉取热路径没有互斥锁：`Pin`/`Release` 是一次引用计数原子操作，层读取使用
128 KiB 池化缓冲区，单次顺序读并同步校验。迁移使用独立 worker 池、4 路复制，
为在线拉取保留 CPU 和磁盘队列余量。

同一轮 100,000 层验收：

| 窗口 | 吞吐 |
| --- | ---: |
| 迁移前基线 | 4,758.5 MiB/s |
| 迁移窗口 | 4,278.8 MiB/s |
| 切换后 | 4,670.9 MiB/s |
| 迁移/基线 | 89.9% |

迁移窗口共完成 954,638 个批量拉取请求、15.64 GB 读取；错误、混代和摘要错配
均为 0。迁移速率约 28,686 层/秒，距离 12 分钟限制约有 200 倍余量。

该数字来自同一主机、页缓存已热的合成 4 KiB 层，用固定层数和文件操作路径验证
调度、fsync、rename、预检和发布开销；它不等价于跨网络大 blob 的磁盘带宽基准。
生产中应按真实层大小和本地盘带宽重新运行同一门槛程序。

## 8. 失败语义与恢复

- 源层损坏：复制阶段摘要失败，当前代不变，目标候选不可发布。
- 目标层损坏：全量复核失败，当前代不变。
- 空间不足或单层超预算：在写入前失败，当前代不变。
- 进程中断：目标仓库只留下孤立 `.part` 或已校验 blob；没有候选清单被激活，
  重跑会校验已存在的 blob 并继续。
- 激活基线被另一发布者改变：`Activate` 返回 `ErrActiveChanged`，不覆盖新代。
- 拉取发现字节摘要不符：请求失败并计入错配，不把损坏层当成功返回。

## 9. 边界

本实现覆盖交接内核，不实现 OCI Distribution HTTP 协议、鉴权、垃圾回收和跨主机
复制。生产接入需要：

1. 为具体注册表实现 `repo.Store`（对象存储、文件系统或块设备）；
2. 在 HTTP 请求进入时固定 generation，并让 manifest/layer handler 共用该 lease；
3. 把空间账本映射到目标文件系统的实际可用空间；
4. 定期清理 retired 代的 staging 和可回收 blob；
5. 用真实镜像层大小重跑 `bench` 门槛。
