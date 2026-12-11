# retention-shadow

消息平台保留策略的预演（shadow）模式实现。新规则先在影子窗口内计算每条
消息的删除/保留结果并冻结到磁盘计划，全程不触碰线上消息；正式执行前对
冻结计划做全量复核，任何源、策略或计划漂移都会在调用删除端之前失败。

## 设计要点

- 单遍流式处理：消息按序号逐个生成、求值、哈希并写入位图，没有按消息增长
  的内存结构，窗口从一万条扩到十亿条时代价不变。
- 冻结位图计划：`internal/planfile` 用 1 bit/消息记录删除决策，十亿条约
  125 MB；计划头固化窗口、策略哈希以及 shadow 阶段的源摘要和决策摘要。
- 三道摘要：源摘要证明输入一致，决策摘要证明策略输出一致，计划摘要证明
  磁盘位图未被篡改或损坏。
- 删除零误删：`apply` 先完整跑一遍 `recheck`，只有全部不变量成立才会按
  冻结位图调用删除端；反例测试断言漂移时删除端调用次数为 0。
- 确定性合成流：`internal/synth` 让消息成为序号的纯函数，shadow、verify、
  apply 三阶段看到完全相同的输入，便于复现与交叉验证。

## 目录

```text
cmd/retentionctl      命令行入口
internal/retention    窗口、消息模型、策略求值与规范编码
internal/synth        确定性合成消息流
internal/planfile     冻结位图计划的流式读写与结构校验
internal/shadow       shadow/verify/apply 三阶段编排与安全闸门
internal/resource     墙钟、CPU、RSS 资源采样
internal/digest       流式 SHA-256
```

## 运行

```bash
go build -o bin/retentionctl ./cmd/retentionctl

# 仅预演，不产生任何删除
./bin/retentionctl simulate -count 1000000000 -mode shadow -gomaxprocs 2

# 预演 + 复核 + 执行，输出三阶段一致性报告
./bin/retentionctl simulate -count 1000000 -mode all -gomaxprocs 2
```

`-gomaxprocs 2` 将 Go 调度器限制在 2 个逻辑核内，模拟 CPU 上限。

## 测试

```bash
go test ./...
go test -race ./internal/retention ./internal/shadow ./internal/synth ./internal/planfile
go vet ./...
```

安全反例 `TestExecuteRejects*` 分别注入源漂移、策略漂移和计划损坏，验证
全部在删除前失败且删除端零调用。
