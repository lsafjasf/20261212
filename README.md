# 20261212

Repository initialized for 20261212.

## 运行时审计策略切换（audit-switch）

Go 实现的运行时可切换访问审计引擎：不可变策略快照 + 原子指针发布 +
请求级版本钉住，保证同一请求只应用一个策略版本，切换不影响在途请求。

目录：

- `audit/`：引擎（快照、管理器、Scope、sink、指标）与测试
- `cmd/auditdemo/`：端到端 SLO 验证程序
- `docs/DESIGN.md`：设计与正确性论证

复现：

```bash
go test ./... -race -count=1 -cover          # 正确性 + 竞态检测
go test ./audit -bench . -benchmem -cpu 8    # 热路径与切换基准
go run ./cmd/auditdemo -requests 3000000 \
    -switches 300 -cpu-check                 # 全量 SLO + CPU 对照
```

SLO 阈值可通过 `-p99`、`-switch-slo`、`-err-ppm` 调整，任一指标不
达标程序以非零码退出。
