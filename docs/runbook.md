# 分域迁移运行手册

## 上线前检查

- 目标认证域已完成证书、JWKS/OIDC 元数据和租户配置验证。
- 所有路由节点都能读到控制面的当前 plan epoch，旧快照会被拒绝。
- `AUTHROUTE_SIGNING_KEY`、`AUTHROUTE_ADMIN_TOKEN` 来自密钥管理，不写入镜像或日志。
- `AUTHROUTE_SHARDS` 为 2 的幂；`AUTHROUTE_MIGRATION_WORKERS` 不超过分片数。
- 监控确认 `authroute_identity_mismatches_total` 和
  `authroute_session_domain_hops_total` 基线为零。

## 迁移步骤

1. 记录源域名、目标域名、租户 ID 和当前准入域。
2. 创建 `staged` 计划：

```bash
curl -sS -X POST "$ROUTER/admin/migrations" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d "{\"tenant_id\":\"$TENANT\",\"source_domain\":\"$SOURCE\",\"target_domain\":\"$TARGET\"}"
```

3. 验证计划：`source` 必须是当前准入域，`phase=staged`，`epoch` 已递增。
4. 执行提交并确认 `within_sla=true`：

```bash
curl -sS -X POST "$ROUTER/admin/migrations/$TENANT/commit" \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

5. 观察 1 分钟：新会话应进入目标域，错误率和身份串用计数必须保持为零。
6. 后台重绑：

```bash
curl -sS -X POST "$ROUTER/admin/migrations/$TENANT/migrate" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"workers":64}'
```

7. 重绑完成后执行 `complete`。若返回 `409 source-domain sessions still exist`，
   重新执行第 6 步，不得跳过检查。
8. 再次查询计划，确认 `phase=drained`。

## 回滚

### `staged` 阶段

尚未切换准入域，直接取消：

```bash
curl -sS -X POST "$ROUTER/admin/migrations/$TENANT/abort" \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

取消后当前租户继续使用源域。再次创建计划时，`source` 仍必须是当前准入域。

### `cutover` 之后

不能原地回退，因为新会话已经进入目标域。只有完成当前迁移并进入 `drained` 后，
再创建一次 `source=目标域, target=原源域` 的新计划。该回滚使用新 epoch，仍保持
主体和会话绑定不变化。

## 监控与告警

| 指标 | 告警条件 | 处理 |
| --- | --- | --- |
| `authroute_identity_mismatches_total` | 任意增长 | 暂停提交/迁移，检查令牌租户与监听器映射 |
| `authroute_session_domain_hops_total` | 任意增长 | 暂停迁移，检查客户端 `presented_domain` 与计划快照 |
| commit `duration` | `> 15s` 或 `within_sla=false` | 停止重绑，检查节点时钟与计划分发 |
| `authroute_sessions_rehomed_total` | 长时间不增长 | 检查 worker、分片和上下文取消 |
| 进程 RSS | 持续超过预算 | 降低会话 TTL，检查分片数与重复会话 |

## 容量与参数

- 会话 TTL 默认 30 分钟；缩短 TTL 会降低内存但提高重新认证频率。
- 分片数默认 256，单分片写锁只覆盖一个分片；分片数必须为 2 的幂。
- worker 默认 64。实测 100 万会话约 35 ms 完成，10 分钟是保守上限。
- 路由状态实测约 159 MiB/100 万会话；额外连接池不随会话数增长。

## 故障处理

- 进程重启：内存绑定丢失。生产环境应连接共享会话目录；若目录不可用，应让请求重新
  认证，不能默认选择任一认证域。
- 个别节点未更新计划：该节点继续旧域路由。控制面需按 15 秒预算重试，并记录节点
  epoch；不能对同一会话执行双向重绑。
- 目标域故障：若尚未 `commit`，直接 `abort`；若已 `commit`，按“forward rollback”
  完成到目标域后再发起反方向迁移，避免会话在计划中途双向跳转。
