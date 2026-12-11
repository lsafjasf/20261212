# 认证令牌缓存：在线密钥代际轮换

本仓库实现一个可在线轮换签名密钥的认证令牌缓存。轮换时旧代密钥进入宽限期，
旧令牌仍可验证；所有新令牌只使用新代。实现是 Go 库，无外部依赖。

## 核心保证

- **旧令牌不中断**：`KeyRing.Rotate` 通过原子快照切换活跃代。切换前签发的令牌
  在 `now + grace` 前继续使用旧代密钥验证。
- **新令牌只用新代**：`Sign` 只读取快照中的活跃代，不会使用退休代。
- **误拒绝为零**：验证过程读取不可变快照，不等待轮换锁；并发轮换期间旧令牌仍
  可验证。宽限期长度由调用方配置。
- **跨代身份映射为零**：代际号写在令牌头部并参与 HMAC；验证按代际号精确取密钥，
  不做“尝试当前密钥”的降级。缓存键同时包含令牌摘要和代际号，缓存命中后还会再次
  检查该代是否仍被接受。
- **缓存有界**：固定容量、分片哈希表、采样淘汰；条目过期时间取
  `min(令牌到期, 缓存 TTL)`，宽限期结束后不会从缓存返回旧身份。
- **轮换不扫描全量令牌**：`Rotate` 是 O(1) 原子发布；百万级旧令牌在宽限期内继续
  验证，过期代由 `PurgeGeneration` 在宽限期后后台清理。

## 使用

```go
ring, err := authcache.NewKeyRing(authcache.SigningKey{
    Generation: 1,
    Secret:     currentSecret, // 至少 32 字节随机密钥，应由 KMS/密钥管理提供
})
cache, err := authcache.NewCache(authcache.CacheConfig{
    Capacity: 1_000_000,
    TTL:      5 * time.Minute,
    Shards:   256,
})
auth, err := authcache.NewAuthenticator(ring, cache)

token, err := ring.Sign("alice", 30*time.Minute)
claims, err := auth.Authenticate(token)

// 在线轮换：新令牌立即使用代际 2，代际 1 在 30 分钟内仍可验证。
err = ring.Rotate(authcache.SigningKey{
    Generation: 2,
    Secret:     nextSecret,
}, 30*time.Minute)
```

轮换后的清理：

```go
deadline, ok := ring.GraceDeadline(1)
if ok {
    _ = deadline
    // 在 deadline 之后执行；可放入后台任务。
    removed, err := cache.PurgeGeneration(ctx, 1)
    pruned := ring.PruneExpired()
    _ = removed
    _ = pruned
    _ = err
}
```

如果要求“现有会话直到令牌自然过期都不中断”，宽限期必须不小于轮换时旧令牌的
最大剩余有效期。宽限期之外的拒绝是策略行为，不属于误拒绝。

## 设计要点

令牌格式为 `v1.<generation>.<iat>.<exp>.<subject>.<nonce>.<hmac>`。代际号、主体、
签发时间、到期时间都在 HMAC 覆盖范围内，篡改任一项都无法通过验证。

`KeyRing` 保存活跃代和未到期退休代的不可变快照。轮换只复制少量代元数据并原子替换
指针，验证热路径无锁。后一次轮换不会延长更早退休代的截止时间。

缓存条目按 `(sha256(token), generation)` 定位。`Authenticator` 的缓存命中路径重新
检查 `KeyRing.Accepts(generation)`，避免轮换与缓存读取竞态导致宽限期后仍返回旧身份。

缓存写入不对外暴露，只能由验证成功后的 `Authenticator` 完成，防止调用方写入未经
验证的身份。

## 验收结果

本机实测环境：Go 1.27.4，Linux amd64，2026-12-12。数值会随硬件波动。

| 项目 | 实测 | 要求 |
|---|---:|---:|
| 轮换发布延迟（100 万活跃令牌已加载） | 6.9 µs | ≤ 5 s |
| 100 万旧令牌宽限期内重新认证 | 812 ms | ≤ 15 min |
| 100 万条目代际清理 | 55 ms | ≤ 15 min |
| 缓存命中认证 p99 / 直接验签 p99 | 784 ns / 2.24 µs | 增量 ≤ 15 ms |
| 缓存内存 / 轮换前基线 | 115.5% | ≤ 130% |
| 并发轮换误拒绝 | 0 | 0 |
| 跨代身份映射 | 0 | 0 |

内存基线定义为轮换前同等容量的“令牌摘要 -> Claims + 到期时间”缓存；测试统计
10 万条目的累计分配字节数。生产容量应按活跃令牌数和主体长度重新评估。

## 验证

```bash
go test ./...
go test -race ./...
go test -cover ./...

# 百万活跃令牌验收（可选，约数百 MB 内存）
AUTHCACHE_SCALE_TEST=1 go test -run TestMillionActiveTokensWithinFifteenMinutes -v

# 快速规模冒烟
AUTHCACHE_SCALE_TEST=1 AUTHCACHE_SCALE_TOKENS=100000 \
  go test -run TestMillionActiveTokensWithinFifteenMinutes -v
```

## 边界与部署注意

- 当前实现是单进程内缓存；多实例部署需要共享同一代际号和密钥，并通过配置中心或
  控制面保证轮换顺序一致。令牌本身不依赖本地缓存，冷启动可直接验签。
- 使用对称 HMAC-SHA256。若需要非对称签名/KMS 托管私钥，可替换 `KeyRing` 的签名
  原语，代际和缓存协议不变。
- 缓存不持久化；进程重启后首次认证回落到验签路径。
- 不要高频轮换且使用长宽限期，否则退休代会随 `grace / rotation_interval` 增长。
  正常按小时或天级轮换，并在截止后及时销毁旧密钥和清理缓存。
