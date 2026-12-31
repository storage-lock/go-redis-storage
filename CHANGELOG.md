# Changelog

## v0.2.2
_发布日期：2027-01-01_

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25
- feat: 实现 `storage.HealthCheckable`（`Health(ctx) error`）：一次 `PING` 往返，验证 Redis 服务端可达；
  client 未初始化时返回明确的 redis 层错误而不是 nil 解引用。

## v0.2.1
_发布日期：2026-12-30_


### 修复

- 测试 `redis_lease_test.go` 现在能用上 `storage.LeaseBinder` / `CheckLeaseBinding`：
  go-storage 升到 v0.2.0（该接口在此版本引入），go-storage-lock 升到 v0.3.8。

## v0.2.0
_发布日期：2026-12-30_

### 新增

- 实现 `storage.AtomicBatchStorage.CompareAndSwapBatch`：多个 key 的条件写放进同一次线性一致提交，
  并声明 `CapabilityAtomicBatch`，核心 `MultiLock`（多 key 全有全无）首次可在本介质上使用。
  参数非法（空 LockID / nil Information / NewVersion=0 / 重复 LockID）在任何存储访问前返回；
  任一前提不成立时一个 key 都不写。


## v0.0.2
_发布日期：2026-10-24_

- build: use published go-events v0.0.5

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace
