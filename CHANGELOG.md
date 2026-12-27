# Changelog

## v0.0.2
_发布日期：2026-10-24_

- build: use published go-events v0.0.5

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace

## Unreleased

### 新增

- 实现 `storage.AtomicBatchStorage.CompareAndSwapBatch`：多个 key 的条件写放进同一次线性一致提交，
  并声明 `CapabilityAtomicBatch`，核心 `MultiLock`（多 key 全有全无）首次可在本介质上使用。
  参数非法（空 LockID / nil Information / NewVersion=0 / 重复 LockID）在任何存储访问前返回；
  任一前提不成立时一个 key 都不写。

- build: 升级依赖到 go-storage/go-storage-lock v0.1.0
