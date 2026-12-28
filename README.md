# go-redis-storage

## 能做什么

- `CapabilityCAS` — 单 key 线性一致条件写（建锁前提）
- `CapabilityReliableTime` — 可信、跨节点可协调的时间源（建锁前提）
- `CapabilityAtomicDelete` — 原子条件删除
- `CapabilityWatch` — 状态变更通知（仅优化等待，不是互斥前提）

`GetName()` 返回 `redis-storage`。

## 构造函数

```go
func NewRedisStorageOptions()
func NewRedisStorageOptionsWithURI(uri string)
func NewRedisConnectionManagerFromURI(uri string)
```

包名：`redis_storage`

## 分布式锁的前提

锁的正确性依赖两件事：同一个 `lockId` 上有**线性一致的 CAS**，以及
**可靠、单调且跨节点可协调的时间源**。能力标志是接口自述，不是证明；
具体约束与故障模型见
[go-storage-lock 的 README](https://github.com/storage-lock/go-storage-lock#能力边界)。

## 记录级 TTL（`LeaseBinder`）

本包实现 `storage.LeaseBinder`（`BindRecordLease()` 为 true）：Lua 脚本
（`createScript` / `updateScript` / `batchScript`）在写完 `version` 与 `json` 的同一次
`EVAL` 里用 `PEXPIRE` 设 TTL（墓碑与无到期点的记录用 `PERSIST`）。持有者崩溃且无人续租时，
记录由 Redis 自己删掉。

- **TTL 按"整租期/宽限"算**：`TTL = max(剩余租期, RecordTTLGrace)`，剩余量与 Lua 内的 `TIME`
  同源、向上取整进毫秒。`RecordTTLGrace` 默认 60s（记录里没有 `LockBeginTime`，无法反推
  租期长度，用 60s 当作"距上一次写入至少再活多久"的下限）；所以服务端只可能更晚删、
  不会更早删，队列元素被认领后也不会因为超过一个小租期没重写而连同 payload 消失。
- **`PERSIST` 用于墓碑**：`LockCount == 0` 或没有到期点的记录不设 TTL，保证 fencing 版本
  严格递增（与 etcd 后端的 held-only 默认一致）。
- `SetDisableRecordTTL(true)` 可完全关闭。

## 用法

```go
store, err := redis_storage.NewRedisStorageOptions(...)
lock, err := storage_lock.NewStorageLock(store, "my-lock-key")
owner := lock.NewOwnerId()
err = lock.Lock(ctx, owner)
```

同一套 `构造 Storage → NewStorageLock → Lock(ctx, ownerId)` 在
[go-storage-lock-example](https://github.com/storage-lock/go-storage-lock-example) 里有
各后端的完整示例。

## License

MIT
