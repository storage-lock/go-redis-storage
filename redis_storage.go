package redis_storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/golang-infrastructure/go-iterator"
	"github.com/redis/go-redis/v9"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// ------------------------------------------------ ---------------------------------------------------------------------

// Lua 脚本：原子 CAS 操作
// Redis 的 SET NX 不支持多字段+条件判断，Lua 保证"读版本+写"原子

const (
	// createScript 原子创建：key 不存在时写入 version 和 json，返回 1；已存在返回 0
	// 写入成功后向 KEYS[2]（watch 频道）PUBLISH 新的 json，驱动 Watch() 的通知。
	// ARGV[3] 是这条记录的服务端 TTL（相对剩余毫秒，0 表示不设）：剩余量由 Go 侧用
	// Redis 自己的 TIME 算出（与脚本内的时钟同源），再交给 PEXPIRE；到期由 Redis 自己删除，
	// 其它参与者的可见性不再依赖其壁钟。
	createScript = `
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('HSET', KEYS[1], 'version', ARGV[1], 'json', ARGV[2])
    if ARGV[3] ~= '0' then
        redis.call('PEXPIRE', KEYS[1], ARGV[3])
    end
    redis.call('PUBLISH', KEYS[2], ARGV[2])
    return 1
else
    return 0
end
`

	// updateScript 原子更新：当前 version 匹配时写入新 version 和 json，返回 1；不匹配返回 0
	// 写入成功后向 KEYS[2]（watch 频道）PUBLISH 新的 json，驱动 Watch() 的通知
	updateScript = `
if redis.call('HGET', KEYS[1], 'version') == ARGV[1] then
    redis.call('HSET', KEYS[1], 'version', ARGV[2], 'json', ARGV[3])
    if ARGV[4] ~= '0' then
        redis.call('PEXPIRE', KEYS[1], ARGV[4])
    else
        redis.call('PERSIST', KEYS[1])
    end
    redis.call('PUBLISH', KEYS[2], ARGV[3])
    return 1
else
    return 0
end
`

	// deleteScript 原子删除：当前 version 匹配时删除 key，返回 1；不匹配返回 0
	// 删除成功后向 KEYS[2]（watch 频道）PUBLISH 空字符串，通知锁已释放
	deleteScript = `
if redis.call('HGET', KEYS[1], 'version') == ARGV[1] then
    redis.call('DEL', KEYS[1])
    redis.call('PUBLISH', KEYS[2], '')
    return 1
else
    return 0
end
`
)

// batchScript 多 key 条件写。整个批次在一次 EVAL 里完成：
// Redis 单线程执行脚本，脚本内不存在"检查完 A 后 B 被别人改掉"的窗口。
//
// KEYS 按 op 成对排列：第 i 个 op 用 KEYS[2i-1]（lock key）与 KEYS[2i]（watch 频道）。
// ARGV 按 op 三个一组：期望版本（"0" 表示必须不存在）、新版本、新 json。
// 返回 0 成功；1 有"必须不存在"的 key 已存在；2 有"版本必须匹配"的 key 不存在或版本不符。
//
// 两轮遍历：先检查全部前提，再全部写入。任何前提不成立时一个 key 都没有被写。
const batchScript = `
local stride = 4
local count = #KEYS / 2

-- 第一轮：检查全部前提，不改任何数据
for i = 1, count do
    local expected = ARGV[(i - 1) * stride + 1]
    local key = KEYS[(i - 1) * 2 + 1]
    if expected == '0' then
        if redis.call('EXISTS', key) == 1 then
            return 1
        end
    else
        local current = redis.call('HGET', key, 'version')
        if current ~= expected then
            return 2
        end
    end
end

-- 第二轮：全部写入，并通知监听方
for i = 1, count do
    local offset = (i - 1) * stride
    local key = KEYS[(i - 1) * 2 + 1]
    local channel = KEYS[(i - 1) * 2 + 2]
    local newVersion = ARGV[offset + 2]
    local json = ARGV[offset + 3]
    redis.call('HSET', key, 'version', newVersion, 'json', json)
    local ttl = ARGV[offset + 4]
    if ttl ~= '0' then
        redis.call('PEXPIRE', key, ttl)
    else
        redis.call('PERSIST', key)
    end
    redis.call('PUBLISH', channel, json)
end
return 0
`

// ------------------------------------------------ ---------------------------------------------------------------------

// RedisStorage 基于 Redis 的存储引擎实现
type RedisStorage struct {
	options *RedisStorageOptions
	client  *redis.Client
}

var _ storage.Storage = &RedisStorage{}
var _ storage.HealthCheckable = &RedisStorage{}

// NewRedisStorage 创建一个基于 Redis 的存储引擎
func NewRedisStorage(ctx context.Context, options *RedisStorageOptions) (*RedisStorage, error) {

	if err := options.Check(); err != nil {
		return nil, err
	}

	s := &RedisStorage{
		options: options,
	}

	err := s.Init(ctx)
	if err != nil {
		return nil, err
	}

	return s, nil
}

const RedisStorageName = "redis-storage"

// DefaultRedisRecordTTLGrace 是记录级 TTL 在"整租期"之外的最小余量（默认 60s）。
//
// 记录里没有 LockBeginTime，无法反推这次租期有多长，所以只能把"距上一次写入
// 至少再活这么久"作为下限。小于 1 秒的记录租期、或一次迟到的写入，靠它才不会被
// 提前删掉；队列元素被认领后超过一个短租期没重写，也靠它保住 payload。
// 想要崩溃兜底更快生效的部署可以用 SetRecordTTLGrace 调小它。
const DefaultRedisRecordTTLGrace = 60 * time.Second

func (x *RedisStorage) GetName() string {
	return RedisStorageName
}

// Capabilities 声明 Redis 存储支持的能力
// Redis 通过 Lua 脚本实现原子 CAS，通过 TIME 命令提供服务端时间，Lua DEL 实现真删，
// 且支持 Keyspace Notifications 作为 Watch 能力。
// BindRecordLease 声明本存储会按记录租期给 key 设服务端 TTL（PEXPIRE）。
func (x *RedisStorage) BindRecordLease() bool {
	return x.options != nil && !x.options.DisableRecordTTL
}

func (x *RedisStorage) Capabilities() []storage.StorageCapability {
	return []storage.StorageCapability{
		storage.CapabilityCAS,
		storage.CapabilityReliableTime,
		storage.CapabilityAtomicDelete,
		storage.CapabilityWatch,
		storage.CapabilityAtomicBatch,
	}
}

func (x *RedisStorage) Init(ctx context.Context) error {
	client, err := x.options.ConnectionManager.Take(ctx)
	if err != nil {
		return err
	}
	// 探活幂等：确保连接可用
	if err := client.Ping(ctx).Err(); err != nil {
		return err
	}
	x.client = client
	return nil
}

// lockKey 返回 Redis 中存储锁信息的 Hash key
func (x *RedisStorage) lockKey(lockId string) string {
	return fmt.Sprintf("%s:lock:%s", x.options.KeyPrefix, lockId)
}

// CreateWithVersion 原子创建锁记录
// Lua 脚本保证"检查 key 不存在 + 写入"是原子操作，不存在 Check-Then-Act 竞态
func (x *RedisStorage) CreateWithVersion(ctx context.Context, lockId string, version storage.Version, lockInformation *storage.LockInformation) error {
	key := x.lockKey(lockId)
	result, err := x.client.Eval(ctx, createScript, []string{key, x.publishChannel(lockId)},
		strconv.FormatUint(uint64(version), 10),
		lockInformation.ToJsonString(),
		strconv.FormatInt(x.ttlMillis(lockInformation), 10),
	).Int64()
	if err != nil {
		return err
	}
	if result == 0 {
		return storage_lock.ErrVersionMiss
	}
	return nil
}

// UpdateWithVersion 原子更新锁记录
// Lua 脚本保证"读版本 + 写"是原子操作，不存在 Check-Then-Act 竞态
func (x *RedisStorage) UpdateWithVersion(ctx context.Context, lockId string, exceptedVersion, newVersion storage.Version, lockInformation *storage.LockInformation) error {
	key := x.lockKey(lockId)
	result, err := x.client.Eval(ctx, updateScript, []string{key, x.publishChannel(lockId)},
		strconv.FormatUint(uint64(exceptedVersion), 10),
		strconv.FormatUint(uint64(newVersion), 10),
		lockInformation.ToJsonString(),
		strconv.FormatInt(x.ttlMillis(lockInformation), 10),
	).Int64()
	if err != nil {
		return err
	}
	if result == 0 {
		return storage_lock.ErrVersionMiss
	}
	return nil
}

// DeleteWithVersion 原子删除锁记录
// Lua 脚本保证"读版本 + 删除"是原子操作，不存在 Check-Then-Act 竞态
func (x *RedisStorage) DeleteWithVersion(ctx context.Context, lockId string, exceptedVersion storage.Version, lockInformation *storage.LockInformation) error {
	key := x.lockKey(lockId)
	result, err := x.client.Eval(ctx, deleteScript, []string{key, x.publishChannel(lockId)},
		strconv.FormatUint(uint64(exceptedVersion), 10),
	).Int64()
	if err != nil {
		return err
	}
	if result == 0 {
		return storage_lock.ErrVersionMiss
	}
	return nil
}

// Get 获取锁信息
func (x *RedisStorage) Get(ctx context.Context, lockId string) (string, error) {
	key := x.lockKey(lockId)
	result, err := x.client.HGet(ctx, key, "json").Result()
	if err != nil {
		if err == redis.Nil {
			return "", storage_lock.ErrLockNotFound
		}
		return "", err
	}
	return result, nil
}

// ttlMillis 把记录折算成 key 的 PEXPIRE 毫秒数；0 表示不设 TTL（墓碑、关闭开关）。
//
// 规则是"距这一次写入至少再活 RecordTTLGrace（默认 60s），且覆盖记录的完整租期"：
//
//	TTL = max(剩余租期, 0, grace) + 可选延长余量
//
// 为什么不是"剩余租期"：那样任何一次写入都会把记录的生命周期截到它自己的到期点，
// 到期那一刻别人的接管写在租约删除之后落库，记录已不存在，核心走 lockNotExists
// 把版本号写回 1，fencing 令牌回退；队列元素被认领后超过一个小租期没重写，
// 记录连同 payload 一起消失。按 grace 派生时，删除点 = 最后一次写入 + grace，
// 永远晚于记录自己声明的到期点，且对慢写入有足够窗口。
//
// 已过期的记录（剩余 <= 0、通常就是墓碑：LockCount==0 且到期点是释放时刻）返回 0，
// 由 Lua 里的 PERSIST 清掉 TTL，保证栅栏版本链不被服务端删除。
//
// 取"工具时间"（Lua 里的 redis.call('TIME')）而不是本机时间：同一批写入在
// 脚本里看到的时钟与 TTL 计算用的时钟必须同源，否则本机与 Redis 差一个负偏移时，
// 会给已经过期的记录重新设上很长的 TTL。
func (x *RedisStorage) ttlMillis(info *storage.LockInformation) int64 {
	if x.options.DisableRecordTTL || info == nil || info.LeaseExpireTime.IsZero() {
		return 0
	}
	now, err := x.toolTime(context.Background())
	if err != nil {
		now = time.Now()
	}
	remaining := info.LeaseExpireTime.Sub(now)
	if remaining <= 0 {
		return 0
	}
	grace := x.options.RecordTTLGrace
	if grace <= 0 {
		grace = DefaultRedisRecordTTLGrace
	}
	window := remaining
	if grace > window {
		window = grace
	}
	// 取整向上（进 1ms）：取整只能让删除更晚。
	ms := window.Milliseconds()
	if window%time.Millisecond != 0 {
		ms++
	}
	if ms < 1 {
		ms = 1
	}
	return ms
}

// toolTime 读取 Redis 服务端时钟（与 Lua 脚本里 redis.call('TIME') 同源）。
func (x *RedisStorage) toolTime(ctx context.Context) (time.Time, error) {
	return x.client.Time(ctx).Result()
}

// GetTime 获取 Redis 服务端时间
// 使用 Redis TIME 命令获取服务端时间，满足 CapabilityReliableTime
func (x *RedisStorage) GetTime(ctx context.Context) (time.Time, error) {
	return x.client.Time(ctx).Result()
}

// Close 关闭存储引擎
// 连接由 ConnectionManager 管理，Storage 只清空引用
func (x *RedisStorage) Close(ctx context.Context) error {
	x.client = nil
	return nil
}

// List 列出当前所有的锁信息
// 使用 SCAN 匹配 <KeyPrefix>:lock:* 模式 + HGETALL 收集
// 注意：SCAN 非原子快照，仅运维查看，不参与互斥性
func (x *RedisStorage) List(ctx context.Context) (iterator.Iterator[*storage.LockInformation], error) {
	pattern := x.options.KeyPrefix + ":lock:*"
	var keys []string
	var cursor uint64
	for {
		var batch []string
		var err error
		batch, cursor, err = x.client.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return nil, err
		}
		keys = append(keys, batch...)
		if cursor == 0 {
			break
		}
	}

	slice := make([]*storage.LockInformation, 0, len(keys))
	for _, key := range keys {
		vals, err := x.client.HGetAll(ctx, key).Result()
		if err != nil {
			// key 可能已被并发删除，跳过
			continue
		}
		jsonStr, ok := vals["json"]
		if !ok {
			continue
		}
		info := &storage.LockInformation{}
		if err := json.Unmarshal([]byte(jsonStr), info); err != nil {
			// 数据损坏，跳过
			continue
		}
		slice = append(slice, info)
	}
	return iterator.FromSlice(slice), nil
}

// Watch 监听指定锁的状态变更。
// 首选基于 Redis Pub/Sub 的轻量通知通道；失败时回退为 Keyevent 通知。
func (x *RedisStorage) Watch(ctx context.Context, lockId string) (<-chan *storage.LockInformation, error) {
	channel, err := x.tryWatchWithPublish(ctx, lockId)
	if err == nil {
		return channel, nil
	}

	channel, pubSubErr := x.tryWatchWithKeyevent(ctx, lockId)
	if pubSubErr == nil {
		return channel, nil
	}

	return nil, fmt.Errorf("redis watch: publish=%w, keyevent=%w", err, pubSubErr)
}

func (x *RedisStorage) tryWatchWithPublish(ctx context.Context, lockId string) (<-chan *storage.LockInformation, error) {
	pubsub := x.client.Subscribe(ctx, x.publishChannel(lockId))
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, err
	}

	channel := make(chan *storage.LockInformation, 1)
	go func() {
		defer close(channel)
		defer pubsub.Close()

		ch := pubsub.Channel()
		sent := false
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				if msg == nil {
					continue
				}
				info, parseErr := x.parseWatchPayload(msg.Payload)
				if parseErr != nil {
					continue
				}
				if !sent || info != nil {
					sent = true
					select {
					case <-ctx.Done():
						return
					case channel <- info:
					}
				}
			}
		}
	}()

	return channel, nil
}

func (x *RedisStorage) tryWatchWithKeyevent(ctx context.Context, lockId string) (<-chan *storage.LockInformation, error) {
	pubsub := x.client.Subscribe(ctx, x.keyeventChannel(lockId))
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, err
	}

	channel := make(chan *storage.LockInformation, 1)
	go func() {
		defer close(channel)
		defer pubsub.Close()

		ch := pubsub.Channel()
		lastInfo, _ := x.currentLockInformation(ctx, lockId)
		if lastInfo != nil {
			select {
			case <-ctx.Done():
				return
			case channel <- lastInfo:
			}
		}

		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				if msg == nil {
					continue
				}
				info, _ := x.currentLockInformation(ctx, lockId)
				select {
				case <-ctx.Done():
					return
				case channel <- info:
				}
			}
		}
	}()

	return channel, nil
}

func (x *RedisStorage) publishChannel(lockId string) string {
	return x.options.KeyPrefix + ":watch:" + lockId
}

// keyeventChannel 兜底路径监听的 keyspace-notification 事件频道。
// CAS 通过 Lua HSET 写入锁记录，对应的 Redis keyspace-notification 事件类型是
// hset，不是 set（此前订阅的是 set，与实际写入命令的事件名不匹配，永远收不到通知）。
func (x *RedisStorage) keyeventChannel(lockId string) string {
	db := 0
	if x.client != nil && x.client.Options() != nil {
		db = x.client.Options().DB
	}
	return fmt.Sprintf("__keyevent@%d__:hset", db)
}

func (x *RedisStorage) parseWatchPayload(payload string) (*storage.LockInformation, error) {
	if strings.TrimSpace(payload) == "" {
		return nil, nil
	}
	info := &storage.LockInformation{}
	if err := json.Unmarshal([]byte(payload), info); err != nil {
		return nil, err
	}
	return info, nil
}

func (x *RedisStorage) currentLockInformation(ctx context.Context, lockId string) (*storage.LockInformation, error) {
	raw, err := x.Get(ctx, lockId)
	if err != nil {
		// Watch 快照场景：锁不存在表示"当前没有锁"，返回 nil 而非错误。
		if errors.Is(err, storage_lock.ErrLockNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	info := &storage.LockInformation{}
	if err := json.Unmarshal([]byte(raw), info); err != nil {
		return nil, err
	}
	return info, nil
}

// ------------------------------------------------ ---------------------------------------------------------------------

// CompareAndSwapBatch 用单个 Lua 脚本实现多 key 条件写。
//
// Redis 没有事务性多 key CAS（MULTI/EXEC 只能保证命令不被打断，不能"全有全无"地
// 条件写），但一次 EVAL 是单线程独占执行的：脚本里先检查完所有 key 的前提，
// 再统一写入，中间没有任何其它客户端命令能插进来，因此语义等价于一次线性一致提交。
//
// 与 memory 实现保持一致的约定：
//   - 参数非法（空 LockID、nil Information、NewVersion=0、重复 LockID）在任何存储
//     访问之前返回 ErrInvalidOptions，一个 key 都不写。
//   - expected==0 时"必须不存在"，冲突返回 ErrLockAlreadyExists。
//   - expected>0 时"版本必须正好等于它"，不匹配返回 ErrVersionMiss。
//   - 空 ops 为空操作。
func (x *RedisStorage) CompareAndSwapBatch(ctx context.Context, ops []storage.CASOp) error {
	if len(ops) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(ops))
	keys := make([]string, 0, len(ops)*2)
	args := make([]interface{}, 0, len(ops)*4)
	for _, op := range ops {
		if op.LockID == "" || op.Information == nil || op.NewVersion == 0 {
			return storage_lock.ErrInvalidOptions
		}
		if _, dup := seen[op.LockID]; dup {
			return storage_lock.ErrInvalidOptions
		}
		seen[op.LockID] = struct{}{}
		keys = append(keys, x.lockKey(op.LockID), x.publishChannel(op.LockID))
		args = append(args,
			strconv.FormatUint(uint64(op.ExpectedVersion), 10),
			strconv.FormatUint(uint64(op.NewVersion), 10),
			op.Information.ToJsonString(),
			x.ttlMillis(op.Information),
		)
	}
	result, err := x.client.Eval(ctx, batchScript, keys, args...).Int64()
	if err != nil {
		return err
	}
	switch result {
	case 0:
		return nil
	case 1:
		return storage_lock.ErrLockAlreadyExists
	case 2:
		return storage_lock.ErrVersionMiss
	default:
		// 脚本只可能返回 0/1/2；其它值说明脚本与客户端不匹配，不能当成成功。
		return fmt.Errorf("redis batch script returned unexpected code %d", result)
	}
}

// ------------------------------------------------ ---------------------------------------------------------------------

// Health 实现 storage.HealthCheckable：一次 PING 往返，验证 Redis 服务端可达。
// 不读锁 key，避免把健康检查与具体租约状态耦合。
func (x *RedisStorage) Health(ctx context.Context) error {
	if x.client == nil {
		return fmt.Errorf("redis storage not initialized (client is nil), check Init")
	}
	return x.client.Ping(ctx).Err()
}
