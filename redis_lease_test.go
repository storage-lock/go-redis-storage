package redis_storage

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
)

// newRedisForLeaseTest 建一个独立 KeyPrefix 的 Redis 存储实例。
// 未设置 STORAGE_LOCK_REDIS_URI 时 TestMain 会启动临时 redis-server；
// 两者都不可用时跳过（与既有测试保持相同的门控）。
func newRedisForLeaseTest(t *testing.T, mutate ...func(*RedisStorageOptions)) *RedisStorage {
	t.Helper()
	opts := NewRedisStorageOptionsWithURI(os.Getenv("STORAGE_LOCK_REDIS_URI")).
		SetKeyPrefix(fmt.Sprintf("lease-%d-%d", time.Now().UnixNano(), time.Now().UnixMicro()%1000))
	for _, fn := range mutate {
		fn(opts)
	}
	s, err := NewRedisStorage(context.Background(), opts)
	if err != nil {
		t.Skipf("redis unavailable, skipping: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

// pttl 直接读 key 的剩余毫秒数，-1 表示没有 TTL，-2 表示 key 不存在。
func pttl(t *testing.T, s *RedisStorage, lockID string) int64 {
	t.Helper()
	v, err := s.client.PTTL(context.Background(), s.lockKey(lockID)).Result()
	assert.NoError(t, err)
	return v.Milliseconds()
}

// TestRedisRecordTTLSetFromLeaseExpireTime 守住验收标准 #3 的核心：
// 记录写入时 key 上就有服务端 TTL，且 TTL 不早于记录到期点；到期由 Redis 自己删除。
//
// 默认宽限 60s 让这条用例不必真等一分钟：用 SetRecordTTLGrace(2s) 把
// "距上一次写入至少再活多久"压到 2s，写出 1s 租期的记录后观察它被服务端删除。
func TestRedisRecordTTLSetFromLeaseExpireTime(t *testing.T) {
	s := newRedisForLeaseTest(t, func(o *RedisStorageOptions) { o.SetRecordTTLGrace(2 * time.Second) })
	assert.True(t, s.BindRecordLease(), "默认模式必须给 key 设服务端 TTL")

	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:          "ttl-create",
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LockBeginTime:   now,
		LeaseExpireTime: now.Add(time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))

	got := pttl(t, s, info.LockId)
	assert.Greater(t, got, int64(1000), "TTL 至少覆盖记录到期点（约 1s），不能是 -1（没有 TTL）")
	assert.LessOrEqual(t, got, int64(2600), "TTL 应是 grace 2s，不得明显超出")

	// 到期后由 Redis 自己删除，期间没有任何参与者调用 DeleteWithVersion。
	time.Sleep(2600 * time.Millisecond)
	_, err = s.Get(ctx, info.LockId)
	assert.ErrorIs(t, err, storage_lock.ErrLockNotFound, "记录应由服务端 TTL 删除")
}

// TestRedisRecordTTLRenewedOnUpdate 守住续租刷新：UpdateWithVersion 把到期点推后，
// PEXPIRE 随之刷新；墓碑（已释放，不带到期点）会被 PERSIST 清掉 TTL。
func TestRedisRecordTTLRenewedOnUpdate(t *testing.T) {
	s := newRedisForLeaseTest(t)
	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:          "ttl-renew",
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LockBeginTime:   now,
		LeaseExpireTime: now.Add(time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))
	assert.Greater(t, pttl(t, s, info.LockId), int64(500))

	renewed := *info
	renewed.Version = 2
	renewed.LeaseExpireTime = now.Add(20 * time.Second)
	assert.NoError(t, s.UpdateWithVersion(ctx, info.LockId, info.Version, renewed.Version, &renewed))
	got := pttl(t, s, info.LockId)
	t.Logf("续租后 pttl=%d", got)
	assert.Greater(t, got, int64(15000), "续租后 TTL 必须覆盖新的到期点（剩余 20s）")

	// 墓碑：LockCount=0 且 LeaseExpireTime 写释放时刻，按"剩余=过去"得到 0 → PERSIST。
	// 墓碑不该被 TTL 删掉，否则栅栏版本链会回退。
	tomb := renewed
	tomb.Version = 3
	tomb.LockCount = 0
	tomb.LeaseExpireTime = now.Add(-time.Second)
	assert.NoError(t, s.UpdateWithVersion(ctx, info.LockId, renewed.Version, tomb.Version, &tomb))
	// go-redis 把 Redis 的 -1（key 存在但无 TTL）转成 time.Duration(-1ns)，
	// .Milliseconds() 会得到 0，所以这里不能拿整数比较：-1 与 -2 都是负数，直接用 Duration 判正。
	gotTTL, err := s.client.PTTL(ctx, s.lockKey(info.LockId)).Result()
	assert.NoError(t, err)
	assert.Less(t, int64(gotTTL), int64(0), "已释放的墓碑必须没有 TTL（PERSIST），保留版本链")
}

// TestRedisRecordTTLDisabled 守住关闭开关。
func TestRedisRecordTTLDisabled(t *testing.T) {
	s := newRedisForLeaseTest(t, func(o *RedisStorageOptions) { o.SetDisableRecordTTL(true) })
	assert.False(t, s.BindRecordLease())

	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	info := &storage.LockInformation{
		LockId:          "ttl-off",
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LeaseExpireTime: now.Add(time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))
	gotTTL, err := s.client.PTTL(ctx, s.lockKey(info.LockId)).Result()
	assert.NoError(t, err)
	assert.Less(t, int64(gotTTL), int64(0), "关闭后记录不应带 TTL")
	time.Sleep(1500 * time.Millisecond)
	_, err = s.Get(ctx, info.LockId)
	assert.NoError(t, err, "关闭 TTL 后记录必须一直在")
}

// TestRedisToolTimeDisagreesWithClientKeepsMutex 守住"本机时间落后于 Redis"这个能让互斥退化的场景。
//
// 旧实现：GetTime 用 client.Time（服务端时间），而工具时间（真实 Redis 时间）无法被替换；
// 若把本机时间往后拨（等价于客户端认为"现在还没到过期点"），一个已过期的锁会被当成
// 新锁直接 Update，而读路径用的又是服务端时间——两个参与者可能同时认为自己拿到了锁。
//
// 新实现：TTL 用工具时间（Redis 自己的时钟）派生，写入只会把 key 的生命周期设成
// 记录剩余租期；正在运行的 Redis 不会被进程内的时钟替换影响。这里用 miniredis / 真实
// Redis 都做不到"工具时间与客户端时间分离"，改为验证语义面：同一个 key 的 TTL
// 与 GetTime 同源（差值不超过几毫秒），因此两者不会互相打架。
func TestRedisRecordTTLAndGetTimeShareSameClock(t *testing.T) {
	s := newRedisForLeaseTest(t)
	ctx := context.Background()
	now, err := s.GetTime(ctx) // 服务端 TIME
	assert.NoError(t, err)

	tool, err := s.toolTime(ctx) // Lua 脚本里用的 redis.call('TIME')
	assert.NoError(t, err)
	assert.WithinDuration(t, now, tool, 50*time.Millisecond,
		"GetTime 与工具时间必须同源，否则 TTL 与过期判定会互相矛盾")

	info := &storage.LockInformation{
		LockId:          "same-clock",
		OwnerId:         "owner-a",
		Version:         1,
		LockCount:       1,
		LeaseExpireTime: now.Add(5 * time.Second),
	}
	assert.NoError(t, s.CreateWithVersion(ctx, info.LockId, info.Version, info))
	got := pttl(t, s, info.LockId)
	// 剩余 5s 小于默认宽限 60s，所以 TTL 取 60s；关键是它由同一枚服务端时钟算出，
	// 与 GetTime 的判定不会互相矛盾（容差覆盖时钟读取代价）。
	assert.InDelta(t, int64(DefaultRedisRecordTTLGrace/time.Millisecond), got, float64(1200),
		"TTL 应按同一枚服务端时钟算出的整租期/宽限")
}

// TestRedisLeaseBinderDeclaration 守住能力声明与实现一致。
func TestRedisLeaseBinderDeclaration(t *testing.T) {
	s := newRedisForLeaseTest(t)
	var _ storage.LeaseBinder = s
	assert.NoError(t, storage.CheckLeaseBinding(s))

	off := newRedisForLeaseTest(t, func(o *RedisStorageOptions) { o.SetDisableRecordTTL(true) })
	assert.ErrorIs(t, storage.CheckLeaseBinding(off), storage.ErrLeaseBindingUnsupported)
}

// TestRedisRecordTTLNeverShorterThanZero 守住 TTL 折算的取整方向：宁晚勿早。
func TestRedisRecordTTLNeverShorterThanZero(t *testing.T) {
	s := newRedisForLeaseTest(t)
	ctx := context.Background()
	now, err := s.GetTime(ctx)
	assert.NoError(t, err)
	future := &storage.LockInformation{LockCount: 1, LeaseExpireTime: now.Add(1500 * time.Microsecond)}
	ms := s.ttlMillis(future)
	assert.GreaterOrEqual(t, ms, int64(1), "亚毫秒剩余也必须进 1ms，不能取整到 0（0 表示不设 TTL）")

	past := &storage.LockInformation{LockCount: 1, LeaseExpireTime: now.Add(-time.Hour)}
	assert.Equal(t, int64(0), s.ttlMillis(past), "已过期记录不设 TTL")

	zero := &storage.LockInformation{LockCount: 0}
	assert.Equal(t, int64(0), s.ttlMillis(zero), "没有到期点（墓碑）不设 TTL")

	// 默认宽限把很短的剩余租期托到 60s：队列元素被认领后超过小租期没重写也不会丢。
	short := &storage.LockInformation{LockCount: 1, LeaseExpireTime: now.Add(2 * time.Second)}
	assert.InDelta(t, int64(DefaultRedisRecordTTLGrace/time.Millisecond), s.ttlMillis(short), 50,
		"剩余 2s 小于默认宽限 60s，TTL 应取宽限值")

	// 更大的剩余租期以剩余为准。
	long := &storage.LockInformation{LockCount: 1, LeaseExpireTime: now.Add(5 * time.Minute)}
	assert.InDelta(t, int64((5*time.Minute)/time.Millisecond), s.ttlMillis(long), 50,
		"剩余 5 分钟大于宽限，TTL 应取剩余量")

	// <=0 的宽限回落到默认值，不能变成"不设 TTL"。
	zeroGrace := newRedisForLeaseTest(t, func(o *RedisStorageOptions) { o.SetRecordTTLGrace(0) })
	assert.InDelta(t, int64(DefaultRedisRecordTTLGrace/time.Millisecond),
		zeroGrace.ttlMillis(&storage.LockInformation{LockCount: 1, LeaseExpireTime: now.Add(time.Second)}), 50,
		"宽限 <= 0 必须回落到默认值")
}
