package redis_storage

import (
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/storage-lock/go-storage"
)

// RedisStorageOptions Redis 的存储选项
type RedisStorageOptions struct {

	// 获取连接
	ConnectionManager storage.ConnectionManager[*redis.Client]

	// KeyPrefix Redis 中 key 的前缀，用于隔离不同的锁实例
	// 实际的 key 格式为：<KeyPrefix>:lock:<lockId>
	KeyPrefix string

	// DisableRecordTTL 关闭"按记录租期给 key 设 TTL"的行为。
	// 默认开启：每次写入/续租时给 key 设 PEXPIRE，到期由 Redis 自己删除，
	// 其它参与者不必依赖自己的壁钟判断它是否失效。
	//
	// 关闭后恢复旧行为：记录一直在，只能由客户端时间戳判断过期并靠 Sweep 清理。
	// 需要长期保留墓碑或依赖 Redis 快照/主从同步完整回放的部署可以关掉它。
	DisableRecordTTL bool

	// RecordTTLGrace 是 TTL 相对"整租期"的额外宽限，默认 60s。
	//
	// TTL 的算法是 max(剩余租期, 记录租期长度, RecordTTLGrace)：
	// "距上一次写入至少再活一个完整租期"——任何一次写入都会刷新这条 TTL，
	// 所以删除点永远晚于记录声明的到期点，也不会把仍被处理的记录（队列元素、
	// 正在续租的锁）提前抹掉。
	//
	// 为什么默认给 60s 而不是 0：Redis 里的记录不带 LockBeginTime，无法知道
	// 这次租期有多长；1~3 秒的小租期若不留余量，队列元素被认领后只要超过一个
	// 小租期没重写就会连同 payload 一起消失。60s 让"崩溃兜底"对常见小租期仍然
	// 有效，同时给慢写入留足窗口；调小它会让兜底删除更及时，但更容易误删慢记录。
	RecordTTLGrace time.Duration
}

func NewRedisStorageOptions() *RedisStorageOptions {
	return &RedisStorageOptions{
		KeyPrefix:      storage.DefaultStorageTableName,
		RecordTTLGrace: DefaultRedisRecordTTLGrace,
	}
}

func NewRedisStorageOptionsWithURI(uri string) *RedisStorageOptions {
	return NewRedisStorageOptions().SetConnectionManager(NewRedisConnectionManagerFromURI(uri))
}

// SetDisableRecordTTL 关闭/开启按记录租期设置 key TTL 的行为。
func (x *RedisStorageOptions) SetDisableRecordTTL(disable bool) *RedisStorageOptions {
	x.DisableRecordTTL = disable
	return x
}

// SetRecordTTLGrace 设置 TTL 在"整租期"之外的最小余量（<=0 时回落到默认值）。
func (x *RedisStorageOptions) SetRecordTTLGrace(grace time.Duration) *RedisStorageOptions {
	x.RecordTTLGrace = grace
	return x
}

func (x *RedisStorageOptions) SetKeyPrefix(keyPrefix string) *RedisStorageOptions {
	x.KeyPrefix = keyPrefix
	return x
}

func (x *RedisStorageOptions) SetConnectionManager(connectionManager storage.ConnectionManager[*redis.Client]) *RedisStorageOptions {
	x.ConnectionManager = connectionManager
	return x
}

func (x *RedisStorageOptions) Check() error {
	if x.KeyPrefix == "" {
		return ErrKeyPrefixEmpty
	}
	if x.ConnectionManager == nil {
		return ErrConnectionManagerNil
	}
	return nil
}
