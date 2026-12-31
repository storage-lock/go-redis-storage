package redis_storage

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Health 是 v0.4.0 新接线的能力（P1-4）：一次 PING 往返。
func TestRedisStorage_Health(t *testing.T) {
	uri := os.Getenv("STORAGE_LOCK_REDIS_URI")
	if uri == "" {
		t.Skip("STORAGE_LOCK_REDIS_URI 未设置，跳过真实 Redis 健康检查")
	}
	s, err := NewRedisStorage(context.Background(), NewRedisStorageOptionsWithURI(uri).SetKeyPrefix("health-test"))
	if err != nil {
		t.Fatalf("创建 redis storage 失败: %v", err)
	}
	if err := s.Health(context.Background()); err != nil {
		t.Fatalf("Redis 可达时 Health 应返回 nil，实际 %v", err)
	}

	// 关掉底层客户端后必须翻成错误：Health 走真实 PING，不是返回缓存常量。
	if err := s.client.Close(); err != nil {
		t.Fatalf("关闭客户端失败: %v", err)
	}
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("客户端已关闭时 Health 应返回错误")
	}
}

func TestRedisStorage_Health_ClientNil(t *testing.T) {
	// 未经 Init（client 为 nil）时必须给出明确错误而不是 nil 解引用 panic。
	s := &RedisStorage{options: NewRedisStorageOptions()}
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("client 为 nil 时 Health 应返回错误")
	} else if !strings.Contains(err.Error(), "redis") {
		t.Fatalf("错误信息应指明 redis 层，实际 %q", err.Error())
	}
}

func TestRedisStorage_Health_Unreachable(t *testing.T) {
	// 指向死端点的客户端：PING 必然失败（除非本机 1 号端口恰好有服务，故只在明确不可达时才判定）。
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 200 * time.Millisecond})
	defer client.Close()
	s := &RedisStorage{options: NewRedisStorageOptions(), client: client}
	if err := s.Health(context.Background()); err == nil {
		t.Fatal("不可达端点的 Health 应返回错误")
	}
}
