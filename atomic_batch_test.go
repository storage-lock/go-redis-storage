package redis_storage

import (
	"context"
	"testing"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Redis 的 CompareAndSwapBatch 必须是单个 Lua 脚本：Redis 没有事务性多 key CAS，
// 只有"一次 EVAL 里检查全部前提再全部写入"才能满足全有全无。

func redisBatchStore(t *testing.T) *RedisStorage {
	t.Helper()
	ctx := context.Background()
	uri := testRedisClientURI(t)
	opts := NewRedisStorageOptionsWithURI(uri).SetKeyPrefix("atomic-batch-test")
	require.NoError(t, opts.Check())
	s, err := NewRedisStorage(ctx, opts)
	if err != nil {
		t.Skipf("redis not reachable: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func redisBatchInfo(id, owner string, version storage.Version) *storage.LockInformation {
	return &storage.LockInformation{LockId: id, OwnerId: owner, Version: version, LockCount: 1}
}

func TestRedisStorageDeclaresAtomicBatch(t *testing.T) {
	s := &RedisStorage{options: &RedisStorageOptions{KeyPrefix: "x"}}
	assert.True(t, storage.HasCapability(s, storage.CapabilityAtomicBatch))
	var _ storage.AtomicBatchStorage = (*RedisStorage)(nil)
}

// TestRedisCompareAndSwapBatchRejectsBadOps 参数非法时一个 key 都不写。
func TestRedisCompareAndSwapBatchRejectsBadOps(t *testing.T) {
	ctx := context.Background()
	store := redisBatchStore(t)

	assert.ErrorIs(t, store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "", NewVersion: 1, Information: redisBatchInfo("", "o", 1)},
	}), storage_lock.ErrInvalidOptions)
	assert.ErrorIs(t, store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "a", NewVersion: 1},
	}), storage_lock.ErrInvalidOptions)
	assert.ErrorIs(t, store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "a", NewVersion: 0, Information: redisBatchInfo("a", "o", 0)},
	}), storage_lock.ErrInvalidOptions)
	assert.ErrorIs(t, store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "a", NewVersion: 1, Information: redisBatchInfo("a", "o", 1)},
		{LockID: "a", NewVersion: 2, Information: redisBatchInfo("a", "o", 2)},
	}), storage_lock.ErrInvalidOptions)

	require.NoError(t, store.CompareAndSwapBatch(ctx, nil))
}

// TestRedisCompareAndSwapBatchAllOrNothing 任一 key 冲突则整批不生效。
func TestRedisCompareAndSwapBatchAllOrNothing(t *testing.T) {
	ctx := context.Background()
	store := redisBatchStore(t)
	ids := []string{"rbatch-a", "rbatch-b"}
	cleanup := func() {
		for _, id := range ids {
			_ = store.client.Del(ctx, store.lockKey(id)).Err()
		}
	}
	cleanup()
	t.Cleanup(cleanup)

	require.NoError(t, store.CreateWithVersion(ctx, "rbatch-b", 3, redisBatchInfo("rbatch-b", "other", 3)))

	err := store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "rbatch-a", NewVersion: 1, Information: redisBatchInfo("rbatch-a", "me", 1)},
		{LockID: "rbatch-b", ExpectedVersion: 9, NewVersion: 4, Information: redisBatchInfo("rbatch-b", "me", 4)},
	})
	require.ErrorIs(t, err, storage_lock.ErrVersionMiss)
	_, err = store.Get(ctx, "rbatch-a")
	require.ErrorIs(t, err, storage_lock.ErrLockNotFound, "failed batch created rbatch-a")
	raw, err := store.Get(ctx, "rbatch-b")
	require.NoError(t, err)
	require.Equal(t, redisBatchInfo("rbatch-b", "other", 3).ToJsonString(), raw)

	require.NoError(t, store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "rbatch-a", NewVersion: 1, Information: redisBatchInfo("rbatch-a", "me", 1)},
		{LockID: "rbatch-b", ExpectedVersion: 3, NewVersion: 4, Information: redisBatchInfo("rbatch-b", "me", 4)},
	}))
	raw, err = store.Get(ctx, "rbatch-a")
	require.NoError(t, err)
	require.Equal(t, redisBatchInfo("rbatch-a", "me", 1).ToJsonString(), raw)
	raw, err = store.Get(ctx, "rbatch-b")
	require.NoError(t, err)
	require.Equal(t, redisBatchInfo("rbatch-b", "me", 4).ToJsonString(), raw)

	// ExpectedVersion=0 = 必须不存在；已存在时整批失败。
	err = store.CompareAndSwapBatch(ctx, []storage.CASOp{
		{LockID: "rbatch-a", ExpectedVersion: 0, NewVersion: 2, Information: redisBatchInfo("rbatch-a", "x", 2)},
	})
	require.Error(t, err)
	raw, err = store.Get(ctx, "rbatch-a")
	require.NoError(t, err)
	require.Equal(t, redisBatchInfo("rbatch-a", "me", 1).ToJsonString(), raw)
}

// TestRedisMultiLockAllOrNothing 核心 MultiLock 在真实 Redis 上的全有全无。
func TestRedisMultiLockAllOrNothing(t *testing.T) {
	ctx := context.Background()
	store := redisBatchStore(t)
	ids := []string{"rml-a", "rml-b"}
	cleanup := func() {
		for _, id := range ids {
			_ = store.client.Del(ctx, store.lockKey(id)).Err()
		}
	}
	cleanup()
	t.Cleanup(cleanup)

	first, err := storage_lock.NewStorageLock(store, "rml-b")
	require.NoError(t, err)
	require.NoError(t, first.Lock(ctx, "other"))
	defer func() { _ = first.UnLock(context.Background(), "other") }()

	left, err := storage_lock.NewStorageLock(store, "rml-a")
	require.NoError(t, err)
	right, err := storage_lock.NewStorageLock(store, "rml-b")
	require.NoError(t, err)
	multi, err := storage_lock.NewMultiLock("me", right, left)
	require.NoError(t, err)

	require.ErrorIs(t, multi.Lock(ctx), storage_lock.ErrLockBusy)
	_, err = store.Get(ctx, "rml-a")
	require.ErrorIs(t, err, storage_lock.ErrLockNotFound)

	require.NoError(t, first.UnLock(ctx, "other"))
	require.NoError(t, multi.Lock(ctx))
	require.Equal(t, 2, multi.HeldCount())
	sibling, err := storage_lock.NewStorageLock(store, "rml-a")
	require.NoError(t, err)
	require.ErrorIs(t, sibling.TryLock(ctx, "third"), storage_lock.ErrLockBusy)
	require.NoError(t, multi.UnLock(ctx))
	require.NoError(t, sibling.TryLock(ctx, "third"))
}

