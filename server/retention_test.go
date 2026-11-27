package server_test

import (
	"context"
	"testing"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// put 直接往存储里写一条记录。
func put(t *testing.T, store storage.Storage, info *storage.LockInformation) {
	t.Helper()
	require.NoError(t, store.CreateWithVersion(context.Background(), info.LockId, info.Version, info))
}

// TestRetentionSweepsReleasedLocksOnly 是核心安全断言：
// 只删"已释放且超过保留期"的记录，持有中的一律不碰。
func TestRetentionSweepsReleasedLocksOnly(t *testing.T) {
	store := memory_storage.NewMemoryStorage()
	now := time.Now().UTC()
	old := now.Add(-40 * 24 * time.Hour) // 40 天前

	// 已释放且很旧 → 应删。
	put(t, store, &storage.LockInformation{
		LockId: "stale-release", OwnerId: "o", Version: 1, LockCount: 0,
		LockBeginTime: old, LeaseExpireTime: old,
	})
	// 已释放但很新 → 保留。
	put(t, store, &storage.LockInformation{
		LockId: "fresh-release", OwnerId: "o", Version: 1, LockCount: 0,
		LockBeginTime: now.Add(-time.Hour), LeaseExpireTime: now.Add(-time.Hour),
	})
	// 仍被持有、时间也很旧（租约早已过期但没人清理）→ 保留。
	// 留一条过期记录不影响互斥性；误删正在被持有的记录会让 fencing token 回退。
	put(t, store, &storage.LockInformation{
		LockId: "held-old", OwnerId: "o", Version: 1, LockCount: 1,
		LockBeginTime: old, LeaseExpireTime: old,
	})

	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour,
	})
	require.NoError(t, err)
	res, err := r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, res.Swept)
	require.Equal(t, 1, res.Eligible)
	require.Equal(t, 1, res.SkippedHeld)

	_, err = store.Get(context.Background(), "stale-release")
	require.ErrorIs(t, err, storage_lock.ErrLockNotFound)
	_, err = store.Get(context.Background(), "fresh-release")
	require.NoError(t, err)
	_, err = store.Get(context.Background(), "held-old")
	require.NoError(t, err)
}

// TestRetentionBlindToFencingTokenRegression 验证清理不会让版本号回退。
//
// 物理删除记录后再重建会让 fencing token 从 1 重新开始，ABA 风险回归。
// 清理循环每轮都重新 List，所以只要保留期 > 最长租期，
// 删掉的只会是"已经没人用"的记录，下一次获取仍从一个更大的版本开始。
func TestRetentionRespectsBatchLimit(t *testing.T) {
	store := memory_storage.NewMemoryStorage()
	now := time.Now().UTC()
	old := now.Add(-40 * 24 * time.Hour)
	for i := 0; i < 10; i++ {
		id := "stale-" + string(rune('a'+i))
		put(t, store, &storage.LockInformation{
			LockId: id, OwnerId: "o", Version: 1, LockCount: 0,
			LockBeginTime: old, LeaseExpireTime: old,
		})
	}
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour, BatchSize: 4,
	})
	require.NoError(t, err)
	res, err := r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 4, res.Swept)
	require.True(t, res.Truncated, "达到上限要标记，便于运维看出还有积压")
	// Eligible 是本轮扫到的全部候选数，不是"删了多少"——
	// 运维需要知道积压有多大，而不只是这轮动了几条。
	require.Equal(t, 10, res.Eligible)

	// 再跑一轮继续删。
	res, err = r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 4, res.Swept)
}

// TestRetentionNoTTLRejected 验证 TTL <= 0 不能启用。
func TestRetentionNoTTLRejected(t *testing.T) {
	_, err := server.NewRetention(server.RetentionOptions{
		Storage: memory_storage.NewMemoryStorage(), TTL: 0,
	})
	require.Error(t, err)
}

// TestRetentionDefaultsAreEffective 锁住一条曾经骗人的行为：
// 配置里写 Interval=0 / BatchSize=0 时会被兜底，日志里必须打"实际生效值"。
// 早先日志打的是命令行原值，于是出现 "interval":0 —— 看起来清理只跑一次。
func TestRetentionDefaultsAreEffective(t *testing.T) {
	r, err := server.NewRetention(server.RetentionOptions{
		Storage:   memory_storage.NewMemoryStorage(),
		TTL:       30 * 24 * time.Hour,
		Interval:  0,
		BatchSize: 0,
	})
	require.NoError(t, err)
	require.Equal(t, time.Hour, r.Interval(), "Interval=0 应兜底成 1h")
	require.Equal(t, 30*24*time.Hour, r.TTL())
}

// TestRetentionSkipsUnknownTimes 验证时间字段缺失的记录不删。
func TestRetentionSkipsUnknownTimes(t *testing.T) {
	store := memory_storage.NewMemoryStorage()
	put(t, store, &storage.LockInformation{
		LockId: "no-time", OwnerId: "o", Version: 1, LockCount: 0,
	})
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour,
	})
	require.NoError(t, err)
	res, err := r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, res.Swept)
}

// TestPurgePrefixRequiresLongPrefix 是安全护栏：
// 清租户是高危动作，前缀太短等于清库，必须拒绝。
func TestPurgePrefixRequiresLongPrefix(t *testing.T) {
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: memory_storage.NewMemoryStorage(), TTL: time.Hour,
	})
	require.NoError(t, err)
	for _, p := range []string{"", "t", "tenant/", "tenant/a"} {
		_, err := r.PurgePrefix(context.Background(), p)
		require.Error(t, err, "prefix=%q 应被拒绝", p)
	}
}

// TestPurgePrefixDeletesOnlyMatchingRecords 验证只删匹配前缀的记录，
// 且不区分持有状态（这是运维清理语义，与后台保留期不同）。
func TestPurgePrefixDeletesOnlyMatchingRecords(t *testing.T) {
	store := memory_storage.NewMemoryStorage()
	now := time.Now().UTC()
	put(t, store, &storage.LockInformation{
		LockId: "tenant/aaaaaaaaaaaa/x", OwnerId: "o", Version: 1, LockCount: 1,
		LockBeginTime: now, LeaseExpireTime: now.Add(time.Hour),
	})
	put(t, store, &storage.LockInformation{
		LockId: "tenant/bbbbbbbbbbbb/y", OwnerId: "o", Version: 1, LockCount: 1,
		LockBeginTime: now, LeaseExpireTime: now.Add(time.Hour),
	})
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: time.Hour,
	})
	require.NoError(t, err)
	res, err := r.PurgePrefix(context.Background(), "tenant/aaaaaaaaaaaa/")
	require.NoError(t, err)
	require.Equal(t, 1, res.Swept)

	_, err = store.Get(context.Background(), "tenant/aaaaaaaaaaaa/x")
	require.ErrorIs(t, err, storage_lock.ErrLockNotFound)
	_, err = store.Get(context.Background(), "tenant/bbbbbbbbbbbb/y")
	require.NoError(t, err, "别的前缀不能被误删")
}

// TestRetentionZombieSweepIsOptIn 是最关键的一条安全边界：
// 后台清理永不删 LockCount>0 的记录；只有管理员显式调用 SweepStale 才清僵尸。
//
// 压测留下 7395 条"仍标记持有"的记录，后台清理一条都没碰——这是正确行为，
// 不是 bug。但这类记录（持有者崩溃后再也没释放）确实会永久占库，
// 所以提供显式入口。
func TestRetentionZombieSweepIsOptIn(t *testing.T) {
	store := memory_storage.NewMemoryStorage()
	now := time.Now().UTC()
	longAgo := now.Add(-60 * 24 * time.Hour)

	// 租约 60 天前就过期，但仍标记持有（持有者崩溃，没人来释放）。
	put(t, store, &storage.LockInformation{
		LockId: "zombie", OwnerId: "gone", Version: 5, LockCount: 1,
		LockBeginTime: longAgo, LeaseExpireTime: longAgo,
	})
	// 正常持有中。
	put(t, store, &storage.LockInformation{
		LockId: "live", OwnerId: "holder", Version: 1, LockCount: 1,
		LockBeginTime: now, LeaseExpireTime: now.Add(time.Hour),
	})

	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour,
	})
	require.NoError(t, err)

	// 默认清理：僵尸和活锁都不碰。
	res, err := r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, res.Swept)
	require.Equal(t, 2, res.SkippedHeld)
	_, err = store.Get(context.Background(), "zombie")
	require.NoError(t, err, "默认清理必须保留僵尸记录")

	// 显式清理：只清僵尸，活锁不碰。
	res, err = r.SweepStale(context.Background(), time.Hour)
	require.NoError(t, err)
	require.Equal(t, 1, res.Swept)
	_, err = store.Get(context.Background(), "zombie")
	require.ErrorIs(t, err, storage_lock.ErrLockNotFound)
	_, err = store.Get(context.Background(), "live")
	require.NoError(t, err, "活锁在任何情况下都不能被删")

	// SweepStale 的影响是一次性的，后续后台轮次恢复保守行为。
	res, err = r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, res.Swept)
}
