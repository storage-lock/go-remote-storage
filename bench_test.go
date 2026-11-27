package remote_storage_test

// 性能对比：remote-storage（HTTP 一跳）与直连 SQLite 的差距。
//
// 目的不是"证明远程更好"——它必然更慢。目的是量化这个差距，
// 从而回答一个设计问题：作为 Agent 协作的默认云端存储，这个开销能不能接受。
//
// 测三个层面：
//  1. 单次 CAS 的延迟（Get / UpdateWithVersion）
//  2. 完整加锁/解锁周期
//  3. 并发吞吐（互不相关锁）

import (
	"context"
	"fmt"
	"path/filepath"
	"io"
	"log/slog"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	sqlite3_storage "github.com/storage-lock/go-sqlite3-storage"
	"github.com/storage-lock/go-remote-storage/client"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

func benchSQLite(tb testing.TB) storage.Storage {
	tb.Helper()
	cm, err := sqlite3_storage.NewSqlite3ConnectionManager(
		filepath.Join(tb.TempDir(), "bench.db") +
			"?_journal_mode=WAL&_busy_timeout=5000&_synchronous=FULL&_txlock=immediate")
	require.NoError(tb, err)
	opts := sqlite3_storage.NewSqlite3StorageOptions()
	opts.TableName = "remote_locks"
	opts.ConnectionManager = cm
	s, err := sqlite3_storage.NewSqlite3Storage(context.Background(), opts)
	require.NoError(tb, err)
	return s
}

// BenchmarkGetLatency 测单次读取的往返开销。
func BenchmarkGetLatency(b *testing.B) {
	ctx := context.Background()
	for _, sc := range []struct {
		name string
		make func(testing.TB) storage.Storage
	}{
		{"direct-sqlite", benchSQLite},
		{"remote-http", func(tb testing.TB) storage.Storage { return remoteBenchStore(tb) }},
	} {
		s := sc.make(b)
		info := &storage.LockInformation{LockId: "lat", OwnerId: "o", Version: 1, LockCount: 1}
		require.NoError(b, s.CreateWithVersion(ctx, "lat", 1, info))
		b.Run(sc.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := s.Get(ctx, "lat"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCASLatency 测单次条件更新（CAS）的往返开销。
// 每次用新的 lock id，避免版本号在并行时错位。
func BenchmarkCASLatency(b *testing.B) {
	ctx := context.Background()
	for _, sc := range []struct {
		name string
		make func(testing.TB) storage.Storage
	}{
		{"direct-sqlite", benchSQLite},
		{"remote-http", func(tb testing.TB) storage.Storage { return remoteBenchStore(tb) }},
	} {
		s := sc.make(b)
		var seq int64
		b.Run(sc.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				// 基准循环可能被重复执行多轮，id 必须全局唯一。
				id := fmt.Sprintf("cas-%d", atomic.AddInt64(&seq, 1))
				info := &storage.LockInformation{LockId: id, OwnerId: "o", Version: 1, LockCount: 1}
				if err := s.CreateWithVersion(ctx, id, 1, info); err != nil {
					b.Fatal(err)
				}
				next := &storage.LockInformation{LockId: id, OwnerId: "o", Version: 2, LockCount: 1}
				if err := s.UpdateWithVersion(ctx, id, 1, 2, next); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkLockCycle 测完整的加锁-解锁周期。
func BenchmarkLockCycle(b *testing.B) {
	ctx := context.Background()
	b.Run("direct-sqlite", func(b *testing.B) {
		s := benchSQLite(b)
		lock, err := storage_lock.NewStorageLock(s, "cycle")
		require.NoError(b, err)
		for i := 0; i < b.N; i++ {
			require.NoError(b, lock.Lock(ctx, "o"))
			require.NoError(b, lock.UnLock(ctx, "o"))
		}
	})
	b.Run("remote-http", func(b *testing.B) {
		s := remoteBenchStore(b)
		lock, err := storage_lock.NewStorageLockWithOptions(s, client.RecommendedOptions("cycle"))
		require.NoError(b, err)
		for i := 0; i < b.N; i++ {
			require.NoError(b, lock.Lock(ctx, "o"))
			require.NoError(b, lock.UnLock(ctx, "o"))
		}
	})
}

// BenchmarkParallelDistinctLocks 测互不相关锁的并发吞吐。
func BenchmarkParallelDistinctLocks(b *testing.B) {
	ctx := context.Background()
	for _, storeName := range []string{"direct-sqlite", "remote-http"} {
		storeName := storeName
		b.Run(storeName, func(b *testing.B) {
			var s storage.Storage
			if storeName == "direct-sqlite" {
				s = benchSQLite(b)
			} else {
				s = remoteBenchStore(b)
			}
			b.SetParallelism(8)
			var counter int64
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					n := atomic.AddInt64(&counter, 1)
					id := fmt.Sprintf("p-%d", n)
					lock, err := storage_lock.NewStorageLockWithOptions(
						s, client.RecommendedOptions(id))
					if err != nil {
						b.Error(err)
						return
					}
					if err := lock.Lock(ctx, "o"); err != nil {
						b.Error(err)
						return
					}
					_ = lock.UnLock(ctx, "o")
				}
			})
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "locks/s")
		})
	}
}

// TestLatencyBudget 断言远程一跳的开销在可接受范围，并打印实际值。
//
// 阈值取 5ms：这是"单次锁操作"的预算，Agent 每次协调动作都在人可接受的
// 交互尺度内（几十毫秒级），而 5ms 给了足够的余量。
func TestLatencyBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("skip in -short")
	}
	ctx := context.Background()
	direct := benchSQLite(t)
	remote := remoteBenchStore(t)

	measure := func(t *testing.T, s storage.Storage) time.Duration {
		info := &storage.LockInformation{LockId: "budget", OwnerId: "o", Version: 1, LockCount: 1}
		require.NoError(t, s.CreateWithVersion(ctx, "budget", 1, info))
		const n = 200
		var total time.Duration
		for i := 0; i < n; i++ {
			start := time.Now()
			if _, err := s.Get(ctx, "budget"); err != nil {
				t.Fatal(err)
			}
			next := &storage.LockInformation{LockId: "budget", OwnerId: "o",
				Version: storage.Version(i + 2), LockCount: 1}
			if err := s.UpdateWithVersion(ctx, "budget", storage.Version(i+1), storage.Version(i+2), next); err != nil {
				t.Fatal(err)
			}
			total += time.Since(start)
		}
		return total / n
	}

	d := measure(t, direct)
	r := measure(t, remote)
	overhead := r - d
	t.Logf("单次 Get+CAS：直连 SQLite %v，remote-storage %v，开销 +%v", d, r, overhead)
	require.Less(t, r, 5*time.Millisecond,
		"远程一跳的锁操作应在 5ms 预算内（本机回环）")
}

func remoteBenchStore(tb testing.TB) storage.Storage {
	tb.Helper()
	return newStressEnvForTestTB(tb)
}

// newStressEnvForTestTB 让压测环境同时适用于 *testing.T 和 *testing.B。
func newStressEnvForTestTB(tb testing.TB) *client.RemoteStorage {
	tb.Helper()
	dir := tb.TempDir()
	cm, err := sqlite3_storage.NewSqlite3ConnectionManager(
		filepath.Join(dir, "locks.db") +
			"?_journal_mode=WAL&_busy_timeout=5000&_synchronous=FULL&_txlock=immediate")
	require.NoError(tb, err)
	opts := sqlite3_storage.NewSqlite3StorageOptions()
	opts.TableName = "remote_locks"
	opts.ConnectionManager = cm
	store, err := sqlite3_storage.NewSqlite3Storage(context.Background(), opts)
	require.NoError(tb, err)

	h, err := server.New(server.Options{
		Storage: store,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(tb, err)
	srv := httptest.NewServer(h.Routes())
	tb.Cleanup(func() {
		srv.Close()
		_ = store.Close(context.Background())
	})
	rs, err := client.New(context.Background(), client.Config{BaseURL: srv.URL})
	require.NoError(tb, err)
	return rs
}
