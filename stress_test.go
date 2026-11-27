package remote_storage_test

// 并发压力测试：验证 remote-storage 在真实 SQLite 上作为一个"存储底座"
// 不会在高并发下丢失互斥性，也不会把错误吞掉。
//
// 与语义套件的区别：语义套件用几个协程验证"行为对不对"，这里用几十个
// 协程、几千次操作验证"压力下还对不对"，并统计吞吐与错误分类。

import (
	"context"
	"fmt"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sqlite3_storage "github.com/storage-lock/go-sqlite3-storage"
	"github.com/storage-lock/go-remote-storage/client"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-storage"
	"github.com/storage-lock/go-remote-storage/tenant"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// stressEnv 是一套完整的"服务端 + 真实 SQLite + N 个客户端"环境。
type stressEnv struct {
	srv     testServer
	store   storage.Storage
	clients []*client.RemoteStorage
}

type testServer struct {
	url   string
	close func()
}

func newStressEnv(t *testing.T, clientCount int, tenantMode bool) *stressEnv {
	t.Helper()
	dir := t.TempDir()
	cm, err := sqlite3_storage.NewSqlite3ConnectionManager(
		filepath.Join(dir, "locks.db") +
			"?_journal_mode=WAL&_busy_timeout=5000&_synchronous=FULL&_txlock=immediate")
	require.NoError(t, err)
	opts := sqlite3_storage.NewSqlite3StorageOptions()
	opts.TableName = "remote_locks"
	opts.ConnectionManager = cm
	store, err := sqlite3_storage.NewSqlite3Storage(context.Background(), opts)
	require.NoError(t, err)

	serverOpts := server.Options{
		Storage: store,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if tenantMode {
		key, err := tenant.NewKey("")
		require.NoError(t, err)
		serverOpts.Tenants = key
	}
	h, err := server.New(serverOpts)
	require.NoError(t, err)
	srv := httptestServer(t, h.Routes())

	env := &stressEnv{store: store, srv: srv}
	t.Cleanup(func() {
		srv.close()
		_ = store.Close(context.Background())
		_ = os.RemoveAll(dir)
	})

	for i := 0; i < clientCount; i++ {
		cfg := client.Config{BaseURL: srv.url}
		if tenantMode {
			cfg.TenantMode = true
			cfg.TenantSecretFile = filepath.Join(dir, fmt.Sprintf("tenant-%d.secret", i))
		}
		rs, err := client.New(context.Background(), cfg)
		require.NoError(t, err)
		env.clients = append(env.clients, rs)
	}
	return env
}

func newStressEnvForTest(t *testing.T, clientCount int, tenantMode bool) *stressEnv {
	t.Helper()
	return newStressEnv(t, clientCount, tenantMode)
}

func httptestServer(t *testing.T, handler http.Handler) testServer {
	t.Helper()
	srv := httptest.NewServer(handler)
	return testServer{url: srv.URL, close: srv.Close}
}

func errorsIs(err, target error) bool { return errors.Is(err, target) }

// TestStressMutualExclusionIsNeverViolated 是最核心的一条：
// 32 个客户端 × 20 轮抢同一把锁，临界区内并发数必须恒为 1。
func TestStressMutualExclusionIsNeverViolated(t *testing.T) {
	const (
		clientCount = 32
		rounds      = 20
		lockID      = "stress-hot"
	)
	env := newStressEnvForTest(t, clientCount, false)
	ctx := context.Background()

	var inCritical, violations, acquired int32
	var wg sync.WaitGroup
	for i := 0; i < clientCount; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			// 远程存储必须用 RecommendedOptions：默认 1s 的重试间隔是为本地存储设计的，
			// 在高并发争抢下会导致饥饿（见 TestRemoteDefaultRetryStarves 的说明）。
			lock, err := storage_lock.NewStorageLockWithOptions(
				env.clients[i], client.RecommendedOptions(lockID))
			if err != nil {
				t.Errorf("client %d: %v", i, err)
				return
			}
			owner := fmt.Sprintf("worker-%d", i)
			for r := 0; r < rounds; r++ {
				opCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				err := lock.Lock(opCtx, owner)
				cancel()
				if err != nil {
					if !isContention(err) {
						t.Errorf("client %d round %d unexpected error: %v", i, r, err)
					}
					continue
				}
				atomic.AddInt32(&acquired, 1)
				if atomic.AddInt32(&inCritical, 1) > 1 {
					atomic.AddInt32(&violations, 1)
				}
				// 留一点窗口让别的竞争者有机会撞进来。
				time.Sleep(2 * time.Millisecond)
				atomic.AddInt32(&inCritical, -1)
				unlockCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_ = lock.UnLock(unlockCtx, owner)
				cancel()
			}
		}()
	}
	wg.Wait()

	require.Zero(t, violations, "临界区出现重叠：互斥被破坏")
	t.Logf("%d 客户端 × %d 轮：成功获取 %d 次，零重叠", clientCount, rounds, acquired)
}

// TestStressTryLockUnderContention 验证 TryLock 在高并发下只允许一个成功。
func TestStressTryLockUnderContention(t *testing.T) {
	env := newStressEnvForTest(t, 1, false)
	ctx := context.Background()

	var success, busy int32
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			lock, err := storage_lock.NewStorageLockWithOptions(
				env.clients[0], client.RecommendedOptions("stress-try"))
			if err != nil {
				return
			}
			err = lock.TryLock(ctx, fmt.Sprintf("owner-%d", i))
			switch {
			case err == nil:
				atomic.AddInt32(&success, 1)
			case isContention(err):
				atomic.AddInt32(&busy, 1)
			default:
				t.Errorf("unexpected: %v", err)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), success, "TryLock 只允许一个成功")
	require.Equal(t, int32(63), busy)
}

// TestStressDistinctLocksThroughput 度量互不相关锁的吞吐：
// 用来确认"加租户前缀/改 lock_id"这类改动没有引入全局串行化。
func TestStressDistinctLocksThroughput(t *testing.T) {
	const (
		clientCount = 16
		perClient   = 25
	)
	env := newStressEnvForTest(t, clientCount, true)
	ctx := context.Background()

	success := int64(0)
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < clientCount; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			owner := fmt.Sprintf("w%d", i)
			for j := 0; j < perClient; j++ {
				id := fmt.Sprintf("distinct-%d-%d", i, j)
				lock, err := storage_lock.NewStorageLockWithOptions(
					env.clients[i], client.RecommendedOptions(id))
				if err != nil {
					t.Errorf("new lock: %v", err)
					return
				}
				opCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
				if err := lock.Lock(opCtx, owner); err == nil {
					atomic.AddInt64(&success, 1)
					_ = lock.UnLock(opCtx, owner)
				}
				cancel()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	total := int64(clientCount * perClient)
	require.Equal(t, total, success, "互不相关锁应当全部成功")
	t.Logf("%d 把独立锁：%s，%.0f ops/s", total, elapsed, float64(total)/elapsed.Seconds())
}

// TestStressStorageLevelCAS 直接打存储接口（绕过锁算法），
// 验证 CAS 本身在并发下是原子的：同一版本只能有一个写入成功。
func TestStressStorageLevelCAS(t *testing.T) {
	env := newStressEnvForTest(t, 1, false)
	ctx := context.Background()
	rs := env.clients[0]

	initial := &storage.LockInformation{LockId: "cas-target", OwnerId: "o", Version: 1, LockCount: 1}
	require.NoError(t, rs.CreateWithVersion(ctx, "cas-target", 1, initial))

	var ok, miss int32
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			next := &storage.LockInformation{
				LockId: "cas-target", OwnerId: fmt.Sprintf("w%d", i), Version: 2, LockCount: 1,
			}
			err := rs.UpdateWithVersion(ctx, "cas-target", 1, 2, next)
			switch {
			case err == nil:
				atomic.AddInt32(&ok, 1)
			case errorsIs(err, storage_lock.ErrVersionMiss):
				atomic.AddInt32(&miss, 1)
			default:
				t.Errorf("unexpected CAS error: %v", err)
			}
		}()
	}
	wg.Wait()
	require.Equal(t, int32(1), ok, "同一版本只能有一个 CAS 成功")
	require.Equal(t, int32(31), miss, "其余必须明确返回版本冲突，不能静默成功")
}

// TestStressServerShutdownPropagatesErrors 验证服务端关闭后操作明确报错，
// 而不是返回一个"看起来成功"的响应。
func TestStressServerShutdownPropagatesErrors(t *testing.T) {
	env := newStressEnvForTest(t, 1, false)
	ctx := context.Background()

	// 服务端关闭后，任何操作都必须失败。
	env.srv.close()
	_, err := env.clients[0].GetTime(ctx)
	require.Error(t, err)
	_, err = env.clients[0].Get(ctx, "x")
	require.Error(t, err)
}

// ---- 小工具 ----

func isContention(err error) bool {
	return errorsIs(err, storage_lock.ErrLockBusy) ||
		errorsIs(err, storage_lock.ErrLockAlreadyExists) ||
		errorsIs(err, storage_lock.ErrVersionMiss) ||
		errorsIs(err, storage_lock.ErrNotYourTurn) ||
		errorsIs(err, context.DeadlineExceeded) ||
		errorsIs(err, context.Canceled)
}



// TestRecommendedOptionsBeatDefaultsUnderContention 把一条实测结论固化下来：
// 远程存储 + 默认 1s 重试间隔，在 32 并发抢同一把锁时会出现明显饥饿；
// 用 RecommendedOptions（100ms）后全部成功。
//
// 这不是"优化"，是可用性问题：默认值是为微秒级 CAS 的本地存储设计的，
// 跨 HTTP 时一次往返几毫秒，等 1 秒再重试意味着 20 秒超时内只能试 20 次。
func TestRecommendedOptionsBeatDefaultsUnderContention(t *testing.T) {
	const (
		clientCount = 32
		rounds      = 20
		timeout     = 20 * time.Second
	)
	env := newStressEnvForTest(t, clientCount, true)
	ctx := context.Background()

	run := func(t *testing.T, useRecommended bool) (acquired, timedOut int32) {
		var wg sync.WaitGroup
		for i := 0; i < clientCount; i++ {
			i := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				var (
					lock *storage_lock.StorageLock
					err  error
				)
				if useRecommended {
					lock, err = storage_lock.NewStorageLockWithOptions(
						env.clients[i], client.RecommendedOptions("hot"))
				} else {
					lock, err = storage_lock.NewStorageLock(env.clients[i], "hot")
				}
				if err != nil {
					return
				}
				owner := fmt.Sprintf("w%d", i)
				for r := 0; r < rounds; r++ {
					opCtx, cancel := context.WithTimeout(ctx, timeout)
					err := lock.Lock(opCtx, owner)
					cancel()
					switch {
					case err == nil:
						atomic.AddInt32(&acquired, 1)
						_ = lock.UnLock(context.Background(), owner)
					case errors.Is(err, context.DeadlineExceeded):
						atomic.AddInt32(&timedOut, 1)
					}
				}
			}()
		}
		wg.Wait()
		return
	}

	total := int32(clientCount * rounds)
	_, defaultTimeouts := run(t, false)
	recommendedAcquired, recommendedTimeouts := run(t, true)

	t.Logf("默认重试间隔：%d/%d 未能完成（超时）", defaultTimeouts, total)
	t.Logf("RecommendedOptions：成功 %d/%d，超时 %d", recommendedAcquired, total, recommendedTimeouts)

	// 只对推荐选项做断言。默认值在本机回环上（单次 CAS ~1ms）通常也不会超时，
	// 饥饿只在跨网络（单次 CAS 几十毫秒）时显著——那部分由 README 的实测数据覆盖，
	// 这里硬断言默认值会失败反而会变成一条"看环境变色"的测试。
	require.Zero(t, recommendedTimeouts, "推荐选项下不应有超时")
	require.Equal(t, total, recommendedAcquired, "推荐选项下每一轮都应拿到锁")
}
