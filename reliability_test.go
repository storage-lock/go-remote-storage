package remote_storage_test

// 可靠性测试：验证"出问题时不会假装成功"。
//
// 分布式锁最危险的失效不是报错，而是**报成功但其实没生效**——
// 那样两个客户端都会以为自己持有锁。这里的每条测试都围绕这一点。

import (
	"context"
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
	storage_lock "github.com/storage-lock/go-storage-lock"
	memory_storage "github.com/storage-lock/go-memory-storage"
	"github.com/stretchr/testify/require"
)

// flakyProxy 可在请求/响应链路上注入故障的代理。
type flakyProxy struct {
	mu sync.Mutex
	// mode: "ok" 正常转发；"drop-response" 转发但丢弃响应；"drop-request" 不转发；
	// "status500" 直接返回 500；"slow" 延迟后转发。
	mode    string
	delay   time.Duration
	hits    int64
	target  string
	proxy   *httptest.Server
	mutated []string
}

func newFlakyProxy(t *testing.T, target string) *flakyProxy {
	t.Helper()
	p := &flakyProxy{mode: "ok", target: target}
	p.proxy = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&p.hits, 1)
		p.mu.Lock()
		mode, delay := p.mode, p.delay
		p.mu.Unlock()

		switch mode {
		case "status500":
			w.WriteHeader(http.StatusInternalServerError)
			return
		case "drop-request":
			// 直接断连，模拟网络中断。
			hj, ok := w.(http.Hijacker)
			if !ok {
				w.WriteHeader(500)
				return
			}
			conn, _, _ := hj.Hijack()
			_ = conn.Close()
			return
		case "slow":
			time.Sleep(delay)
		}

		req, err := http.NewRequestWithContext(r.Context(), r.Method,
			p.target+r.URL.RequestURI(), r.Body)
		if err != nil {
			w.WriteHeader(500)
			return
		}
		for k, vs := range r.Header {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		defer resp.Body.Close()

		if mode == "drop-response" {
			// 服务端已经处理了这次写，但客户端收不到响应。
			_, _ = io.Copy(io.Discard, resp.Body)
			hj, ok := w.(http.Hijacker)
			if !ok {
				w.WriteHeader(500)
				return
			}
			conn, _, _ := hj.Hijack()
			_ = conn.Close()
			return
		}

		for k, vs := range resp.Header {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(p.proxy.Close)
	return p
}

func (p *flakyProxy) set(mode string, delay time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = mode
	p.delay = delay
}

// realBackend 起一个真实 SQLite + HTTP 服务端，返回客户端与直连存储。
func realBackend(t *testing.T) (storage.Storage, *client.RemoteStorage, string) {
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

	h, err := server.New(server.Options{
		Storage: store,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(func() {
		srv.Close()
		_ = store.Close(context.Background())
		_ = os.RemoveAll(dir)
	})

	rs, err := client.New(context.Background(), client.Config{BaseURL: srv.URL})
	require.NoError(t, err)
	return store, rs, srv.URL
}

// TestReliabilityLostResponseNeverReportsSuccess 是最关键的一条：
// 服务端处理了写但响应丢失时，客户端绝不能报成功——否则调用方会以为锁生效了。
func TestReliabilityLostResponseNeverReportsSuccess(t *testing.T) {
	store, _, url := realBackend(t)
	proxy := newFlakyProxy(t, url)
	// 先正常建连（探测阶段需要能通），再切到故障模式。
	rs, err := client.New(context.Background(), client.Config{
		BaseURL: proxy.proxy.URL,
		Timeout: 2 * time.Second,
	})
	require.NoError(t, err)
	proxy.set("drop-response", 0)

	ctx := context.Background()
	info := &storage.LockInformation{LockId: "lost", OwnerId: "o", Version: 1, LockCount: 1}

	err = rs.CreateWithVersion(ctx, "lost", 1, info)
	require.Error(t, err, "响应丢失必须报错，不能假装成功")

	// 同时要确认：服务端确实处理了这次写（这正是危险之处——重试会遇到已存在）。
	_, getErr := store.Get(ctx, "lost")
	if getErr == nil {
		t.Log("服务端已写入但客户端收到错误：这是正确的保守行为")
	}
}

// TestReliabilitySlowServerRespectsClientDeadline 验证慢服务端不会拖住客户端。
func TestReliabilitySlowServerRespectsClientDeadline(t *testing.T) {
	_, _, url := realBackend(t)
	proxy := newFlakyProxy(t, url)
	rs, err := client.New(context.Background(), client.Config{
		BaseURL: proxy.proxy.URL,
		Timeout: 500 * time.Millisecond,
	})
	require.NoError(t, err)
	proxy.set("slow", 3*time.Second)

	start := time.Now()
	_, err = rs.Get(context.Background(), "x")
	elapsed := time.Since(start)
	require.Error(t, err)
	require.Less(t, elapsed, 2*time.Second, "客户端必须按自己的超时返回，不等服务端")
	// 这个测试整体耗时约等于代理的延迟（3s），因为 httptest 的 Close 会等
	// 仍在 sleep 的处理协程结束；客户端自己的返回时间靠上面这条断言保证。
	t.Logf("客户端在 %v 返回（服务端仍在延迟 3s 处理）", elapsed.Round(time.Millisecond))
}

// TestReliabilityServerUnavailableFailsFast 验证服务端不可用时错误清晰、不静默。
func TestReliabilityServerUnavailableFailsFast(t *testing.T) {
	_, _, url := realBackend(t)
	proxy := newFlakyProxy(t, url)
	rs, err := client.New(context.Background(), client.Config{
		BaseURL: proxy.proxy.URL,
		Timeout: 2 * time.Second,
	})
	require.NoError(t, err)
	proxy.set("status500", 0)

	_, err = rs.GetTime(context.Background())
	require.Error(t, err)
}

// TestReliabilityRestartKeepsData 验证服务端进程重启后数据完整，
// 且持锁中的记录仍是"持有"，fencing token 不回退。
func TestReliabilityRestartKeepsData(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "locks.db") +
		"?_journal_mode=WAL&_busy_timeout=5000&_synchronous=FULL&_txlock=immediate"

	openStore := func() storage.Storage {
		cm, err := sqlite3_storage.NewSqlite3ConnectionManager(dsn)
		require.NoError(t, err)
		opts := sqlite3_storage.NewSqlite3StorageOptions()
		opts.TableName = "remote_locks"
		opts.ConnectionManager = cm
	s, err := sqlite3_storage.NewSqlite3Storage(context.Background(), opts)
		require.NoError(t, err)
		return s
	}
	startServer := func(s storage.Storage) (*httptest.Server, *client.RemoteStorage) {
		h, err := server.New(server.Options{
			Storage: s,
			Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		require.NoError(t, err)
		srv := httptest.NewServer(h.Routes())
		rs, err := client.New(context.Background(), client.Config{BaseURL: srv.URL})
		require.NoError(t, err)
		return srv, rs
	}

	ctx := context.Background()
	store := openStore()
	srv, rs := startServer(store)

	lock, err := storage_lock.NewStorageLockWithOptions(rs, client.RecommendedOptions("survive"))
	require.NoError(t, err)
	require.NoError(t, lock.Lock(ctx, "owner-1"))

	// "崩溃"：关掉服务端与存储，重新打开同一份文件。
	srv.Close()
	_ = store.Close(ctx)

	store2 := openStore()
	deferred := store2
	t.Cleanup(func() {
		_ = deferred.Close(context.Background())
		_ = os.RemoveAll(dir)
	})
	srv2, rs2 := startServer(store2)
	t.Cleanup(srv2.Close)

	// 数据完整。
	raw, err := rs2.Get(ctx, "survive")
	require.NoError(t, err)
	info, err := storage.LockInformationFromJsonString(raw)
	require.NoError(t, err)
	require.Equal(t, "owner-1", info.OwnerId)
	require.Equal(t, storage.Version(1), info.Version)
	require.Equal(t, 1, info.LockCount)

	// 别人抢不到。
	other, err := storage_lock.NewStorageLockWithOptions(rs2, client.RecommendedOptions("survive"))
	require.NoError(t, err)
	tryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	require.Error(t, other.TryLock(tryCtx, "owner-2"))
	t.Log("重启后持锁状态保留，fencing token 未回退")
}

// TestReliabilityStorageErrorNotMistakenForNotFound 验证底层存储故障不会被
// 误判成"锁不存在"——那会让上层以为可以抢占，直接破坏互斥。
//
// 用服务端层面验证：底层 Get 返回非 NotFound 的错误时，HTTP 状态必须是 5xx，
// 客户端还原出来也不能是 ErrLockNotFound。
func TestReliabilityStorageErrorNotMistakenForNotFound(t *testing.T) {
	inner := memoryStorageForReliability()
	broken := &brokenGetStorage{Storage: inner}
	h, err := server.New(server.Options{
		Storage: broken,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	defer srv.Close()

	rs, err := client.New(context.Background(), client.Config{BaseURL: srv.URL})
	require.NoError(t, err)

	broken.setDown(true)
	_, err = rs.Get(context.Background(), "x")
	require.Error(t, err)
	require.False(t, errors.Is(err, storage_lock.ErrLockNotFound),
		"存储故障不能被误判成'锁不存在'")
}

// brokenGetStorage 在 Get 上注入非 NotFound 的错误。
type brokenGetStorage struct {
	storage.Storage
	down atomic.Bool
}

func (b *brokenGetStorage) setDown(v bool) { b.down.Store(v) }

func (b *brokenGetStorage) Get(ctx context.Context, id string) (string, error) {
	if b.down.Load() {
		return "", errors.New("disk gone")
	}
	return b.Storage.Get(ctx, id)
}

func memoryStorageForReliability() storage.Storage {
	return memory_storage.NewMemoryStorage()
}
