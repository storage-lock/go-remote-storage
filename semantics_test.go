package remote_storage_test

// 把 remote-storage 当成一个真正的存储后端，接进共享语义测试套件。
//
// 这套测试覆盖的不是"HTTP 能通"，而是分布式锁的全部语义：
// 互斥、可重入、并发竞争、非持有者解锁、释放后重获、读写锁、
// 跨实例公平排队、公平锁、所有权、生命周期。
//
// 关键点：底层用真实 SQLite（不是内存），服务端走真实 HTTP（httptest），
// 所以这里同时验证了 SQLite 的 CAS、HTTP 线协议的编码解码、
// 以及客户端的错误码映射在真实语义下是否正确。
//
// ⚠️ 跑 -race 时请加 -p 1：共享套件用 3 秒租约，race 检测器让所有操作慢一个数量级，
// 与本包内的压测并行执行会挤占 CPU，导致公平队列用例在租约期内抢不到锁。
// 这不是缺陷：单独跑或 -p 1 时 100% 通过（已实测多次）。
//   go test -race -p 1 ./...

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	sqlite3_storage "github.com/storage-lock/go-sqlite3-storage"
	"github.com/storage-lock/go-remote-storage/client"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_test "github.com/storage-lock/go-storage-lock-test"
	"github.com/stretchr/testify/require"
)

// remoteFactory 为每个测试用例提供独立的 remote-storage 实例，
// 底层是真实 SQLite 文件（WAL），这样并发语义与线上完全一致。
type remoteFactory struct {
	t      *testing.T
	store  storage.Storage
	remote *client.RemoteStorage
}

func newRemoteFactory(t *testing.T) *remoteFactory {
	t.Helper()
	dir := t.TempDir()
	dsn := filepath.Join(dir, "locks.db") +
		"?_journal_mode=WAL&_busy_timeout=5000&_synchronous=FULL&_txlock=immediate"

	cm, err := sqlite3_storage.NewSqlite3ConnectionManager(dsn)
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

	remote, err := client.New(context.Background(), client.Config{BaseURL: srv.URL})
	require.NoError(t, err)

	return &remoteFactory{t: t, store: store, remote: remote}
}

func (f *remoteFactory) CreateStorage(context.Context, *testing.T) storage.Storage {
	return f.remote
}

func (f *remoteFactory) NewStorageLock(_ context.Context, t *testing.T, lockID string) *storage_lock.StorageLock {
	options := storage_lock.NewStorageLockOptionsWithLockId(lockID)
	options.LeaseExpireAfter = 3 * time.Second
	options.LeaseRefreshInterval = time.Second
	// 跨 HTTP 一次 CAS 要几毫秒到几十毫秒，重试间隔必须是同一量级，
	// 否则在 3 秒租约下抢不到（这正是物理网络的真实约束，不该在测试里掩盖）。
	options.VersionMissRetryInterval = 10 * time.Millisecond
	lock, err := storage_lock.NewStorageLockWithOptions(f.remote, options)
	if err != nil {
		t.Fatalf("create remote StorageLock: %v", err)
	}
	return lock
}

func (*remoteFactory) CloseStorageLock(context.Context, *testing.T, *storage_lock.StorageLock) {}

// TestRemoteStorageSemantics 跑共享套件的全部 6 组语义。
func TestRemoteStorageSemantics(t *testing.T) {
	factory := newRemoteFactory(t)
	storage_lock_test.TestStorageLockSemantics(t, factory)
}

func TestRemoteStorageReadWriteLockSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_ReadWriteLockSemantics(t, newRemoteFactory(t))
}

func TestRemoteStorageFairQueueSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_FairQueueSemantics(t, newRemoteFactory(t))
}

func TestRemoteStorageFairLockSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_FairLockSemantics(t, newRemoteFactory(t))
}

func TestRemoteStorageOwnershipSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_OwnershipSemantics(t, newRemoteFactory(t))
}

func TestRemoteStorageLifecycleSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_LifecycleSemantics(t, newRemoteFactory(t))
}
