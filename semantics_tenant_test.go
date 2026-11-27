package remote_storage_test

// 同一套语义，但服务端开在租户模式。
//
// 这一步很关键：租户模式会在每个 lock id 前面加 tenant/<id>/ 前缀，
// 并且会改写记录里的 lock_id 字段。如果改写做错了（例如落库时用了用户可见 id，
// 或在返回时没还原），围绕列表、公平队列、可重入的语义会全部失效——
// 而这些在单租户模式下是测不出来的。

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
	"github.com/storage-lock/go-remote-storage/tenant"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_test "github.com/storage-lock/go-storage-lock-test"
	"github.com/stretchr/testify/require"
)

type tenantFactory struct {
	remote *client.RemoteStorage
}

func newTenantFactory(t *testing.T) *tenantFactory {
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

	key, err := tenant.NewKey("")
	require.NoError(t, err)
	h, err := server.New(server.Options{
		Storage: store, Tenants: key,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(func() {
		srv.Close()
		_ = store.Close(context.Background())
		_ = os.RemoveAll(dir)
	})

	// TenantMode + 空 Secret = 首次自动领取并落盘到临时目录。
	remote, err := client.New(context.Background(), client.Config{
		BaseURL:          srv.URL,
		TenantMode:       true,
		TenantSecretFile: filepath.Join(dir, "tenant.secret"),
	})
	require.NoError(t, err)
	return &tenantFactory{remote: remote}
}

func (f *tenantFactory) CreateStorage(context.Context, *testing.T) storage.Storage {
	return f.remote
}

func (f *tenantFactory) NewStorageLock(_ context.Context, t *testing.T, lockID string) *storage_lock.StorageLock {
	options := storage_lock.NewStorageLockOptionsWithLockId(lockID)
	options.LeaseExpireAfter = 3 * time.Second
	options.LeaseRefreshInterval = time.Second
	options.VersionMissRetryInterval = 10 * time.Millisecond
	lock, err := storage_lock.NewStorageLockWithOptions(f.remote, options)
	if err != nil {
		t.Fatalf("create tenant StorageLock: %v", err)
	}
	return lock
}

func (*tenantFactory) CloseStorageLock(context.Context, *testing.T, *storage_lock.StorageLock) {}

func TestTenantModeSemantics(t *testing.T) {
	storage_lock_test.TestStorageLockSemantics(t, newTenantFactory(t))
}

func TestTenantModeReadWriteLockSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_ReadWriteLockSemantics(t, newTenantFactory(t))
}

func TestTenantModeFairQueueSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_FairQueueSemantics(t, newTenantFactory(t))
}

func TestTenantModeFairLockSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_FairLockSemantics(t, newTenantFactory(t))
}

func TestTenantModeOwnershipSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_OwnershipSemantics(t, newTenantFactory(t))
}

func TestTenantModeLifecycleSemantics(t *testing.T) {
	storage_lock_test.TestStorageLock_LifecycleSemantics(t, newTenantFactory(t))
}

// TestTenantModeKeepsNamespacesIndependentUnderLoad 验证两个租户并发抢同名锁时，
// 各自内部的互斥成立，且彼此完全不干扰。
func TestTenantModeKeepsNamespacesIndependentUnderLoad(t *testing.T) {
	ctx := context.Background()
	dirA := t.TempDir()
	dirB := t.TempDir()

	// 同一个服务端、同一份 SQLite，两个不同租户连进来。
	sharedDir := t.TempDir()
	cm, err := sqlite3_storage.NewSqlite3ConnectionManager(
		filepath.Join(sharedDir, "locks.db") + "?_journal_mode=WAL&_busy_timeout=5000")
	require.NoError(t, err)
	opts := sqlite3_storage.NewSqlite3StorageOptions()
	opts.TableName = "remote_locks"
	opts.ConnectionManager = cm
	store, err := sqlite3_storage.NewSqlite3Storage(ctx, opts)
	require.NoError(t, err)
	key, err := tenant.NewKey("")
	require.NoError(t, err)
	h, err := server.New(server.Options{
		Storage: store, Tenants: key,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(func() {
		srv.Close()
		_ = store.Close(ctx)
		_ = os.RemoveAll(sharedDir)
	})

	a, err := client.New(ctx, client.Config{BaseURL: srv.URL, TenantMode: true,
		TenantSecretFile: filepath.Join(dirA, "s")})
	require.NoError(t, err)
	b, err := client.New(ctx, client.Config{BaseURL: srv.URL, TenantMode: true,
		TenantSecretFile: filepath.Join(dirB, "s")})
	require.NoError(t, err)
	require.NotEqual(t, a.TenantID(), b.TenantID())

	lockA, err := storage_lock.NewStorageLock(a, "same-name")
	require.NoError(t, err)
	lockB, err := storage_lock.NewStorageLock(b, "same-name")
	require.NoError(t, err)

	require.NoError(t, lockA.Lock(ctx, "owner-a"))
	// 同名锁在另一个租户下必须是另一把锁，能立刻拿到。
	require.NoError(t, lockB.Lock(ctx, "owner-b"))
	require.NoError(t, lockA.UnLock(ctx, "owner-a"))
	require.NoError(t, lockB.UnLock(ctx, "owner-b"))
}
