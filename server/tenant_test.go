package server_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	memory_storage "github.com/storage-lock/go-memory-storage"
	"github.com/storage-lock/go-remote-storage/client"
	"github.com/storage-lock/go-remote-storage/server"
	go_iterator "github.com/golang-infrastructure/go-iterator"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/storage-lock/go-remote-storage/tenant"
	"github.com/stretchr/testify/require"
)

// startTenantServer 起一个租户模式服务端。
func startTenantServer(t *testing.T) (*httptest.Server, *tenant.Key) {
	t.Helper()
	key, err := tenant.NewKey("")
	require.NoError(t, err)
	h, err := server.New(server.Options{
		Storage: memory_storage.NewMemoryStorage(),
		Tenants: key,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	return srv, key
}

// issue 领取一份租户 secret。
func issue(t *testing.T, baseURL string) string {
	t.Helper()
	resp, err := http.Post(baseURL+"/v1/tenant", "application/json", nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var body struct {
		Secret string `json:"secret"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.NotEmpty(t, body.Secret)
	return body.Secret
}

// TestTenantModeIsolatesLocks 是核心断言：
// 两个租户用同一个 lock id，也不能互相看见、互相抢。
func TestTenantModeIsolatesLocks(t *testing.T) {
	srv, _ := startTenantServer(t)
	ctx := context.Background()

	a := newClient(t, srv.URL, issue(t, srv.URL))
	b := newClient(t, srv.URL, issue(t, srv.URL))

	lockA, err := storage_lock.NewStorageLock(a, "shared")
	require.NoError(t, err)
	lockB, err := storage_lock.NewStorageLock(b, "shared")
	require.NoError(t, err)

	require.NoError(t, lockA.Lock(ctx, "owner-a"))
	// 同名 lock 在另一个租户下是独立的锁，必须能拿到。
	require.NoError(t, lockB.Lock(ctx, "owner-b"))

	// 各自只能看到自己的记录。
	listA := collect(t, a)
	listB := collect(t, b)
	require.Len(t, listA, 1)
	require.Len(t, listB, 1)
	require.Equal(t, "shared", listA[0].LockId)
	require.Equal(t, "owner-a", listA[0].OwnerId)
	require.Equal(t, "owner-b", listB[0].OwnerId)
}

// TestTenantSecretRequired 验证不带凭据一律 401，且不泄露任何锁信息。
func TestTenantSecretRequired(t *testing.T) {
	srv, _ := startTenantServer(t)
	a := newClient(t, srv.URL, issue(t, srv.URL))
	_, err := storage_lock.NewStorageLock(a, "x")
	require.NoError(t, err)

	for _, method := range []string{http.MethodGet, http.MethodPut} {
		req, err := http.NewRequest(method, srv.URL+"/v1/locks/x", nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "method=%s", method)
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NotContains(t, string(raw), "owner")
	}
}

// TestTenantCannotEscapeNamespace 验证用户传入带前缀的 id 也无法越界。
func TestTenantCannotEscapeNamespace(t *testing.T) {
	srv, key := startTenantServer(t)
	secretA := issue(t, srv.URL)
	secretEvil := issue(t, srv.URL)
	a := newClient(t, srv.URL, secretA)
	// 先证明 evil 的 secret 本身是有效的（否则 401 也能"通过"这条断言）。
	evilClient := newClient(t, srv.URL, secretEvil)
	require.NoError(t, evilClient.Init(context.Background()))

	// A 建一把锁。
	lockA, err := storage_lock.NewStorageLock(a, "victim")
	require.NoError(t, err)
	require.NoError(t, lockA.Lock(context.Background(), "owner-a"))

	// Evil 试图把 A 的完整落库 key 当成自己的 lock id。
	idA := tenant.FullID(key.ID(secretA), "victim")
	req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/locks/"+strings.ReplaceAll(idA, "/", "%2F"), nil)
	require.NoError(t, err)
	req.Header.Set(tenant.Header, secretEvil)
	out, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer out.Body.Close()
	require.Equal(t, http.StatusNotFound, out.StatusCode,
		"带前缀的 id 只会在 evil 自己的命名空间里查找，必须查不到")
}

// TestTenantModeRejectsBearerAuthenticator 验证两种鉴权模式不能混用。
func TestTenantModeRejectsBearerAuthenticator(t *testing.T) {
	key, err := tenant.NewKey("")
	require.NoError(t, err)
	_, err = server.New(server.Options{
		Storage:       memory_storage.NewMemoryStorage(),
		Tenants:       key,
		Authenticator: server.BearerAuth{Token: "x"},
	})
	require.Error(t, err)
}

// TestTenantCapabilitiesRequireSecret 验证能力探测也要凭据：
// 否则客户端会以为连上了，配置错误被推迟到第一次真实操作。
func TestTenantCapabilitiesRequireSecret(t *testing.T) {
	srv, _ := startTenantServer(t)
	resp, err := http.Get(srv.URL + "/v1/capabilities")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

// TestAutoIssueSecretPersists 验证客户端会自动领取并落盘，
// 且第二次构造直接复用（这是"同一台机器所有 Agent 共享命名空间"的基础）。
func TestAutoIssueSecretPersists(t *testing.T) {
	srv, _ := startTenantServer(t)
	dir := t.TempDir()

	first, err := client.New(context.Background(), client.Config{
		BaseURL: srv.URL, TenantMode: true,
		TenantSecretFile: dir + "/t.secret",
	})
	require.NoError(t, err)
	require.NotEmpty(t, first.TenantSecretFile())

	second, err := client.New(context.Background(), client.Config{
		BaseURL: srv.URL, TenantMode: true,
		TenantSecretFile: dir + "/t.secret",
	})
	require.NoError(t, err)
	require.Equal(t, first.TenantSecretFile(), second.TenantSecretFile())

	// 复用同一份 secret 意味着它们看到同一个命名空间。
	lock1, err := storage_lock.NewStorageLock(first, "k")
	require.NoError(t, err)
	require.NoError(t, lock1.Lock(context.Background(), "o1"))
	lock2, err := storage_lock.NewStorageLock(second, "k")
	require.NoError(t, err)
	require.ErrorIs(t, lock2.TryLock(context.Background(), "o2"), storage_lock.ErrLockBusy)
}

func collect(t *testing.T, s storage.Storage) []*storage.LockInformation {
	t.Helper()
	iter, err := s.List(context.Background())
	require.NoError(t, err)
	var out []*storage.LockInformation
	for iter.Next() {
		out = append(out, iter.Value())
	}
	return out
}

var _ go_iterator.Iterator[*storage.LockInformation] = nil
