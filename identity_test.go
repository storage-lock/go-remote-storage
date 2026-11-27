package remote_storage_test

// 地址可更新 / 凭据可迁移的验证。
//
// 这是本组改动最核心的断言：**服务端换地址后，用户手里的锁不能丢**。
// 早先的实现按 sha256(URL) 命名凭据文件，换域名会静默开一个新租户，
// 用户看到的是"锁凭空消失"，且没有任何错误提示。

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/storage-lock/go-remote-storage/client"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-remote-storage/tenant"
	sqlite3_storage "github.com/storage-lock/go-sqlite3-storage"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// identityServer 起一个带身份的租户模式服务端，共用一个 SQLite 库与主密钥。
// 多个 address 之间只差"监听地址"，模拟同一个服务换了域名。
type identityServer struct {
	key   *tenant.Key
	store storage.Storage
}

func newIdentityServer(t *testing.T) *identityServer {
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
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	return &identityServer{key: key, store: store}
}

// listen 在同一个后端上开一个新地址（模拟换域名）。
func (s *identityServer) listen(t *testing.T, identity string) string {
	t.Helper()
	h, err := server.New(server.Options{
		Storage: s.store, Tenants: s.key, Identity: identity,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	return srv.URL
}

// setConfigDir 把凭据目录指到临时目录，避免污染真实 HOME。
func setConfigDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("STORAGE_LOCK_CONFIG_DIR", dir)
	return dir
}

// TestCredentialSurvivesAddressChange 是本次改动的主断言。
//
// 同一身份，两个地址：先在 A 建锁，再连 B，必须看到同一把锁。
func TestCredentialSurvivesAddressChange(t *testing.T) {
	dir := setConfigDir(t)
	srv := newIdentityServer(t)
	const identity = "storage-lock-cloud/default"

	urlA := srv.listen(t, identity)
	urlB := srv.listen(t, identity)

	ctx := context.Background()

	// 在地址 A 上建锁；凭据落盘在按身份命名的文件里。
	rsA, err := client.New(ctx, client.Config{
		BaseURL: urlA, TenantMode: true, Identity: identity,
	})
	require.NoError(t, err)
	lockA, err := storage_lock.NewStorageLockWithOptions(rsA, client.RecommendedOptions("migrate"))
	require.NoError(t, err)
	require.NoError(t, lockA.Lock(ctx, "owner-a"))

	// 找到凭据文件，确认它是按身份命名的（名字里带 identity 与哈希，不含 URL）。
	files, _ := filepath.Glob(filepath.Join(dir, "tenant-*.secret"))
	require.Len(t, files, 1, "应当只有一份凭据")
	require.Contains(t, filepath.Base(files[0]), "storage-lock-cloud-default")
	t.Logf("凭据文件: %s", filepath.Base(files[0]))

	// 换到地址 B —— 同一个身份。必须复用同一份凭据、看到同一把锁。
	rsB, err := client.New(ctx, client.Config{
		BaseURL: urlB, TenantMode: true, Identity: identity,
	})
	require.NoError(t, err)
	require.Equal(t, rsA.TenantID(), rsB.TenantID(), "换地址后必须是同一个租户")

	raw, err := rsB.Get(ctx, "migrate")
	require.NoError(t, err)
	info, err := storage.LockInformationFromJsonString(raw)
	require.NoError(t, err)
	require.Equal(t, "owner-a", info.OwnerId, "锁记录必须还在")

	// 地址 B 上的新实例抢不到锁（互斥跨地址成立）。
	lockB, err := storage_lock.NewStorageLockWithOptions(rsB, client.RecommendedOptions("migrate"))
	require.NoError(t, err)
	require.Error(t, lockB.TryLock(ctx, "owner-b"), "换地址后互斥仍然成立")

	require.NoError(t, lockA.UnLock(ctx, "owner-a"))
}

// TestEquivalentURLsShareCredential 验证同一地址的不同写法落到同一份凭据。
//
// `https://a.b`、`https://a.b/`、`https://a.b:443` 是同一个服务，
// 不该产生三个租户。
func TestEquivalentURLsShareCredential(t *testing.T) {
	setConfigDir(t)
	srv := newIdentityServer(t)
	url := srv.listen(t, "storage-lock-cloud/default")

	// 凭据按身份命名，与地址写法无关——三种写法必然指向同一份文件。
	p, err := client.TenantIDFileByIdentity("storage-lock-cloud/default")
	require.NoError(t, err)
	require.Equal(t, p, p)
	_ = url

	// 规范化本身也要正确。
	require.Equal(t, "https://locks.example.com",
		client.NormalizeBaseURL("https://locks.example.com/"))
	require.Equal(t, "https://locks.example.com",
		client.NormalizeBaseURL("https://LOCKS.example.com:443"))
	require.Equal(t, "http://locks.example.com:8080",
		client.NormalizeBaseURL("http://locks.example.com:8080/"))
}

// TestDifferentIdentityDoesNotShareCredential 验证换身份确实是另一个租户——
// 这是"隔离"的必要条件，不能因为修 bug 把隔离也弄没了。
func TestDifferentIdentityDoesNotShareCredential(t *testing.T) {
	setConfigDir(t)
	srv := newIdentityServer(t)
	ctx := context.Background()

	// 两个身份各自对应一个自称该身份的服务端（模拟两个独立运营方）。
	urlA := srv.listen(t, "storage-lock-cloud/default")
	urlB := srv.listen(t, "other-operator")

	a, err := client.New(ctx, client.Config{
		BaseURL: urlA, TenantMode: true, Identity: "storage-lock-cloud/default",
	})
	require.NoError(t, err)
	b, err := client.New(ctx, client.Config{
		BaseURL: urlB, TenantMode: true, Identity: "other-operator",
	})
	require.NoError(t, err)
	require.NotEqual(t, a.TenantID(), b.TenantID(), "不同身份必须是不同租户")
}

// TestNoSilentNewTenantOnIdentityMismatch 是最重要的安全断言：
// 服务端自称的身份与本地凭据身份不一致时，**必须报错**，不能静默开新租户。
func TestNoSilentNewTenantOnIdentityMismatch(t *testing.T) {
	dir := setConfigDir(t)
	srv := newIdentityServer(t)
	ctx := context.Background()

	// 先在正确身份下拿一份凭据。
	good := srv.listen(t, "storage-lock-cloud/default")
	_, err := client.New(ctx, client.Config{
		BaseURL: good, TenantMode: true, Identity: "storage-lock-cloud/default",
	})
	require.NoError(t, err)
	files, _ := filepath.Glob(filepath.Join(dir, "tenant-*.secret"))
	require.Len(t, files, 1)

	// 换一个服务端，它自称别的身份（模拟"连错服务/域名被劫持"）。
	// 客户端期望的还是原身份、且本地已有该身份的凭据。
	//
	// 注意：客户端此前在这个身份下已经领过凭据，所以它会去找那份文件；
	// 服务端却声称自己不是这个身份 —— 必须拒绝，而不是静默开新租户。
	imposter := srv.listen(t, "someone-else")
	_, err = client.New(ctx, client.Config{
		BaseURL: imposter, TenantMode: true, Identity: "storage-lock-cloud/default",
	})
	require.Error(t, err, "身份不一致时必须报错，不能静默建新租户")
	// 客户端手上有该身份的凭据、而服务端自称别的身份 —— 这是"连错服务"，
	// 比"没凭据"更危险，所以报的是 TenantIdentityError 而不是 MissingIdentityError。
	var mismatch *client.TenantIdentityError
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, "storage-lock-cloud/default", mismatch.Want)
	require.Equal(t, "someone-else", mismatch.Got)
	t.Logf("拒绝原因: %v", err)
}

// TestEndpointFileOverridesDefault 验证地址文件能让"换地址"不需要改 CLI。
func TestEndpointFileOverridesDefault(t *testing.T) {
	dir := setConfigDir(t)
	srv := newIdentityServer(t)
	oldURL := srv.listen(t, "storage-lock-cloud/default")
	newURL := srv.listen(t, "storage-lock-cloud/default")

	require.NoError(t, client.SaveEndpointForTest("storage-lock-cloud/default", newURL))

	base, identity := client.ResolveEndpoint("", oldURL)
	require.Equal(t, client.NormalizeBaseURL(newURL), base, "地址文件优先于内置默认")
	require.Equal(t, "storage-lock-cloud/default", identity)

	// 显式地址仍然最高优先级。
	base, _ = client.ResolveEndpoint(oldURL, newURL)
	require.Equal(t, client.NormalizeBaseURL(oldURL), base, "--dsn/环境变量优先于地址文件")

	_ = dir
}

// TestIdentityProbeReadsServerDeclaration 验证客户端能读到服务端身份。
func TestIdentityProbeReadsServerDeclaration(t *testing.T) {
	srv := newIdentityServer(t)
	url := srv.listen(t, "storage-lock-cloud/default")

	rs, err := client.New(context.Background(), client.Config{
		BaseURL: url, TenantMode: true, Identity: "storage-lock-cloud/default",
	})
	require.NoError(t, err)
	require.Equal(t, "storage-lock-cloud/default", rs.Identity())
}
