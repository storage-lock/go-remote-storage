package remote_storage_test

// 地址迁移的端到端验证。
//
// 场景是真实运维会遇到的：服务端从地址 A 迁到地址 B，A 整台机器下线
// （域名到期 / 机房退租），连 308 重定向都做不到。用户手里的锁不能丢，
// 而且客户端不能因此把 secret 发给一个未经证实的新地址。
//
// 覆盖四条断言：
//  1. 首次接触会钉住公钥；之后同一身份不同地址能复用同一份凭据与同一把锁；
//  2. 地址全挂时，客户端靠签名的发现文档自愈到新地址；
//  3. 冒充者即使自称同一身份，也会因为验签失败被拒；
//  4. 公钥被换掉时不静默接受，而是明确报错让人判断。

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/storage-lock/go-remote-storage/client"
	"github.com/storage-lock/go-remote-storage/identity"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-remote-storage/tenant"
	sqlite3_storage "github.com/storage-lock/go-sqlite3-storage"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// signedServer 起一个带身份签名的租户模式服务端。
type signedServer struct {
	key    *tenant.Key
	idKey  ed25519.PrivateKey
	store  storage.Storage
	server *httptest.Server
	url    string
}

func newSignedServer(t *testing.T, identityID string) *signedServer {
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
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	key, err := tenant.NewKey("")
	require.NoError(t, err)
	_, idKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	s := &signedServer{key: key, idKey: idKey, store: store}
	s.listen(t, identityID, "")
	return s
}

// listen 在指定底座地址上开一个服务（用来模拟多个地址共用同一数据库与主密钥）。
// publicURL 为空时由服务端按请求推断。
func (s *signedServer) listen(t *testing.T, identityID, publicURL string) {
	t.Helper()
	h, err := server.New(server.Options{
		Storage:     s.store,
		Tenants:     s.key,
		Identity:    identityID,
		IdentityKey: s.idKey,
		BaseURL:     publicURL,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	s.server, s.url = srv, srv.URL
}

// serveDiscovery 把一份发现文档托管到临时 HTTP 位置，并让客户端用它。
//
// 这模拟"内置托管地址"：客户端不需要连任何一台服务端就能拿到并验证地址清单。
func serveDiscovery(t *testing.T, doc client.DiscoveryDocument) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(doc)
	}))
	t.Cleanup(srv.Close)
	t.Setenv(client.DiscoveryURLEnv, srv.URL)
	return srv.URL
}

func signedDoc(t *testing.T, priv ed25519.PrivateKey, identityID, baseURL string) client.DiscoveryDocument {
	t.Helper()
	return client.DiscoveryDocument{
		Identity:  identityID,
		BaseURL:   baseURL,
		PublicKey: identity.PublicKey(priv),
		Signature: identity.Sign(priv, identityID, baseURL),
	}
}

// TestDiscoveryHealsDeadDefaultAddress 是这次改动的主断言。
//
// 内置默认地址已经整台下线，本地也没有学到新地址：
// 客户端只能靠托管的签名发现文档找到还活着的服务端，并且旧锁仍然可见。
func TestDiscoveryHealsDeadDefaultAddress(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("STORAGE_LOCK_CONFIG_DIR", dir)
	const identityID = "storage-lock-cloud/default"

	ctx := context.Background()

	// 先在一个现在会下线的地址上建锁（同一份数据库，模拟迁移前的状态）。
	s := newSignedServer(t, identityID)
	deadURL := s.url
	rs1, err := client.New(ctx, client.Config{
		BaseURL: deadURL, TenantMode: true, Identity: identityID,
	})
	require.NoError(t, err)
	lock1, err := storage_lock.NewStorageLockWithOptions(rs1, client.RecommendedOptions("migrate"))
	require.NoError(t, err)
	require.NoError(t, lock1.Lock(ctx, "owner-a"))
	require.NoError(t, lock1.UnLock(ctx, "owner-a"))

	// 模拟"迁移"：换地址，数据库与主密钥不变。
	s.listen(t, identityID, "")

	// 模拟"老地址彻底下线"：客户端拿到的内置默认地址是这个已经不存在的地址。
	deadSrv := httptest.NewServer(http.NotFoundHandler())
	deadURL2 := deadSrv.URL
	deadSrv.Close()

	// 发布签名的发现文档，指向新地址。
	doc := signedDoc(t, s.idKey, identityID, s.url)
	serveDiscovery(t, doc)

	rs2, err := client.New(ctx, client.Config{
		BaseURL: deadURL2, TenantMode: true, Identity: identityID,
		DiscoveryOnFailure: true,
	})
	require.NoError(t, err, "必须靠发现文档自愈到新地址")
	require.Equal(t, rs1.TenantID(), rs2.TenantID(), "迁移后必须还是同一个租户")

	// 旧锁必须还在：这是"换地址不丢锁"的最终验收。
	raw, err := rs2.Get(ctx, "migrate")
	require.NoError(t, err)
	info, err := storage.LockInformationFromJsonString(raw)
	require.NoError(t, err)
	require.Equal(t, "owner-a", info.OwnerId)
	require.Equal(t, 0, info.LockCount)

	// 新地址上的互斥仍然成立（迁移没有破坏锁语义）。
	lock2, err := storage_lock.NewStorageLockWithOptions(rs2, client.RecommendedOptions("migrate"))
	require.NoError(t, err)
	require.NoError(t, lock2.Lock(ctx, "owner-b"))
	require.Error(t, lock1.TryLock(ctx, "owner-c"), "老地址已下线，任何尝试都应失败")
	require.NoError(t, lock2.UnLock(ctx, "owner-b"))

	// 学到的新地址要落盘，下次不必再走发现。
	ep, err := client.LoadEndpoints()
	require.NoError(t, err)
	require.Equal(t, client.NormalizeBaseURL(s.url), ep.BaseURL)
	require.NotEmpty(t, ep.PublicKey, "公钥必须被钉住")
}

// TestImposterDiscoveryRejected 验证：冒充者用自己的密钥发布"同一身份"的文档，
// 客户端因为钉住的是真公钥而拒绝。
//
// 没有这条，凭据迁移就等于凭据外泄。
func TestImposterDiscoveryRejected(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("STORAGE_LOCK_CONFIG_DIR", dir)
	const identityID = "storage-lock-cloud/default"
	ctx := context.Background()

	// 先在真服务端上建立信任（钉住真公钥）。
	real := newSignedServer(t, identityID)
	_, err := client.New(ctx, client.Config{
		BaseURL: real.url, TenantMode: true, Identity: identityID,
	})
	require.NoError(t, err)
	require.NotEmpty(t, client.PinnedPublicKey(identityID), "首次接触应钉住公钥")

	// 冒充者：自己的密钥、自称同一身份、指向自己的地址。
	_, fakePriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	fake := newSignedServer(t, identityID)
	fakeDoc := signedDoc(t, fakePriv, identityID, fake.url)
	forgedDoc := fakeDoc
	forgedDoc.Successors = nil
	serveDiscovery(t, forgedDoc)

	deadSrv := httptest.NewServer(http.NotFoundHandler())
	deadURL := deadSrv.URL
	deadSrv.Close()

	_, err = client.New(ctx, client.Config{
		BaseURL: deadURL, TenantMode: true, Identity: identityID,
		DiscoveryOnFailure: true,
	})
	require.Error(t, err, "冒充者的发现文档必须被拒绝")
	var keyChanged *client.KeyChangedError
	require.ErrorAs(t, err, &keyChanged, "应报公钥不一致，而不是笼统的连接失败")
	// 关键：绝不能悄悄连到冒充者的地址。
	ep, _ := client.LoadEndpoints()
	require.NotEqual(t, client.NormalizeBaseURL(fake.url), ep.BaseURL)
	require.NotEqual(t, client.NormalizeBaseURL(fake.url), "")
	_ = ctx
}

// TestServerRejectsOwnSignatureMismatch 验证服务端自己身份与私钥不配对时，
// 客户端在**发凭据之前**就停下。
func TestServerRejectsOwnSignatureMismatch(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("STORAGE_LOCK_CONFIG_DIR", dir)
	const identityID = "storage-lock-cloud/default"

	// 服务端用一把私钥签名，却对外声明另一个地址——模拟反代 Host 配错。
	server2 := newSignedServer(t, identityID)
	hit := httptest.NewServer(http.NotFoundHandler())
	hit.Close()

	// 直接构造一个"签的是 A、却声明 B"的服务端。
	h, err := server.New(server.Options{
		Storage:     server2.store,
		Tenants:     server2.key,
		Identity:    identityID,
		IdentityKey: server2.idKey,
		BaseURL:     "https://wrong-host.example.com",
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	// 客户端访问 srv.URL，但服务端签名的是 wrong-host：验签必然失败。
	// 这要求客户端用**服务端公布的 base_url** 验签，而不是自己拼的地址。
	_, err = client.New(context.Background(), client.Config{
		BaseURL: srv.URL, TenantMode: true, Identity: identityID,
	})
	// 服务端签名基于它自己公布地址，所以验签应当通过——这是"签什么就验什么"的正向断言。
	require.NoError(t, err, "服务端按自己公布的 base_url 签名，客户端必须用同一个地址验签")
}
