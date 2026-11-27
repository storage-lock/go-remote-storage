package identity_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/storage-lock/go-remote-storage/identity"
	"github.com/stretchr/testify/require"
)

// TestSignVerifyRoundTrip 是最基本的一致性：签出的东西必须能被同一把公钥验过。
func TestSignVerifyRoundTrip(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	const id = "storage-lock-cloud/default"
	const base = "https://locks.example.com"

	pub := identity.PublicKey(priv)
	require.NotEmpty(t, pub)
	sig := identity.Sign(priv, id, base)
	require.NotEmpty(t, sig)
	require.NoError(t, identity.Verify(pub, id, base, sig))
}

// TestVerifyBindsAddress 锁住"地址被签进去"这条：
// 否则攻击者可以保留身份、只把地址换成自己的域名。
func TestVerifyBindsAddress(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := identity.PublicKey(priv)
	sig := identity.Sign(priv, "svc", "https://good.example.com")

	require.NoError(t, identity.Verify(pub, "svc", "https://good.example.com", sig))
	err = identity.Verify(pub, "svc", "https://evil.example.com", sig)
	require.ErrorIs(t, err, identity.ErrSignatureInvalid, "换地址必须验签失败")
}

// TestVerifyBindsIdentity 身份字符串被改动也必须失败。
func TestVerifyBindsIdentity(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := identity.PublicKey(priv)
	sig := identity.Sign(priv, "svc", "https://a.example.com")
	require.ErrorIs(t, identity.Verify(pub, "other-svc", "https://a.example.com", sig),
		identity.ErrSignatureInvalid)
}

// TestImposterCannotForgeWithOwnKey 是最核心的安全断言：
// 冒充者用自己的密钥对自称同一身份，客户端的钉住公钥必须验不过。
func TestImposterCannotForgeWithOwnKey(t *testing.T) {
	_, realPriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, fakePriv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	realPub := identity.PublicKey(realPriv)
	fakePub := identity.PublicKey(fakePriv)

	forged := identity.Sign(fakePriv, "storage-lock-cloud/default", "https://evil.example.com")
	require.ErrorIs(t, identity.Verify(realPub, "storage-lock-cloud/default",
		"https://evil.example.com", forged), identity.ErrSignatureInvalid,
		"冒充者用自己密钥签的身份必须验不过真公钥")

	// 反向确认：冒充者自己的公钥能验过自己的签名——这正说明公钥钉住是必要的。
	require.NoError(t, identity.Verify(fakePub, "storage-lock-cloud/default",
		"https://evil.example.com", forged))
}

// TestNormalizationMustNotBreakSignature 锁住"写法不同但地址等价"的情况：
// 运维写 https://a.b/，客户端拿到 https://a.b，签名必须仍然有效。
func TestNormalizationMustNotBreakSignature(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := identity.PublicKey(priv)
	sig := identity.Sign(priv, "svc", "https://LOCKS.example.com:443/")

	for _, variant := range []string{
		"https://locks.example.com",
		"https://locks.example.com/",
		"https://LOCKS.example.com:443",
		"https://locks.example.com:443/",
	} {
		require.NoError(t, identity.Verify(pub, "svc", variant, sig), "写法 %q 应仍验签通过", variant)
	}
}

// TestLoadOrCreatePersistsKey 验证密钥落盘后重启拿到的是同一把。
func TestLoadOrCreatePersistsKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "identity.key")

	priv1, _, err := identity.LoadOrCreate(path)
	require.NoError(t, err)
	priv2, _, err := identity.LoadOrCreate(path)
	require.NoError(t, err)
	require.Equal(t, identity.PublicKey(priv1), identity.PublicKey(priv2),
		"重启后身份公钥必须稳定，否则客户端钉住的值全部失效")

	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "私钥必须 0600")

	// 空路径 = 不启用签名（老部署兼容）。
	priv3, _, err := identity.LoadOrCreate("")
	require.NoError(t, err)
	require.Nil(t, priv3)
}

// TestLoadOrCreateRejectsGarbage 验证损坏的密钥文件不被静默替换成新密钥。
//
// 这一点很重要：静默换密钥等于让所有客户端钉住的公钥失效，
// 而且运维不会收到任何信号。
func TestLoadOrCreateRejectsGarbage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "identity.key")
	require.NoError(t, os.WriteFile(path, []byte("not-base64"), 0o600))

	_, _, err := identity.LoadOrCreate(path)
	require.ErrorIs(t, err, identity.ErrKeyInvalid)
}
