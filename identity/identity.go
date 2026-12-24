// Package identity 解决"地址会变"链条上最容易漏掉的一环：**服务端身份怎么被信任**。
//
// ## 问题
//
// 客户端为了让"换地址不丢锁"，改成按 **身份** 而不是按 URL 保存凭据
// （见 client/endpoints.go）。于是客户端必须判断"这个新地址是不是同一个身份"。
// 如果只相信服务端在 capabilities 里自称的 identity，就有个致命漏洞：
//
//	域名被劫持 / DNS 被污染 → 攻击者起个服务自称同一个 identity
//	→ 客户端复用同一份 secret 去连它 → secret 被对方拿走
//
// 记住：identity 是**公开的**（它写在文档里），任何人都能自称。
// 所以"自称"必须能被验证，否则凭据迁移就等于凭据外泄。
//
// ## 解法
//
// 服务端持有一对长期 Ed25519 密钥（identity key），对所有公开响应签名：
//
//	signature = Ed25519(privateKey, "storage-lock-identity/v1:" + identity)
//
// 客户端首次连上时把公钥**钉住**（TOFU，写进 endpoints.json），之后每次连接
// 都要求签名校验通过；公钥变了就拒绝，并给出可行动的报错。
//
// 这样即使身份文案被冒充，冒充者也拿不到私钥，验签必然失败。
//
// ## 边界
//
// TOFU 的第一次仍然是信任假设：第一次就连到冒充者的机器，公钥会被钉成冒充者的。
// 这无法靠代码消除，只能靠分发渠道可信（服务端地址由用户/运维显式提供，
// 本项目不内置任何公共托管地址）。需要更强保证时把 expected public key
// 直接写进配置 / 包进安装包。
package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// SignedPrefix 是签名覆盖的域分隔前缀。
//
// 加上版本与固定前缀，避免"同一个私钥签别的东西"被拿来当身份签名复用。
const SignedPrefix = "storage-lock-identity/v1:"

// ErrKeyInvalid 表示密钥材料不是合法的 Ed25519 私钥。
var ErrKeyInvalid = errors.New("identity key must be base64 of a 64-byte ed25519 private key")

// LoadOrCreate 读取种子文件里的私钥；文件不存在时生成一份并原子落盘（0600）。
//
// 生成失败或落盘失败都要报错：一个"每次启动都换密钥"的服务端会让所有客户端
// 的钉住公钥失效，那等于把迁移能力变成了一次性故障。
func LoadOrCreate(seedFile string) (ed25519.PrivateKey, string, error) {
	if strings.TrimSpace(seedFile) == "" {
		// 空路径 = 不启用身份签名（老部署兼容）。调用方自行决定是否告警。
		return nil, "", nil
	}
	if raw, err := os.ReadFile(seedFile); err == nil {
		key, perr := parsePrivateKey(string(raw))
		if perr != nil {
			return nil, "", fmt.Errorf("read identity key %s: %w", seedFile, perr)
		}
		return key, filepath.Clean(seedFile), nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, "", fmt.Errorf("read identity key %s: %w", seedFile, err)
	}

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, "", fmt.Errorf("generate identity key: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(seedFile), 0o700); err != nil {
		return nil, "", fmt.Errorf("create identity key dir: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(seedFile), ".identity-*.tmp")
	if err != nil {
		return nil, "", fmt.Errorf("create temp identity key: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return nil, "", err
	}
	if _, err := tmp.WriteString(base64.StdEncoding.EncodeToString(priv) + "\n"); err != nil {
		_ = tmp.Close()
		return nil, "", err
	}
	if err := tmp.Close(); err != nil {
		return nil, "", err
	}
	if err := os.Rename(tmp.Name(), seedFile); err != nil {
		return nil, "", err
	}
	return priv, filepath.Clean(seedFile), nil
}

// ParsePrivateKey 解析 base64 编码的 Ed25519 私钥。
func parsePrivateKey(raw string) (ed25519.PrivateKey, error) {
	s := strings.TrimSpace(raw)
	// 允许文件里带注释行，便于运维标注"这是哪台机器的 identity key"。
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		for _, line := range strings.Split(s, "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			s = line
			break
		}
	}
	buf, err := base64.StdEncoding.DecodeString(s)
	if err != nil || len(buf) != ed25519.PrivateKeySize {
		return nil, ErrKeyInvalid
	}
	return ed25519.PrivateKey(buf), nil
}

// ParsePrivateKeyBase64 是 ParsePrivateKey 的导出版本，供配置直接给种子使用。
func ParsePrivateKeyBase64(raw string) (ed25519.PrivateKey, error) { return parsePrivateKey(raw) }

// PublicKey 返回公钥的 base64 表示（客户端钉住的就是这个字符串）。
func PublicKey(priv ed25519.PrivateKey) string {
	if len(priv) != ed25519.PrivateKeySize {
		return ""
	}
	return base64.StdEncoding.EncodeToString(priv.Public().(ed25519.PublicKey))
}

// message 是签名覆盖的内容：身份 + 该身份对外公布的地址。
//
// 把地址也签进去是关键：discovery 文档会告诉客户端"以后请用这个地址"，
// 如果地址不在签名范围内，攻击者就能把 successor 改成自己的域名——
// 客户端连过去后仍然要验签，但"连过去"这个动作本身已经把 secret 发出去了。
// baseURL 为空表示服务端不公布自己地址（只声明身份），签名范围相应缩短。
//
// 地址先规范化：`https://a.b` 与 `https://a.b:443/` 必须产生同一个签名，
// 否则客户端与运维各写一种写法就会验签失败，那才是最容易被误判成"被冒充"的坑。
func message(identityID, baseURL string) []byte {
	if baseURL == "" {
		return []byte(SignedPrefix + identityID)
	}
	return []byte(SignedPrefix + identityID + "\n" + NormalizeBaseURL(baseURL))
}

// NormalizeBaseURL 规范化服务端地址：
//   - 去掉末尾斜杠（`https://a.b/` 与 `https://a.b` 等价）
//   - 去掉协议的默认端口（http:80 / https:443）
//   - 小写化 scheme 与 host（路径与查询保持原样）
//
// 规范化失败（无法解析）时原样返回，让后续流程报出真实错误。
// 客户端与服务端共用这一份实现——签名与验签必须对同一个字符串做。
func NormalizeBaseURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return s
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return strings.TrimRight(s, "/")
	}
	u.Scheme = strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (u.Scheme == "https" && port == "443") || (u.Scheme == "http" && port == "80") {
		port = ""
	}
	if port != "" {
		u.Host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		// IPv6 无端口时也要方括号
		u.Host = "[" + host + "]"
	} else {
		u.Host = host
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = ""
	return u.String()
}

// Sign 对身份与对外地址做签名。priv 为空时返回空串（表示"本服务不声明可验证身份"）。
func Sign(priv ed25519.PrivateKey, identityID, baseURL string) string {
	if len(priv) != ed25519.PrivateKeySize || identityID == "" {
		return ""
	}
	return base64.StdEncoding.EncodeToString(ed25519.Sign(priv, message(identityID, baseURL)))
}

// Verify 校验签名。baseURL 必须与服务端签名时使用的一致（空串表示未公布地址）。
// 公钥或签名为空时返回 ErrNotVerifiable，调用方据此区分
// "服务端没提供可验证身份（降级兼容）"与"签名不对（必须拒绝）"。
func Verify(publicKeyB64, identityID, baseURL, signatureB64 string) error {
	publicKeyB64 = strings.TrimSpace(publicKeyB64)
	signatureB64 = strings.TrimSpace(signatureB64)
	if publicKeyB64 == "" || signatureB64 == "" {
		return ErrNotVerifiable
	}
	pub, err := base64.StdEncoding.DecodeString(publicKeyB64)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: malformed public key", ErrSignatureInvalid)
	}
	sig, err := base64.StdEncoding.DecodeString(signatureB64)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("%w: malformed signature", ErrSignatureInvalid)
	}
	if !ed25519.Verify(ed25519.PublicKey(pub), message(identityID, baseURL), sig) {
		return ErrSignatureInvalid
	}
	return nil
}

var (
	// ErrNotVerifiable 表示服务端没有提供可验证身份（老版本兼容路径）。
	ErrNotVerifiable = errors.New("identity: server did not provide a verifiable identity")
	// ErrSignatureInvalid 表示签名校验失败——这是"连错服务"，必须拒绝。
	ErrSignatureInvalid = errors.New("identity: declared identity is not signed by the expected key")
)
