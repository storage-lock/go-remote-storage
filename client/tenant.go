package client

// 零配置租户凭据的自动领取与缓存。
//
// 目标：用户什么都不配就能连上公共服务，但彼此之间仍然是真隔离。
//
// 做法：
//  1. 第一次使用时 POST /v1/tenant 领取 {tenant_id, secret}；
//  2. secret 落盘（0600），之后所有进程复用同一份——这就是"同一用户的多个
//     Agent 自动共享同一个命名空间"的机制；
//  3. 丢了 secret 就回不到原租户，所以落盘而不是只放内存；
//  4. 文件按服务端地址区分，换服务端不会串味。
//
// 文件路径不按进程隔离：整台机器上所有 Agent 都读同一份，天然共享命名空间。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	remote "github.com/storage-lock/go-remote-storage"
	"github.com/storage-lock/go-remote-storage/identity"
	"github.com/storage-lock/go-remote-storage/tenant"
)

// TenantIDFile 返回某个服务端对应的凭据文件路径。
//
// ⚠️ 这里刻意按"服务端身份"而不是"字面 URL"来命名。
//
// 早先的实现是 sha256(原始 URL)，这带来一个隐蔽的灾难：
//   - `https://locks.example.com` 与 `https://locks.example.com:443`
//     或末尾多一个 `/`，会得出**不同**的文件名；
//   - 服务端迁移域名后，客户端会在新 URL 下**静默领取一个新租户**，
//     之前所有锁都"消失"了——而用户看不出任何错误。
//
// 现在先做 URL 规范化（去默认端口、去末尾斜杠、统一小写 host），
// 让明显等价的写法落到同一个文件。
//
// 注意：跨域名迁移仍然会换文件名。那需要走 CredentialIdentity —— 见
// identity.go，凭据可以被"钉"在一个与服务端位置无关的身份上。
func TenantIDFile(baseURL string) (string, error) {
	return TenantIDFileByIdentity(DefaultIdentity + "|" + NormalizeBaseURL(baseURL))
}

// TenantIDFileByIdentity 返回按 **身份** 命名的凭据文件路径。
//
// 地址变了、身份不变 → 同一个文件 → 同一个租户 → 锁还在。
// 身份里的 `/` 等字符会被转义成安全的文件名。
func TenantIDFileByIdentity(identity string) (string, error) {
	id := strings.TrimSpace(identity)
	if id == "" {
		id = DefaultIdentity
	}
	// 先做可读的清洗，再拼短哈希保证唯一（清洗可能把不同身份映射到一起）。
	safe := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		case r == '-' || r == '_' || r == '.':
			return r
		default:
			return '-'
		}
	}, id)
	if len(safe) > 48 {
		safe = safe[:48]
	}
	tag := urlTag(id)
	dir, err := configDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "tenant-"+safe+"-"+tag+".secret"), nil
}

func urlTag(normalizedURL string) string {
	sum := sha256.Sum256([]byte(normalizedURL))
	return base64.RawURLEncoding.EncodeToString(sum[:8])
}

// NormalizeBaseURL 规范化服务端地址。
//
// 实现放在 identity 包：服务端签名与客户端验签必须对完全相同的字符串做，
// 两份实现迟早会漂移，那会被误报成"身份被冒充"。
func NormalizeBaseURL(raw string) string { return identity.NormalizeBaseURL(raw) }

// configDir 返回凭据目录，遵守 XDG 与 STORAGE_LOCK_CONFIG_DIR 覆盖。
func configDir() (string, error) {
	if v := strings.TrimSpace(os.Getenv("STORAGE_LOCK_CONFIG_DIR")); v != "" {
		return v, nil
	}
	if v := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); v != "" {
		return filepath.Join(v, "storage-lock"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("remote storage: locate home dir for tenant secret: %w", err)
	}
	return filepath.Join(home, ".config", "storage-lock"), nil
}

// LoadTenantSecret 读取已保存的 secret；不存在时返回空串。
func LoadTenantSecret(path string) (string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("remote storage: read tenant secret: %w", err)
	}
	return strings.TrimSpace(string(data)), nil
}

// SaveTenantSecret 原子地把 secret 写到路径，权限 0600。
func SaveTenantSecret(path, secret string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("remote storage: create tenant secret dir: %w", err)
	}
	// 先写临时文件再 rename：并发首次使用（多个 Agent 同时启动）时，
	// 读取方要么看到完整文件要么看不到，不会读到半截内容。
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tenant-*.tmp")
	if err != nil {
		return fmt.Errorf("remote storage: create temp tenant secret: %w", err)
	}
	defer func() {
		_ = os.Remove(tmp.Name())
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("remote storage: chmod tenant secret: %w", err)
	}
	if _, err := tmp.WriteString(secret + "\n"); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("remote storage: write tenant secret: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("remote storage: close tenant secret: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("remote storage: install tenant secret: %w", err)
	}
	return nil
}

// IssueTenant 向服务端领取一份新凭据。
func IssueTenant(ctx context.Context, httpClient *http.Client, baseURL string) (remote.TenantResponse, error) {
	var out remote.TenantResponse
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+remote.RouteTenant, bytes.NewReader(nil))
	if err != nil {
		return out, fmt.Errorf("remote storage: build tenant request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return out, fmt.Errorf("remote storage: issue tenant: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return out, fmt.Errorf("remote storage: issue tenant: http %d: %s",
			resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, fmt.Errorf("remote storage: decode tenant response: %w", err)
	}
	if out.Secret == "" {
		return out, errors.New("remote storage: server returned an empty tenant secret")
	}
	return out, nil
}

// FetchTenantID 用已有的 secret 向服务端换取 tenant_id。
//
// 为什么需要：凭据文件里只存 secret（那是唯一秘密），但日志/诊断需要 tenant_id。
// tenant_id 由服务端主密钥派生，客户端算不出来，只能问服务端。
//
// 复用 POST /v1/tenant 的鉴权语义：带上 secret 时服务端不签发新的，
// 而是回显该 secret 对应的 tenant_id。
func FetchTenantID(ctx context.Context, httpClient *http.Client, baseURL, secret string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+remote.RouteTenant, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set(tenant.Header, secret)
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("remote storage: fetch tenant id: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("remote storage: fetch tenant id: http %d: %s",
			resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out remote.TenantResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("remote storage: decode tenant response: %w", err)
	}
	return out.TenantID, nil
}
