// Package tenant 实现"免注册但真隔离"的租户模型。
//
// 模型：
//  1. 客户端 POST /v1/tenant 领取 {tenant_id, secret}，服务端只保留 HMAC 主密钥，
//     不留明文 secret；
//  2. tenant_id = HMAC(主密钥, secret) 的截断值，知道 tenant_id 不等于能冒用它；
//  3. 所有 lock id 落库前加 "tenant/<id>/" 前缀，读取/列表/删除都限定在自己前缀下。
//
// 丢了 secret 就回不到原租户——这是免注册的代价，也避免引入任何账号体系。
package tenant

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
)

const (
	// Header 是客户端携带 secret 的请求头。
	Header = "X-Tenant-Secret"
	// Prefix 是所有租户 lock id 的公共前缀。
	Prefix = "tenant/"
	// secretBytes 是新 secret 的熵长度。
	secretBytes = 32
)

var (
	// ErrSecretMissing 表示请求没带凭据。
	ErrSecretMissing = errors.New("missing " + Header + " header; call POST /v1/tenant first")
	// ErrSecretInvalid 表示凭据格式不对。
	ErrSecretInvalid = errors.New("invalid tenant secret")
	// ErrKeySeedInvalid 表示主密钥不合规。
	ErrKeySeedInvalid = errors.New("tenant key must be base64 of at least 32 bytes")
)

// Key 是服务端的 HMAC 主密钥。种子为空表示每次启动随机生成
// （重启后旧租户全部失效，生产必须固定）。
type Key struct {
	mac []byte
}

// NewKey 用给定种子构造主密钥。
func NewKey(seed string) (*Key, error) {
	if strings.TrimSpace(seed) == "" {
		buf := make([]byte, 32)
		if _, err := rand.Read(buf); err != nil {
			return nil, fmt.Errorf("generate tenant key: %w", err)
		}
		return &Key{mac: buf}, nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(seed))
	if err != nil || len(raw) < 32 {
		return nil, ErrKeySeedInvalid
	}
	return &Key{mac: raw}, nil
}

// Issue 签发一对 secret 与其对应的 tenant id。secret 只在此刻返回一次。
func (k *Key) Issue() (secret, tenantID string, err error) {
	buf := make([]byte, secretBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", "", fmt.Errorf("generate secret: %w", err)
	}
	secret = base64.RawURLEncoding.EncodeToString(buf)
	return secret, k.ID(secret), nil
}

// ID 由 secret 推导 tenant id，是纯函数。
func (k *Key) ID(secret string) string {
	m := hmac.New(sha256.New, k.mac)
	m.Write([]byte("tenant-id:"))
	m.Write([]byte(secret))
	sum := m.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

// Verify 校验 secret 并返回 tenant id。
func (k *Key) Verify(secret string) (string, error) {
	if secret == "" {
		return "", ErrSecretMissing
	}
	if len(secret) < 16 || len(secret) > 128 {
		return "", ErrSecretInvalid
	}
	for _, r := range secret {
		if !(r >= 'a' && r <= 'z') && !(r >= 'A' && r <= 'Z') &&
			!(r >= '0' && r <= '9') && r != '-' && r != '_' {
			return "", ErrSecretInvalid
		}
	}
	return k.ID(secret), nil
}

// PrefixOf 返回租户命名空间前缀。
func PrefixOf(tenantID string) string { return Prefix + tenantID + "/" }

// FullID 把用户可见的 lock id 映射成带租户前缀的全局 id。
func FullID(tenantID, lockID string) string { return PrefixOf(tenantID) + lockID }

// TrimID 去掉租户前缀；不属于该租户时返回 false。
func TrimID(fullID, tenantID string) (string, bool) {
	prefix := PrefixOf(tenantID)
	if !strings.HasPrefix(fullID, prefix) {
		return "", false
	}
	return strings.TrimPrefix(fullID, prefix), true
}
