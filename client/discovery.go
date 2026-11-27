package client

// 地址发现：解决"内置默认地址会过时"这件事。
//
// ## 问题
//
// 客户端凭据绑在身份上（换地址不丢锁），但客户端出发前仍要回答一个问题：
// **现在该连哪个地址？**
//
//   - 内置默认地址是编译进二进制的常量，服务端迁机房后就过时了；
//   - 老地址整台机器下线、域名到期时，连"重定向"都做不到；
//   - 让用户手工改 --dsn，等于把运维负担推给每个 Agent。
//
// ## 解法：一条"地址变了、身份没变"的签名通道
//
// 客户端按以下顺序拿候选地址，任何一个连上并验签通过就采用：
//
//	1. --dsn / STORAGE_LOCK_CLOUD_URL            用户显式指定，不再做发现
//	2. ~/.config/storage-lock/endpoints.json     上次学到的最新地址
//	3. 内置默认地址                                随二进制发布的常量
//	4. 内置签名的发现文档                          托管在公开仓库/CDN 上
//	5. STORAGE_LOCK_DISCOVERY_URL                自建发现文档（私有部署）
//
// 4 是关键：它不依赖任何一台"还活着"的服务端，托管在 GitHub/jsDelivr 这类
// 不易同时挂掉的公共位置。即使这些位置被攻破，客户端也验不过签名——
// 伪造的地址清单只会被丢弃，不会让客户端把 secret 发给攻击者。
//
// ## 验签规则（不可放宽）
//
// 客户端把身份公钥**钉住**在 endpoints.json 里（TOFU，首次信任）：
//
//   - 首次接触某个身份：接受服务端公布的公钥并钉住；
//   - 之后：每一份文档、每一个候选地址都必须由这把公钥验证通过，
//     公钥变了就拒绝，并明确告诉用户"要么是迁移要么是冒充"。
//
// 没有这一条，凭据迁移就等于凭据外泄：冒充者只要自称同一个 identity
// 就能把 secret 收走。
//
// ## 与服务端重定向的关系
//
// 老地址还活着时，服务端直接 308 到新地址最省事，客户端无需任何改动
// （Go 的 http.Client 会保留自定义头与请求体，已实测）。发现文档处理的是
// "老地址已经没了"这种情况。

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/storage-lock/go-remote-storage/identity"
)

const (
	// DiscoveryURLEnv 覆盖或追加自建发现文档地址（逗号分隔）。
	DiscoveryURLEnv = "STORAGE_LOCK_DISCOVERY_URL"

	// BuiltinDiscoveryURL 是随二进制发布的签名发现文档。
	//
	// 用 jsDelivr 而不是 raw.githubusercontent.com：后者在部分国内网络下会
	// 超时（实测 8s 只收到 6.9KB），jsDelivr 走多 CDN 更稳。
	// 两个地址都试，任一可用即可。
	BuiltinDiscoveryURL = "https://cdn.jsdelivr.net/gh/storage-lock/go-remote-storage@main/deploy/discovery.json"

	// BackupDiscoveryURL 是内置发现文档的备用托管位置。
	BackupDiscoveryURL = "https://raw.githubusercontent.com/storage-lock/go-remote-storage/main/deploy/discovery.json"

	// discoveryTimeout 是单次发现文档请求的超时。
	//
	// 发现不是关键路径上的必需动作（主地址能连就不做），所以给得比常规请求短：
	// 让"地址确实挂了"尽快暴露，而不是让 Agent 卡在这里。
	discoveryTimeout = 5 * time.Second
)

// DiscoveryDocument 是发现文档（与服务端 /v1/discovery 同构）。
//
// 单独定义一份而不是复用 remote.DiscoveryResponse：
// 文档可能被托管在任意静态位置，字段只应包含"验证地址"所需的最小集合，
// 多余字段一概不解析。
type DiscoveryDocument struct {
	Identity   string              `json:"identity"`
	BaseURL    string              `json:"base_url"`
	PublicKey  string              `json:"public_key"`
	Signature  string              `json:"signature"`
	Successors []DiscoveryEndpoint `json:"successors,omitempty"`
	UpdatedAt  string              `json:"updated_at,omitempty"`
	Note       string              `json:"note,omitempty"`
}

// DiscoveryEndpoint 是文档里的一个候选地址。
type DiscoveryEndpoint struct {
	BaseURL   string `json:"base_url"`
	Signature string `json:"signature"`
	Note      string `json:"note,omitempty"`
}

// discoveryURLs 返回要尝试的发现文档地址。
//
// 显式设置 STORAGE_LOCK_DISCOVERY_URL 时**只**用显式地址：
// 自建/内网部署不该因为公网内置地址超时而多等几秒，
// 更重要的是——显式配置应该让运维能完全控制客户端去哪里取地址。
func discoveryURLs() []string {
	if v := strings.TrimSpace(os.Getenv(DiscoveryURLEnv)); v != "" {
		var out []string
		for _, u := range strings.Split(v, ",") {
			if u = strings.TrimSpace(u); u != "" {
				out = append(out, u)
			}
		}
		return out
	}
	return []string{BuiltinDiscoveryURL, BackupDiscoveryURL}
}

// FetchDiscovery 从指定位置拉一份发现文档（不验签，验签见 VerifyDiscovery）。
func FetchDiscovery(ctx context.Context, httpClient *http.Client, url string) (*DiscoveryDocument, error) {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: discoveryTimeout}
	}
	ctx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return nil, fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var doc DiscoveryDocument
	dec := json.NewDecoder(io.LimitReader(resp.Body, 64<<10))
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decode discovery document: %w", err)
	}
	return &doc, nil
}

// Verdict 是一次发现文档验证的结果。
type Verdict int

const (
	// VerdictFirstContact 表示本地还没钉住该身份的公钥：这次会钉住文档里的公钥（TOFU）。
	VerdictFirstContact Verdict = iota
	// VerdictVerified 表示文档由已钉住的公钥验证通过。
	VerdictVerified
	// VerdictKeyChanged 表示文档声明的公钥与钉住的不一致：必须拒绝。
	VerdictKeyChanged
	// VerdictIdentityMismatch 表示文档声明的身份与期望不同：必须拒绝。
	VerdictIdentityMismatch
	// VerdictUnsigned 表示文档没有签名：无法验证，不能用于迁移。
	VerdictUnsigned
)

// KeyChangedError 是"钉住的公钥变了"——这既不一定是攻击，也可能是运维迁移了服务端。
//
// 必须让用户自己判断：静默接受等于把 TOFU 变成"永远信任下一个到来的公钥"。
type KeyChangedError struct {
	Identity  string
	PinnedKey string
	GivenKey  string
	Source    string
}

func (e *KeyChangedError) Error() string {
	return fmt.Sprintf(
		"remote storage: 身份 %q 的公钥与本地钉住的不一致（来源 %s）。\n"+
			"  钉住: %s\n"+
			"  本次: %s\n"+
			"如果服务端确实重新生成过身份密钥：确认新密钥可信后，删除 %s 再重试。\n"+
			"如果不是：有人正在冒充该服务，绝对不要继续。",
		e.Identity, e.Source, e.PinnedKey, e.GivenKey, endpointsFilePathOrPlaceholder())
}

// Verify 按 TOFU 规则验证一份发现文档。
//
// 返回 Verdict 与"应当钉住的公钥"（仅在 FirstContact 时非空）。
func Verify(doc *DiscoveryDocument, wantIdentity string, pinnedKey string, source string) (Verdict, string, error) {
	if doc == nil {
		return VerdictUnsigned, "", fmt.Errorf("remote storage: empty discovery document from %s", source)
	}
	if !strings.EqualFold(strings.TrimSpace(doc.Identity), strings.TrimSpace(wantIdentity)) {
		return VerdictIdentityMismatch, "", fmt.Errorf(
			"remote storage: 发现文档 %s 声明身份 %q，与期望的 %q 不一致；已拒绝",
			source, doc.Identity, wantIdentity)
	}
	if doc.PublicKey == "" || doc.Signature == "" {
		return VerdictUnsigned, "", fmt.Errorf(
			"remote storage: 发现文档 %s 没有签名，无法确认地址属于 %q；已拒绝",
			source, wantIdentity)
	}
	if err := identity.Verify(doc.PublicKey, doc.Identity, doc.BaseURL, doc.Signature); err != nil {
		return VerdictUnsigned, "", fmt.Errorf(
			"remote storage: 发现文档 %s 自签名校验失败（%v）；已拒绝", source, err)
	}
	pinnedKey = strings.TrimSpace(pinnedKey)
	if pinnedKey == "" {
		// 首次接触：钉住这份公钥。之后所有地址都必须由它签出来。
		return VerdictFirstContact, doc.PublicKey, nil
	}
	if pinnedKey != doc.PublicKey {
		return VerdictKeyChanged, "", &KeyChangedError{
			Identity: doc.Identity, PinnedKey: pinnedKey, GivenKey: doc.PublicKey, Source: source,
		}
	}
	return VerdictVerified, "", nil
}

// CandidateEndpoints 从文档里取出所有通过验签的地址（含 base_url 与 successors）。
//
// 验签用的是"已钉住的公钥"（首次接触时用刚钉住的那把）。任何一行验不过就跳过：
// 一份文档里混入恶意地址是攻击者最容易尝试的手法。
func CandidateEndpoints(doc *DiscoveryDocument, publicKey string) []string {
	if doc == nil || publicKey == "" {
		return nil
	}
	var out []string
	add := func(baseURL, sig string) {
		baseURL = identity.NormalizeBaseURL(baseURL)
		if baseURL == "" {
			return
		}
		if err := identity.Verify(publicKey, doc.Identity, baseURL, sig); err != nil {
			return
		}
		out = append(out, baseURL)
	}
	add(doc.BaseURL, doc.Signature)
	for _, s := range doc.Successors {
		add(s.BaseURL, s.Signature)
	}
	return out
}

// DiscoverAddresses 依次尝试所有发现渠道，返回验签通过的候选地址。
//
// 全部失败时返回汇总错误：排障时需要知道"试了哪些位置、各自为什么不行"。
func DiscoverAddresses(ctx context.Context, wantIdentity, pinnedKey string, httpClient *http.Client) (addrs []string, newPin string, errs []error) {
	for _, url := range discoveryURLs() {
		doc, err := FetchDiscovery(ctx, httpClient, url)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", url, err))
			continue
		}
		verdict, pin, verr := Verify(doc, wantIdentity, pinnedKey, url)
		if verr != nil {
			errs = append(errs, verr)
			continue
		}
		if verdict == VerdictFirstContact {
			// 钉住之后，用新公钥验证文档里每一行地址。
			newPin = pin
			pinnedKey = pin
		}
		cands := CandidateEndpoints(doc, pinnedKey)
		if len(cands) == 0 {
			errs = append(errs, fmt.Errorf("%s: 文档已验签但没有可用的地址", url))
			continue
		}
		return cands, newPin, nil
	}
	return nil, "", errs
}
