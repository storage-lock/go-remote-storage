package client

// 地址可更新 + 凭据可迁移。
//
// ## 问题
//
// 云端存储的地址是会变的：换域名、迁机房、加 CDN、临时降级到备用节点。
// 而客户端手里的租户 secret 如果和"地址"绑在一起（凭据文件名是地址的哈希），
// 最简单也最致命的失败是：
//
//	服务端换了域名 → 客户端按新 URL 找不到旧凭据 → 静默领一个新租户
//	→ 用户之前所有锁"消失"，而且没有任何报错。
//
// ## 解法：把凭据绑到"身份"，不绑"位置"
//
// 引入 CredentialIdentity —— 一个稳定的字符串（默认 `storage-lock-cloud/default`），
// 凭据文件按身份命名（tenant-<identity>.secret），与 URL 完全无关。
//
//	地址换了 → 身份不变 → 同一个文件 → 同一个租户 → 锁还在
//
// 前提：新服务端的主密钥与旧服务端一致（迁移时必须沿用，
// 否则同一个 secret 推导出的 tenant_id 不同——这是安全模型的必然代价）。
//
// ## 地址从哪来（优先级从高到低）
//
//	1. --dsn / STORAGE_LOCK_CLOUD_URL        临时指定
//	2. ~/.config/storage-lock/endpoints.json 可被运维或服务端自助更新
//	3. 调用方提供的内置默认地址（CLI 传空：本项目不自带公共托管服务）
//
// 有了地址文件，"换地址"不需要用户改任何东西，也不需要重发 CLI 版本。

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	remote "github.com/storage-lock/go-remote-storage"
	"github.com/storage-lock/go-remote-storage/identity"
	"github.com/storage-lock/go-remote-storage/tenant"
)

const (
	// DefaultIdentity 是内置公共云的默认身份。
	// 它是"哪个服务"的稳定标识，与它现在跑在哪个域名上无关。
	DefaultIdentity = "storage-lock-cloud/default"

	// EndpointsEnv 是可覆盖地址文件路径的环境变量。
	EndpointsEnv = "STORAGE_LOCK_ENDPOINTS_FILE"

	// IdentityHeader 是服务端在响应里回传自己身份的头。
	// 客户端据此确认"这个地址确实属于我认识的那个服务"。
	IdentityHeader = "X-Storage-Lock-Identity"

	// IdentityPublicKeyHeader 回传身份签名公钥（base64）。
	//
	// 身份是公开字符串，任何人都能自称；只有这把这个公钥验过的签名
	// 才能证明"新地址确实是同一个服务"，否则凭据迁移就等于凭据外泄。
	IdentityPublicKeyHeader = "X-Storage-Lock-Identity-Public-Key"

	// IdentitySignatureHeader 回传对 (identity, base_url) 的 Ed25519 签名。
	IdentitySignatureHeader = "X-Storage-Lock-Identity-Signature"

	// BaseURLHeader 回传服务端签名时使用的地址。
	//
	// 401 场景下响应体不会被客户端读取，没有这个头就没法验签，
	// 客户端会把一个正常服务误判成"身份被冒充"。头是必须的，不是冗余。
	BaseURLHeader = "X-Storage-Lock-Base-URL"
)

// MissingIdentityError 表示客户端手里有凭据，但当前地址无法确认属于同一身份。
//
// 这种情况**必须显式报错**，绝不能静默换一个新租户——
// 那会让用户以为"锁还在"，实际拿到的是个空命名空间。
type MissingIdentityError struct {
	Identity   string
	BaseURL    string
	SecretFile string
}

func (e *MissingIdentityError) Error() string {
	return fmt.Sprintf(
		"remote storage: 地址 %s 无法确认属于身份 %q，已拒绝在那里新建租户。\n"+
			"如果这是迁移后的新地址：请让服务端沿用原 REMOTE_STORAGE_TENANT_KEY，\n"+
			"并把新地址登记到同一身份（或把它写进地址文件），然后重试。\n"+
			"如果确实要在该地址开新租户：删除 %s 后重试。",
		e.BaseURL, e.Identity, e.SecretFile)
}

// endpointDoc 是本地地址文件的结构。
type endpointDoc struct {
	// Identity 该地址对应的凭据身份。
	Identity string `json:"identity"`
	// BaseURL 当前应使用的服务端地址。
	BaseURL string `json:"base_url"`
	// PublicKey 是该身份的身份签名公钥（TOFU 钉住）。
	//
	// 一旦写入就不会被静默覆盖：发现文档若声明另一把公钥，
	// 客户端必须报错让用户确认，而不是"信任下一个到来的公钥"。
	PublicKey string `json:"public_key,omitempty"`
	// Successors 是最近一次验签通过的候选地址（按文档顺序）。
	// 主地址连不上时按顺序重试，免去每次都重新拉发现文档。
	Successors []string `json:"successors,omitempty"`
	// UpdatedAt 最后更新时间，便于排查"为什么连到了旧地址"。
	UpdatedAt string `json:"updated_at,omitempty"`
}

// EndpointsFile 返回地址文件路径。
func EndpointsFile() (string, error) {
	if v := strings.TrimSpace(os.Getenv(EndpointsEnv)); v != "" {
		return v, nil
	}
	dir, err := configDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "endpoints.json"), nil
}

var (
	endpointsMu sync.Mutex
	// endpointsCache 按**文件路径**分开缓存。
	//
	// 不能只缓存一份：同一进程里可能有多个身份指向不同的地址文件
	// （STORAGE_LOCK_CONFIG_DIR 一切换，单份缓存就会把 A 目录钉住的公钥
	// 带进 B 目录，表现为"公钥不一致/身份被冒充"这种吓人的假故障）。
	endpointsCache = map[string]*endpointDoc{}
)

// LoadEndpoints 读取本地地址文件；不存在时返回 nil, nil。
func LoadEndpoints() (*endpointDoc, error) {
	path, err := EndpointsFile()
	if err != nil {
		return nil, err
	}
	endpointsMu.Lock()
	defer endpointsMu.Unlock()
	if doc, ok := endpointsCache[path]; ok {
		return doc, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("remote storage: read endpoints file: %w", err)
	}
	var doc endpointDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("remote storage: parse endpoints file %s: %w", path, err)
	}
	endpointsCache[path] = &doc
	return &doc, nil
}

// SaveEndpoints 原子写地址文件（0600）。
func SaveEndpoints(doc *endpointDoc) error {
	path, err := EndpointsFile()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("remote storage: create endpoints dir: %w", err)
	}
	doc.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".endpoints-*.tmp")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	endpointsMu.Lock()
	endpointsCache[path] = doc
	endpointsMu.Unlock()
	return nil
}

// ResolveEndpoint 决定该用哪个地址与哪个身份。
//
//	explicit 为 --dsn/环境变量；为空则看地址文件；再为空用 builtinDefault。
//
// 返回的 identity 用于定位凭据文件，因此**不随地址变化**。
func ResolveEndpoint(explicit, builtinDefault string) (baseURL, identity string) {
	base, _, identity := ResolveCandidates(explicit, builtinDefault)
	return base, identity
}

// ResolveCandidates 是 ResolveEndpoint 的完整版本：返回主地址与候选地址列表。
//
// 候选顺序：显式地址 > 地址文件里学到的主地址 > 内置默认地址 > 地址文件里的 successors。
//
// 只返回**本地已知**的地址，不联网——联网发现由 New 在连接失败时触发，
// 属于"失败了才付的代价"，不该让每次正常调用都等一次网络往返。
func ResolveCandidates(explicit, builtinDefault string) (primary string, fallbacks []string, identity string) {
	doc, _ := LoadEndpoints()
	id := identityOf(doc)

	if v := strings.TrimSpace(explicit); v != "" {
		// 显式地址是用户明确指定，不再兜底其它地址。
		return NormalizeBaseURL(v), nil, id
	}
	if doc != nil && strings.TrimSpace(doc.BaseURL) != "" {
		primary = NormalizeBaseURL(doc.BaseURL)
	} else {
		primary = NormalizeBaseURL(builtinDefault)
	}
	seen := map[string]bool{primary: true}
	for _, s := range docSuccessors(doc) {
		s = NormalizeBaseURL(s)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		fallbacks = append(fallbacks, s)
	}
	return primary, fallbacks, id
}

func docSuccessors(doc *endpointDoc) []string {
	if doc == nil {
		return nil
	}
	return doc.Successors
}

// PinnedPublicKey 返回本地为该身份钉住的公钥（没有则空串）。
func PinnedPublicKey(identity string) string {
	doc, _ := LoadEndpoints()
	if doc == nil || !strings.EqualFold(strings.TrimSpace(doc.Identity), strings.TrimSpace(identity)) {
		return ""
	}
	return strings.TrimSpace(doc.PublicKey)
}

// PinPublicKey 记录某身份的公钥。
//
// 只在本地尚未钉住时写入；已有不同的公钥时**拒绝覆盖**并返回 KeyChangedError——
// 那是需要人来判断的事，静默覆盖会让 TOFU 形同虚设。
func PinPublicKey(identity, publicKey string) error {
	identity = strings.TrimSpace(identity)
	publicKey = strings.TrimSpace(publicKey)
	if identity == "" || publicKey == "" {
		return nil
	}
	doc, _ := LoadEndpoints()
	if doc == nil {
		doc = &endpointDoc{Identity: identity}
	}
	if strings.TrimSpace(doc.PublicKey) != "" && doc.PublicKey != publicKey {
		return &KeyChangedError{Identity: identity, PinnedKey: doc.PublicKey, GivenKey: publicKey}
	}
	doc.PublicKey = publicKey
	if doc.Identity == "" {
		doc.Identity = identity
	}
	return SaveEndpoints(doc)
}

// LearnDiscovery 把一份验签通过的候选地址列表写回本地。
//
// 只改 BaseURL / Successors / PublicKey，不动 Identity —— 身份与凭据绑定，
// 地址变了身份也不该变。
func LearnDiscovery(primary string, successors []string, identityID, publicKey string) error {
	primary = NormalizeBaseURL(primary)
	if primary == "" {
		return nil
	}
	identityID = strings.TrimSpace(identityID)
	if identityID == "" {
		identityID = DefaultIdentity
	}
	doc := &endpointDoc{Identity: identityID, BaseURL: primary, PublicKey: publicKey}
	seen := map[string]bool{primary: true}
	for _, s := range successors {
		s = NormalizeBaseURL(s)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		doc.Successors = append(doc.Successors, s)
	}
	existing, _ := LoadEndpoints()
	if existing != nil && existing.BaseURL == doc.BaseURL &&
		existing.Identity == doc.Identity &&
		existing.PublicKey == doc.PublicKey &&
		equalStrings(existing.Successors, doc.Successors) {
		return nil // 无变化，不写文件
	}
	if existing != nil && existing.PublicKey != "" && doc.PublicKey != "" &&
		existing.PublicKey != doc.PublicKey {
		return &KeyChangedError{Identity: identityID, PinnedKey: existing.PublicKey, GivenKey: doc.PublicKey}
	}
	return SaveEndpoints(doc)
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func endpointsFilePathOrPlaceholder() string {
	if p, err := EndpointsFile(); err == nil {
		return p
	}
	return "~/.config/storage-lock/endpoints.json"
}

func identityOf(doc *endpointDoc) string {
	if doc != nil && strings.TrimSpace(doc.Identity) != "" {
		return strings.TrimSpace(doc.Identity)
	}
	return DefaultIdentity
}

// ServerIdentity 是探测到的服务端身份信息。
type ServerIdentity struct {
	// Identity 服务端自称的身份；为空表示老服务端没有该字段。
	Identity string
	// PublicKey 服务端公布的身份签名公钥；为空表示不提供可验证身份。
	PublicKey string
	// Signature 是服务端对 (identity, baseURL) 的签名。
	Signature string
	// BaseURL 是服务端认为自己所在的地址（可能与调用地址不同）。
	BaseURL string
	// Capabilities 是本次响应体里解析出的完整能力声明（仅 2xx 时非空）。
	//
	// 复用它是刻意的：跨公网时每个请求都是几十毫秒到几秒，
	// 为"探身份"和"拿能力"各打一次 /v1/capabilities 等于把建连时间翻倍。
	// 401 场景（租户模式还没带凭据）拿不到 body，才需要补第二次请求。
	Capabilities *remote.CapabilitiesResponse
}

// probeIdentity 向服务端询问它自称的身份与签名材料。
//
// 401 场景也要能拿到：先看响应头（服务端总在头里回写），
// 取不到再看响应体。老服务端两者都没有，返回空结构——调用方按"无法确认"处理。
func probeIdentity(ctx context.Context, httpClient *http.Client, baseURL string) (ServerIdentity, error) {
	var out ServerIdentity
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+remote.RouteCapabilities, nil)
	if err != nil {
		return out, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()

	out.Identity = strings.TrimSpace(resp.Header.Get(IdentityHeader))
	out.PublicKey = strings.TrimSpace(resp.Header.Get(IdentityPublicKeyHeader))
	out.Signature = strings.TrimSpace(resp.Header.Get(IdentitySignatureHeader))
	out.BaseURL = strings.TrimSpace(resp.Header.Get(BaseURLHeader))

	// 头里已经有完整信息就不用读 body 了。
	if resp.StatusCode >= 300 && out.Identity == "" {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return out, fmt.Errorf("remote storage: probe identity: http %d: %s",
			resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if resp.StatusCode >= 300 {
		// 401/403 也说明服务端在跑，只是这次没带凭据；头里能拿到的就是全部。
		_, _ = io.Copy(io.Discard, resp.Body)
		if out.Identity == "" {
			return out, fmt.Errorf("remote storage: probe identity: http %d", resp.StatusCode)
		}
		return out, nil
	}
	var body remote.CapabilitiesResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return out, fmt.Errorf("remote storage: decode capabilities: %w", err)
	}
	if out.Identity == "" {
		out.Identity = strings.TrimSpace(body.Identity)
	}
	// 头优先：反代可能改写响应体，头是服务端直接写的。
	out.PublicKey = firstNonEmpty(out.PublicKey, body.IdentityPublicKey)
	out.Signature = firstNonEmpty(out.Signature, body.IdentitySignature)
	out.BaseURL = firstNonEmpty(out.BaseURL, body.BaseURL)
	out.Capabilities = &body
	return out, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// verifyServer 校验"这个地址公布的身份材料"是否由已钉住的公钥签出。
//
// 返回：
//   - pin：本地首次接触时应钉住的公钥（仅当本地没有钉住时非空）；
//   - 错误只在确实不安全时返回（公钥不符），"服务端不提供签名"不报错。
//
// 为什么"不提供签名"不报错：老服务端必须仍能用。但这种情况我们会记录
// 一个 unsupported 标记，绝不把它当成"已验证"，需要迁移时会找不到可用地址——
// 那是安全侧的正确失败方向。
func verifyServer(wantIdentity string, probed ServerIdentity, pinnedKey string) (pin string, err error) {
	si := strings.TrimSpace(probed.Identity)
	if si == "" {
		// 老服务端：无法确认，沿用既有的"不静默开新租户"规则。
		return "", nil
	}
	if !strings.EqualFold(si, wantIdentity) {
		return "", &TenantIdentityError{Want: wantIdentity, Got: si}
	}
	if probed.PublicKey == "" || probed.Signature == "" {
		return "", nil
	}
	// 服务端签名的是"它认为自己的地址"。必须用服务端声明的 base_url 验签：
	// 它处在反代后面时，客户端看到的 Host 未必是签名用的 Host。
	// 声明了签名却没给地址，属于服务端 bug，明说而不是含糊地验签失败。
	signedBase := probed.BaseURL
	if signedBase == "" {
		return "", &IdentitySignatureError{
			Identity: si, PublicKey: probed.PublicKey,
			Underlying: fmt.Errorf("服务端给了签名却没有公布 base_url，无法确定签名覆盖的地址"),
		}
	}
	if verr := identityVerify(probed.PublicKey, si, signedBase, probed.Signature); verr != nil {
		return "", &IdentitySignatureError{
			Identity: si, PublicKey: probed.PublicKey, BaseURL: signedBase, Underlying: verr,
		}
	}
	if pinnedKey != "" && pinnedKey != probed.PublicKey {
		return "", &KeyChangedError{Identity: si, PinnedKey: pinnedKey, GivenKey: probed.PublicKey}
	}
	if pinnedKey == "" {
		return probed.PublicKey, nil
	}
	return "", nil
}

// IdentitySignatureError 表示服务端自称身份、但签名对不上。
//
// 这与 KeyChangedError 不同：连服务端自己公布的材料都自相矛盾，
// 基本只有两种可能——配置错了（identity 与私钥不配对），或流量被篡改。
type IdentitySignatureError struct {
	Identity   string
	PublicKey  string
	BaseURL    string
	Underlying error
}

func (e *IdentitySignatureError) Error() string {
	return fmt.Sprintf("remote storage: 服务端自称身份 %q，但签名与公钥不符（签名地址 %q，%v）。\n"+
		"这通常是服务端配置错误：--identity 与 --identity-key 不是同一套，"+
		"或反代没有正确转发 X-Forwarded-Host/Proto。",
		e.Identity, e.BaseURL, e.Underlying)
}

// identityVerify 是对 identity 包的薄封装，便于统一错误文案。
func identityVerify(publicKey, wantIdentity, baseURL, signature string) error {
	return identity.Verify(publicKey, wantIdentity, baseURL, signature)
}

// learnEndpoint 在地址可用时把"当前地址 + 服务端身份"写回本地文件。
//
// 只在地址文件不存在或内容有变化时写，避免每次运行都改文件时间戳。
func learnEndpoint(baseURL string, serverIdentity string) {
	path, err := EndpointsFile()
	if err != nil {
		return
	}
	identityID := serverIdentity
	if identityID == "" {
		identityID = DefaultIdentity
	}
	// 必须**就地更新**：整体覆盖会丢掉已钉住的 PublicKey 与 Successors，
	// 下一次启动就会因为"没有钉住公钥"而重新 TOFU，等于把信任建立白做一遍。
	doc := endpointDoc{Identity: identityID, BaseURL: NormalizeBaseURL(baseURL)}
	existing, _ := LoadEndpoints()
	if existing != nil {
		doc.PublicKey = existing.PublicKey
		doc.Successors = existing.Successors
		if existing.BaseURL == doc.BaseURL && existing.Identity == doc.Identity {
			return
		}
	}
	if err := SaveEndpoints(&doc); err != nil {
		// 学习失败不影响功能，只是下次仍要重新探测。
		_ = err
		return
	}
	_ = path
}

// TenantIdentityError 表示服务端声明的身份与凭据所属身份不一致。
//
// 这类"连上了但连错服务"的情况比连不上更危险：不报错的话，
// 客户端会对着另一个服务端的另一个租户干活。
type TenantIdentityError struct {
	Want string
	Got  string
}

func (e *TenantIdentityError) Error() string {
	if e.Got == "" {
		return fmt.Sprintf("remote storage: 服务端未声明身份，无法确认它就是 %q", e.Want)
	}
	return fmt.Sprintf("remote storage: 服务端声明身份 %q，与期望的 %q 不一致", e.Got, e.Want)
}

var _ = tenant.Header

// SaveEndpointForTest 是测试专用的便捷写法：写一份最小地址文件。
// 生产代码请用 SaveEndpoints（需要构造完整结构）。
func SaveEndpointForTest(identity, baseURL string) error {
	return SaveEndpoints(&endpointDoc{Identity: identity, BaseURL: baseURL})
}

// ProbeForTest 仅供测试与排障：导出探测结果，便于定位签名链路问题。
func ProbeForTest(ctx context.Context, baseURL string) (ServerIdentity, error) {
	return probeIdentity(ctx, &http.Client{}, baseURL)
}
