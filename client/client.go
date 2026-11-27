// Package client 是一个把远程 Storage 服务当作本地 Storage 使用的实现。
//
// 关键约束：这个客户端**不缓存**任何锁状态，也**不重试**版本冲突。
// 每一次 CAS 都必须真的落到服务端，否则本地缓存会让两个客户端都以为自己是持有者。
// 同样地，ErrVersionMiss 必须原样返回给上层——由上层决定重试策略。
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	go_iterator "github.com/golang-infrastructure/go-iterator"
	remote "github.com/storage-lock/go-remote-storage"
	"github.com/storage-lock/go-storage"
)

// Config 是远程存储客户端配置。
type Config struct {
	// BaseURL 服务端地址，例如 https://locks.example.com
	BaseURL string

	// Secret 请求凭据。服务端启用鉴权时必填；放到 Authorization: Bearer 里。
	//
	// 服务端处于租户模式时，这里填的是租户 secret（X-Tenant-Secret），
	// 服务端也会接受 Bearer 形式，所以这里不用改。
	Secret string

	// TenantMode 为真时，Secret 按租户 secret 处理：请求带 X-Tenant-Secret 头，
	// 未配置 Secret 时会在首次使用前自动向服务端领取一份并缓存到本地。
	TenantMode bool

	// TenantSecretFile 是自动领取的租户 secret 的落盘位置。
	//
	// 为空时按 **身份**（Identity）而不是地址命名，
	// 见 endpoints.go：地址可换，身份不变，锁才不会丢。
	TenantSecretFile string

	// Identity 是凭据所属的"服务身份"，与地址无关。
	//
	// 作用：服务端迁移域名后，客户端换了 BaseURL 但身份不变，
	// 于是复用同一份 secret、同一个租户，旧锁仍然可见。
	// 为空时用 DefaultIdentity。
	Identity string

	// AllowNewTenant 控制"当前地址无法确认属于已知身份"时的行为。
	//
	// 默认 false：已经有凭据文件时不静默开新租户，而是返回 MissingIdentityError。
	// 这是刻意的——静默换租户会让用户之前的锁"凭空消失"，且没有任何报错。
	AllowNewTenant bool

	// Fallbacks 是连不上 BaseURL 时依次尝试的其它地址（同一身份）。
	//
	// 由 client.ResolveCandidates 产出。再往下的兜底是**自愈发现**：
	// 全部失败时自动拉签名的发现文档，见 DiscoveryOnFailure。
	Fallbacks []string

	// DiscoveryOnFailure 为 true 时，所有已知地址都连不上会再试一次
	// 签名的发现文档（内置托管 URL + STORAGE_LOCK_DISCOVERY_URL）。
	//
	// 这是"内置默认地址过时"的最终保险：客户端不需要升级二进制，
	// 也不需要任何人保证老地址还活着，只要发现文档托管在一个还活着的位置。
	DiscoveryOnFailure bool

	// ExplicitAddress 表示调用方明确指定了地址（如 --dsn / 环境变量）。
	//
	// 置位后即使所有地址都连不上也不做地址发现：用户已经把"该连哪里"
	// 说死了，再去拉公网内置文档只会多等几秒，还可能把他带到别的服务上。
	ExplicitAddress bool

	// PinnedPublicKey 显式指定该身份的公钥。
	//
	// 为空时用本地 endpoints.json 里钉住的那把；都没有则首次接触时 TOFU 钉住。
	// 私有部署可以把它写死，彻底不接受第一次的信任假设。
	PinnedPublicKey string

	// HTTPClient 可选，默认带超时的客户端。
	HTTPClient *http.Client

	// Timeout 单次请求超时，默认 10s。
	Timeout time.Duration

	// Name 覆盖 GetName 的返回值，便于日志区分多个远程存储。
	Name string
}

// RemoteStorage 实现 storage.Storage，把操作转发给远程服务。
type RemoteStorage struct {
	baseURL string
	secret  string
	client  *http.Client
	timeout time.Duration
	name    string

	tenantMode       bool
	tenantSecretFile string
	tenantID         string
	identity         string
	allowNewTenant   bool
	// probedIdentity 是服务端在 capabilities 响应里自称的身份。
	// 老服务端没有这个字段，值为空。
	probedIdentity string
	// pinnedKey 是本客户端钉住的身份公钥（空表示尚未钉住或服务端不签名）。
	pinnedKey string
	// identityErr 是身份校验失败的原因；有值时 probe 最后返回它。
	identityErr error
	// secretErr 是"在文件锁内领取凭据"时记录下的错误。
	// 为什么不像其他字段那样直接 return：领取逻辑跑在闭包里，
	// 需要把结果带回锁外的调用方，同时保证锁一定被释放。
	secretErr error
	// serverBaseURL 是服务端公布的对外地址（可能与 baseURL 不同）。
	serverBaseURL string

	once    sync.Once
	caps    []storage.StorageCapability
	initErr error
}

var _ storage.Storage = &RemoteStorage{}

// New 构造客户端。它会立刻探测一次服务端能力——
// 把"服务端其实不支持 CAS"这类问题暴露在启动阶段，而不是运行到一半。
func New(ctx context.Context, cfg Config) (*RemoteStorage, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if base == "" {
		return nil, remote.ErrBaseURLRequired
	}
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		return nil, fmt.Errorf("remote storage: base URL must be http(s): %q", base)
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	name := cfg.Name

	identity := strings.TrimSpace(cfg.Identity)
	if identity == "" {
		identity = DefaultIdentity
	}
	pinned := strings.TrimSpace(cfg.PinnedPublicKey)
	if pinned == "" {
		pinned = PinnedPublicKey(identity)
	}

	candidates := append([]string{base}, cfg.Fallbacks...)
	rs := &RemoteStorage{
		secret: cfg.Secret, client: httpClient,
		timeout: timeout, name: name, tenantMode: cfg.TenantMode,
		tenantSecretFile: cfg.TenantSecretFile, identity: identity,
		allowNewTenant: cfg.AllowNewTenant, pinnedKey: pinned,
	}

	var failures []error
	for i, cand := range candidates {
		cand = strings.TrimRight(strings.TrimSpace(cand), "/")
		if cand == "" || (i > 0 && cand == base) {
			continue
		}
		rs.baseURL = cand
		rs.probedIdentity, rs.identityErr, rs.serverBaseURL = "", nil, ""
		err := rs.probe(ctx)
		if err == nil {
			return rs, nil
		}
		failures = append(failures, fmt.Errorf("%s: %w", cand, err))
	}

	// 已知地址全挂：最后一次机会是自愈发现。
	//
	// 显式指定了地址（--dsn / 环境变量 / Fallbacks 由调用方从显式地址解析）时
	// 不做发现：用户已经把"该连哪里"说死了，再去拉公网内置文档只会多等几秒，
	// 而且可能把他悄悄带到一个非预期的服务上。
	if cfg.DiscoveryOnFailure && !cfg.ExplicitAddress {
		addrs, pin, derrs := DiscoverAddresses(ctx, identity, rs.pinnedKey, httpClient)
		if len(addrs) > 0 {
			for _, cand := range addrs {
				rs.baseURL = cand
				rs.probedIdentity, rs.identityErr, rs.serverBaseURL = "", nil, ""
				if pin != "" {
					rs.pinnedKey = pin
				}
				if err := rs.probe(ctx); err != nil {
					failures = append(failures, fmt.Errorf("%s (discovered): %w", cand, err))
					continue
				}
				// 学到的新地址写回本地：下次不必再走一遍发现。
				_ = LearnDiscovery(addrs[0], addrs[1:], identity, rs.pinnedKey)
				return rs, nil
			}
			return nil, joinFailures(failures, derrs)
		}
		return nil, joinFailures(failures, derrs)
	}
	return nil, joinFailures(failures, nil)
}

// joinFailures 把"逐个地址的报告"与"发现渠道的报告"合成一条可行动的错误。
//
// 只报最后一个错会让排障者误以为只有一个问题；这里全部列出，
// 因为地址全挂时最常见的真实原因恰恰是"每个候选各有各的问题"。
//
// 最后一条错误用 %w 保留：调用方（例如"是否该提示用户删凭据"）需要
// 靠 errors.As 判断这是身份不符还是普通连不上，压成纯字符串会让这类
// 分支全部失效——那正是最容易把"有人冒充"误当成"网络故障"的地方。
func joinFailures(failures, discoveryErrs []error) error {
	var b strings.Builder
	b.WriteString("remote storage: no reachable lock server")
	if len(discoveryErrs) > 0 {
		b.WriteString(" (address discovery also failed)")
	}
	all := failures
	if len(discoveryErrs) > 0 {
		// 发现失败更有信息量：它说明"所有已知地址都没回应，且备用渠道也不行"。
		all = append(all, discoveryErrs...)
	}
	if len(all) == 0 {
		return errors.New(b.String())
	}
	for _, err := range all[:len(all)-1] {
		b.WriteString("\n  - ")
		b.WriteString(err.Error())
	}
	if len(discoveryErrs) > 0 {
		b.WriteString("\n" + discoveryHint)
	}
	b.WriteString("\n  - ")
	return fmt.Errorf("%s%w", b.String(), all[len(all)-1])
}

const discoveryHint = "If the service moved, publish a signed discovery document " +
	"(see deploy/discovery.json) or set STORAGE_LOCK_DISCOVERY_URL; " +
	"or override the address with --dsn / STORAGE_LOCK_CLOUD_URL."

// Identity 返回该客户端绑定凭据的身份。
func (rs *RemoteStorage) Identity() string { return rs.identity }

// ensureTenantSecret 在租户模式下保证手里有可用 secret。
//
// 顺序：配置里给了就用配置 → 本地已缓存就用缓存 → 都没有才领一份。
//
// 关键：凭据文件按 **身份** 命名，不按地址。这样服务端换域名时，
// 客户端换的是 BaseURL，身份不变，于是复用同一份 secret、同一个租户。
func (rs *RemoteStorage) ensureTenantSecret(ctx context.Context) error {
	if !rs.tenantMode {
		return nil
	}
	if rs.secret != "" {
		// secret 可能来自本次重试之前加载的本地缓存（见 New 的多候选循环：
		// 第一个地址连不上时缓存已经读进内存，之后换地址重试时会走到这里）。
		// 这种情况 secret 是对的（凭据按身份绑定、跨地址共享），但 tenant_id
		// 还没换到手——不补这一步，日志里永远看不到租户 ID。
		if rs.tenantID == "" {
			if id, err := FetchTenantID(ctx, rs.client, rs.baseURL, rs.secret); err == nil {
				rs.tenantID = id
			}
		}
		return nil
	}
	path := rs.tenantSecretFile
	if path == "" {
		p, err := TenantIDFileByIdentity(rs.identity)
		if err != nil {
			return err
		}
		path = p
	}
	rs.tenantSecretFile = path

	if cached, err := LoadTenantSecret(path); err == nil && cached != "" {
		rs.secret = cached
		// 有凭据就顺带确认地址没跑偏：服务端声明的身份必须与凭据身份一致。
		// 老服务端没有身份字段，此时按"未知"放行——兼容性优先，
		// 真正的防跑偏靠下面"不许静默开新租户"那一条。
		if want, got := rs.identity, rs.probedIdentity; got != "" && want != got {
			return &TenantIdentityError{Want: want, Got: got}
		}
		// 凭据文件里只有 secret；tenant_id 由服务端主密钥派生，
		// 客户端算不出来，需要问一次。拿不到不影响功能（只是日志里没有 ID），
		// 所以这里不把它当成致命错误。
		if id, ferr := FetchTenantID(ctx, rs.client, rs.baseURL, cached); ferr == nil {
			rs.tenantID = id
		}
		return nil
	}

	// 本地没有凭据：这是一段临界区。
	//
	// 必须加跨进程文件锁。否则同一台机器上 N 个 Agent 进程同时首次使用时，
	// 每个进程都会领到**不同的** secret → 不同的 tenant_id → 互不相干的命名空间，
	// 表现为"分布式锁偶尔完全失效且没有任何报错"。实测 12 进程冷启动时
	// 出现 2 个持锁者。拿到锁后要再读一次：前一个持锁者可能已经写好凭据。
	rs.secretErr = nil
	if err := withFileLock(path+".lock", func() error {
		return rs.issueTenantOnce(ctx, path)
	}); err != nil {
		return err
	}
	return rs.secretErr
}

// issueTenantOnce 在持锁状态下领取凭据。
//
// 与调用方约定：成功时把 secret 写进 rs.secret，失败时写进 rs.secretErr。
func (rs *RemoteStorage) issueTenantOnce(ctx context.Context, path string) error {
	if cached, err := LoadTenantSecret(path); err == nil && cached != "" {
		// 另一个进程刚刚写好了：直接复用，不再领第二份。
		rs.secret = cached
		if want, got := rs.identity, rs.probedIdentity; got != "" && want != got {
			rs.secretErr = &TenantIdentityError{Want: want, Got: got}
			return rs.secretErr
		}
		if id, ferr := FetchTenantID(ctx, rs.client, rs.baseURL, cached); ferr == nil {
			rs.tenantID = id
		}
		return nil
	}

	// 本地没有凭据。此时若服务端自称的身份和期望不同，说明这个地址
	// 根本不是我们认识的那个服务——在这里开新租户等于把数据写到别人的库里。
	if rs.probedIdentity != "" && rs.probedIdentity != rs.identity {
		if !rs.allowNewTenant {
			return &MissingIdentityError{
				Identity:   rs.identity,
				BaseURL:    rs.baseURL,
				SecretFile: path,
			}
		}
		// 用户明确允许：把身份改成服务端自称的那个，凭据仍落在同一个文件。
		rs.identity = rs.probedIdentity
	}

	issued, err := IssueTenant(ctx, rs.client, rs.baseURL)
	if err != nil {
		return err
	}
	// 落盘失败不阻塞使用：拿得到 secret 就能工作，只是下次重启要重新领。
	// 但必须让调用方知道这一点，否则"重启后换了个空租户"会非常难排查。
	rs.secret = issued.Secret
	rs.tenantID = issued.TenantID
	if err := SaveTenantSecret(path, issued.Secret); err != nil {
		return fmt.Errorf("remote storage: tenant secret earned but could not be persisted at %s "+
			"(all locks will be invisible after this process exits): %w", path, err)
	}
	// 顺手把地址与服务端身份记下来，下次即使地址又变也能确认。
	learnEndpoint(rs.baseURL, rs.probedIdentity)
	return nil
}

// TenantSecretFile 返回当前使用的凭据文件路径（未启用租户模式时为空）。
func (rs *RemoteStorage) TenantSecretFile() string { return rs.tenantSecretFile }

// TenantID 返回服务端签发的 tenant_id（未启用租户模式时为空）。
// 它由 secret 派生，可以安全地在日志里展示。
func (rs *RemoteStorage) TenantID() string { return rs.tenantID }

// probe 读取服务端能力并校验协议版本。
//
// 拒绝启动而不是降级：一个"看起来能用"但没有 CAS 的远程存储，
// 会让上层的锁静默失效——这比启动失败危险得多。
func (rs *RemoteStorage) probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, rs.timeout)
	defer cancel()

	// 先探一次身份：老服务端没有该字段，返回空串（视为"未知"，不强制）。
	//
	// 必须在 ensureTenantSecret 之前，否则"这个地址是不是同一个服务"
	// 还没弄清楚就可能已经领了个新租户。
	var identityCaps *remote.CapabilitiesResponse
	if probed, err := probeIdentity(ctx, rs.client, rs.baseURL); err == nil {
		rs.probedIdentity = probed.Identity
		rs.applyServerIdentity(probed)
		identityCaps = probed.Capabilities
	}

	// 身份校验失败（公钥不符 / 签名对不上）时，必须在发凭据之前停下：
	// 继续走 ensureTenantSecret 就会把 secret 发给一个未经验证的服务端。
	if rs.identityErr != nil {
		return rs.identityErr
	}

	// 租户模式下再把凭据备好，否则 capabilities 探测必然 401。
	if err := rs.ensureTenantSecret(ctx); err != nil {
		return err
	}

	var resp remote.CapabilitiesResponse
	if identityCaps != nil {
		// 第一次探测已经拿到了 2xx 的能力响应，直接复用。
		// 跨公网时这一步省掉的是整整一个往返，而启动探测发生在每个
		// Agent 调用之前——它不是"优化"，是可用性问题。
		resp = *identityCaps
	} else {
		// 401（租户模式首次还没凭据）或探测失败时才会走到这里。
		if err := rs.do(ctx, http.MethodGet, remote.RouteCapabilities, nil, &resp, true); err != nil {
			return fmt.Errorf("remote storage: probe capabilities: %w", err)
		}
	}
	if resp.ProtocolVersion != remote.ProtocolVersion {
		return fmt.Errorf("%w: server=%q client=%q",
			remote.ErrProtocolVersion, resp.ProtocolVersion, remote.ProtocolVersion)
	}
	if !hasCap(resp.Capabilities, storage.CapabilityCAS) {
		return fmt.Errorf("remote storage %q does not declare CapabilityCAS; "+
			"refusing to use it for locking", resp.Name)
	}
	if !hasCap(resp.Capabilities, storage.CapabilityReliableTime) {
		return fmt.Errorf("remote storage %q does not declare CapabilityReliableTime; "+
			"refusing to use it for locking", resp.Name)
	}
	rs.once.Do(func() {
		rs.caps = resp.Capabilities
		if rs.name == "" {
			rs.name = "remote:" + resp.Name
		}
	})
	return nil
}

// applyServerIdentity 校验服务端公布的身份材料，并在首次接触时钉住公钥。
//
// 这一步是"换地址不丢锁"的安全前提：客户端按身份复用凭据，
// 如果只信服务端自称的身份，冒充者就能把 secret 收走。
//
// 校验失败时不在这里报错：由 probe 的后续步骤统一失败，
// 这样错误信息能带上"该删哪个文件 / 该检查哪项配置"。
func (rs *RemoteStorage) applyServerIdentity(probed ServerIdentity) {
	pin, err := verifyServer(rs.identity, probed, rs.pinnedKey)
	if err != nil {
		rs.identityErr = err
		return
	}
	if pin != "" {
		rs.pinnedKey = pin
		// 落盘失败不阻塞本次运行，但下次仍要重新钉住（TOFU 会重来一次）。
		_ = PinPublicKey(rs.identity, pin)
	}
	// 服务端公布的地址与本次使用的地址不同，说明客户端可能还在老地址上。
	// 不在这里切换（会打断正在进行的探测），只记下来供日志与后续发现使用。
	if base := strings.TrimSpace(probed.BaseURL); base != "" {
		rs.serverBaseURL = base
	}
}

func hasCap(caps []storage.StorageCapability, want storage.StorageCapability) bool {
	for _, c := range caps {
		if c == want {
			return true
		}
	}
	return false
}

// GetName 返回名字，便于在日志里区分多个远程后端。
func (rs *RemoteStorage) GetName() string { return rs.name }

// Capabilities 原样转发服务端的能力声明。
// 客户端不补全、不增强——能力必须是服务端的事。
func (rs *RemoteStorage) Capabilities() []storage.StorageCapability {
	rs.once.Do(func() {})
	return rs.caps
}

// Init 只是重新探测一次，保证服务端仍可达且能力未变。
func (rs *RemoteStorage) Init(ctx context.Context) error {
	return rs.probe(ctx)
}

// Close 本地没有需要释放的资源；保留接口实现。
func (rs *RemoteStorage) Close(ctx context.Context) error { return nil }

// GetTime 取服务端时间。这是锁算法唯一可信的时钟来源，
// 绝不能回退成本机时间——那样多台客户端会在租约过期判断上各算各的。
func (rs *RemoteStorage) GetTime(ctx context.Context) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, rs.timeout)
	defer cancel()
	var resp remote.TimeResponse
	if err := rs.do(ctx, http.MethodGet, remote.RouteTime, nil, &resp, true); err != nil {
		return time.Time{}, err
	}
	return resp.GetTime(), nil
}

// Get 返回锁记录的 JSON 字符串。
func (rs *RemoteStorage) Get(ctx context.Context, lockId string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, rs.timeout)
	defer cancel()
	var resp remote.GetResponse
	if err := rs.do(ctx, http.MethodGet, remote.RouteLock+escape(lockId), nil, &resp, true); err != nil {
		return "", err
	}
	return resp.InformationJSON, nil
}

// CreateWithVersion 要求服务端原子地确认"不存在"再插入。
func (rs *RemoteStorage) CreateWithVersion(ctx context.Context, lockId string,
	version storage.Version, information *storage.LockInformation) error {
	ctx, cancel := context.WithTimeout(ctx, rs.timeout)
	defer cancel()
	body := remote.CreateRequest{Version: version, InformationJSON: information.ToJsonString()}
	return rs.do(ctx, http.MethodPut, remote.RouteLock+escape(lockId), body, nil, true)
}

// UpdateWithVersion 把 CAS 完全交给服务端。
// 这里不做"先 GET 再比较"——那就是把原子性丢在客户端。
func (rs *RemoteStorage) UpdateWithVersion(ctx context.Context, lockId string,
	expectedVersion, newVersion storage.Version, information *storage.LockInformation) error {
	ctx, cancel := context.WithTimeout(ctx, rs.timeout)
	defer cancel()
	body := remote.UpdateRequest{
		ExpectedVersion: expectedVersion,
		NewVersion:      newVersion,
		InformationJSON: information.ToJsonString(),
	}
	return rs.do(ctx, http.MethodPatch, remote.RouteLock+escape(lockId), body, nil, true)
}

// DeleteWithVersion 同样把原子比较交给服务端。
func (rs *RemoteStorage) DeleteWithVersion(ctx context.Context, lockId string,
	expectedVersion storage.Version, information *storage.LockInformation) error {
	ctx, cancel := context.WithTimeout(ctx, rs.timeout)
	defer cancel()
	body := remote.DeleteRequest{
		ExpectedVersion: expectedVersion,
		InformationJSON: information.ToJsonString(),
	}
	return rs.do(ctx, http.MethodDelete, remote.RouteLock+escape(lockId), body, nil, true)
}

// List 把服务端的一次性清单包装成迭代器。
//
// 一次性拉全量的边界：锁数量很大时应改游标分页。当前实现服务于
// "几十到几千把锁"的规模，这在免费公共服务上是合理上限。
func (rs *RemoteStorage) List(ctx context.Context) (go_iterator.Iterator[*storage.LockInformation], error) {
	ctx, cancel := context.WithTimeout(ctx, rs.timeout)
	defer cancel()
	var resp remote.ListResponse
	if err := rs.do(ctx, http.MethodGet, remote.RouteLocks, nil, &resp, true); err != nil {
		return nil, err
	}
	if resp.Truncated {
		// 不静默返回不完整结果：上层会据此以为"只有这么多锁"。
		return nil, fmt.Errorf("remote storage: list truncated at server limit; "+
			"the result is incomplete (%d items), narrow the query or raise the server limit", len(resp.Items))
	}
	items := make([]*storage.LockInformation, 0, len(resp.Items))
	for _, item := range resp.Items {
		info, err := storage.LockInformationFromJsonString(item.InformationJSON)
		if err != nil {
			return nil, fmt.Errorf("remote storage: corrupt record %q: %w", item.LockID, err)
		}
		items = append(items, info)
	}
	return go_iterator.FromSlice(items), nil
}

// do 发一次请求并把错误码还原成 go-storage 的 sentinel error。
func (rs *RemoteStorage) do(ctx context.Context, method, path string,
	body any, out any, auth bool) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("remote storage: encode request: %w", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, rs.baseURL+path, reader)
	if err != nil {
		return fmt.Errorf("remote storage: build request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Remote-Storage-Protocol", remote.ProtocolVersion)
	if auth && rs.secret != "" {
		if rs.tenantMode {
			// 租户模式下带专用头；服务端同时接受 Bearer，这里用专用头是为了
			// 在日志/抓包里一眼能看出这是租户凭据而不是运维 token。
			req.Header.Set(tenantHeader, rs.secret)
		} else {
			req.Header.Set("Authorization", "Bearer "+rs.secret)
		}
	}

	resp, err := rs.client.Do(req)
	if err != nil {
		return fmt.Errorf("remote storage: request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		return decodeError(resp)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	// 非 JSON 响应通常意味着地址指向了别的服务（例如 nginx 错误页、探活页）。
	// 直接报"decode 失败"会让人以为是数据坏了，这里给出可行动的提示。
	ct := resp.Header.Get("Content-Type")
	if !strings.Contains(ct, "application/json") {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("remote storage: %s %s returned non-JSON content-type %q "+
			"(is the base URL pointing at the remote-storage server?): %s",
			method, path, ct, strings.TrimSpace(string(raw)))
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("remote storage: decode response from %s %s: %w", method, path, err)
	}
	return nil
}

// decodeError 把服务端错误体还原成 sentinel error。
func decodeError(resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	var body remote.ErrorResponse
	if err := json.Unmarshal(raw, &body); err != nil || body.Code == "" {
		return fmt.Errorf("remote storage: http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	re := &remote.RemoteError{Code: body.Code, Message: body.Message, Status: resp.StatusCode}
	// 关键：把可重试的版本冲突映射回 ErrVersionMiss，上层的抢占逻辑依赖它。
	if mapped := re.ToStorageError(); mapped != nil && !errors.Is(mapped, re) {
		return mapped
	}
	return re
}

// tenantHeader 与服务端的租户凭据头保持一致。
const tenantHeader = "X-Tenant-Secret"

// escape 对 lock id 做路径转义。lock id 可能包含 "/"，
// 但服务端按第一个 "/" 切分 action，所以这里用 QueryEscape 之外的方式：
// 直接把 "/" 编码成 %2F，避免它被当成 action 分隔符。
func escape(id string) string {
	return strings.ReplaceAll(strings.ReplaceAll(id, "%", "%25"), "/", "%2F")
}
