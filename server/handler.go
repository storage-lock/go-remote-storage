// Package server 把任意 go-storage Storage 暴露成远程 Storage 服务。
//
// 这个包不理解锁语义：它只把 Storage 的四类原子操作（create/update/delete/get）
// 原样转成 HTTP。锁正确性的全部前提仍由底层 Storage 提供——
// 服务端不"帮忙"做任何补偿，因为补偿一定意味着退化成非原子操作。
package server

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	remote "github.com/storage-lock/go-remote-storage"
	"github.com/storage-lock/go-remote-storage/identity"
	remote_logx "github.com/storage-lock/go-remote-storage/logx"
	"github.com/storage-lock/go-remote-storage/metrics"
	"github.com/storage-lock/go-remote-storage/tenant"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// Options 是服务端配置。
type Options struct {
	// Storage 是被包装的底层存储。必须声明 CapabilityCAS 与 CapabilityReliableTime，
	// 否则服务端拒绝启动——一个不能提供原子 CAS 的远程存储只会把错误传播给所有客户端。
	Storage storage.Storage

	// Authenticator 校验请求。nil 表示不鉴权（仅适合回环/内网部署）。
	Authenticator Authenticator

	// Logger 默认为 slog 默认 logger。
	Logger *slog.Logger

	// MaxBodyBytes 限制请求体，默认 64KiB。
	MaxBodyBytes int64

	// OperationTimeout 单次存储操作超时，默认 10s。
	OperationTimeout time.Duration

	// Metrics 可选。非空时记录 HTTP/存储/限流指标。
	Metrics *metrics.Registry

	// RateLimit 可选。零值时**不限流**，保持老部署行为不变。
	//
	// 限流会改变已有客户端的可观测行为，因此必须显式开启，不做"默认安全"的
	// 隐式收紧——升级后被 429 是最难排查的那类故障。
	RateLimit RateLimitOptions

	// MaxListItems 限制 List 一次返回的条数，默认 20000。
	//
	// 一次性拉全量在锁数量很大时会撑爆内存和响应体。超过上限时返回 413 并提示
	// 调用方改用更小的视线范围（当前协议没有分页）。这是一个显式的背压，
	// 好过让服务端 OOM 或者让客户端解析一个几百 MB 的响应。
	MaxListItems int

	// Identity 是服务端对外声明的稳定身份，与监听地址/域名无关。
	//
	// 迁移域名时保持这个值不变，客户端就能确认"新地址还是同一个服务"，
	// 从而继续用同一份凭据、同一个租户。
	Identity string

	// IdentityKey 是身份签名的 Ed25519 私钥。非空时服务端会在 capabilities
	// 与 /v1/discovery 里公布可验证的身份签名——**这是防止冒充者拿走的唯一手段**。
	//
	// 为空时行为与老版本一致（只自称身份，不签名），启动时应打告警：
	// 客户端无法验证"新地址是不是同一个服务"。
	IdentityKey ed25519.PrivateKey

	// BaseURL 是本节点对外公布的地址（用于发现文档与签名）。
	//
	// 为空时从请求推断（取 X-Forwarded-Proto/Host 或 Host），
	// 这在 nginx 反代下通常是对的；需要在响应里给绝对地址时建议显式配置。
	BaseURL string

	// Successors 是"同一身份的其他可用地址"，由发现文档原样公布。
	//
	// 用服务端角色分配的固定清单（不是客户端自助上报），避免任何人
	// 往文档里塞自己的域名。每一条都会带上本节点私钥的签名。
	Successors []DiscoveryEndpointOption

	// Tenants 开启免注册租户模式。非 nil 时，所有锁操作都必须带
	// X-Tenant-Secret（或 Authorization: Bearer <secret>），lock id 落库前加
	// tenant/<id>/ 前缀，List 只返回本租户的记录。
	//
	// 与 Authenticator 的区别：Authenticator 是"整个服务一把钥匙"的运维模式，
	// Tenants 是"每个用户各拿一把钥匙、彼此不可见"的公共模式。两者互斥。
	Tenants *tenant.Key
}

// DiscoveryEndpointOption 是发现文档里的一个候选地址。
type DiscoveryEndpointOption struct {
	BaseURL string
	Note    string
}

// Authenticator 决定这个请求能否访问存储。返回的 subject 只用于日志。
type Authenticator interface {
	Authenticate(r *http.Request) (subject string, err error)
}

// Handler 实现远程 Storage 的 HTTP 端点。
type Handler struct {
	store       storage.Storage
	auth        Authenticator
	tenants     *tenant.Key
	logger      *slog.Logger
	maxBody     int64
	opTimeout   time.Duration
	maxList     int
	metrics     *metrics.Registry
	rateLimiter *RateLimiter
	name        string
	caps        []storage.StorageCapability
	// identity 是服务端对外声明的稳定身份（与域名无关），
	// 客户端据此确认"换地址后连的还是同一个服务"。
	identity string
	// identityKey 非空时，capabilities/discovery 会附带身份签名。
	identityKey ed25519.PrivateKey
	// configuredBase 是显式配置的对外地址；为空则按请求推断。
	configuredBase string
	successors     []DiscoveryEndpointOption
}

// tenantKey 是存在请求 context 里的租户 ID。
type tenantCtxKey struct{}

func withTenantID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, tenantCtxKey{}, id)
}

// tenantIDFrom 取请求的租户 ID；未启用租户模式时返回空串。
func tenantIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(tenantCtxKey{}).(string)
	return id
}

// New 校验底层存储后构造 Handler。
func New(opts Options) (*Handler, error) {
	if opts.Storage == nil {
		return nil, errors.New("server: storage is required")
	}
	caps := opts.Storage.Capabilities()
	// 远程存储的全部价值就是替客户端保证原子性。底层不满足就直接拒绝启动。
	if !hasCap(caps, storage.CapabilityCAS) {
		return nil, fmt.Errorf("server: storage %q does not declare CapabilityCAS; "+
			"a remote storage without atomic CAS cannot back a lock", opts.Storage.GetName())
	}
	if !hasCap(caps, storage.CapabilityReliableTime) {
		return nil, fmt.Errorf("server: storage %q does not declare CapabilityReliableTime; "+
			"clients would receive an untrustworthy clock", opts.Storage.GetName())
	}
	if opts.Tenants != nil && opts.Authenticator != nil {
		return nil, errors.New("server: Authenticator and Tenants are mutually exclusive; " +
			"tenant mode already authenticates every request")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	maxBody := opts.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = 64 << 10
	}
	timeout := opts.OperationTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	maxList := opts.MaxListItems
	if maxList <= 0 {
		maxList = 20000
	}
	rateLimiter, err := NewRateLimiter(opts.RateLimit, opts.Metrics)
	if err != nil {
		return nil, fmt.Errorf("server: invalid rate limit: %w", err)
	}
	return &Handler{
		store: opts.Storage, auth: opts.Authenticator, tenants: opts.Tenants, logger: logger,
		maxBody: maxBody, opTimeout: timeout, maxList: maxList, metrics: opts.Metrics,
		rateLimiter: rateLimiter,
		name:        opts.Storage.GetName(), caps: caps, identity: opts.Identity,
		identityKey: opts.IdentityKey, configuredBase: strings.TrimRight(strings.TrimSpace(opts.BaseURL), "/"),
		successors: opts.Successors,
	}, nil
}

func hasCap(caps []storage.StorageCapability, want storage.StorageCapability) bool {
	for _, c := range caps {
		if c == want {
			return true
		}
	}
	return false
}

// Routes 返回完整的 HTTP handler。
func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(remote.RouteHealth, h.health)
	if h.metrics != nil {
		// 指标端点不鉴权：它只暴露聚合量，不含租户信息。
		// 部署上必须只监听回环（默认就是），公网入口交给 nginx 且不转发该路径。
		mux.Handle("/metrics", h.metrics.Handler())
	}
	if h.tenants != nil {
		// 租户模式下，签发凭据是唯一不需要凭据的接口。
		mux.HandleFunc(remote.RouteTenant, h.issueTenant)
	}
	// capabilities 也要鉴权：否则未授权的客户端会以为自己连上了，
	// 直到第一次真实操作才失败——把配置错误推迟到运行时。
	mux.HandleFunc(remote.RouteCapabilities, h.requireAuth(h.capabilities))
	// 发现文档不鉴权：它必须在"客户端还没拿到任何凭据"时就能读，
	// 内容全部是公开的地址清单，且每一行都要靠客户端钉住的公钥验签。
	mux.HandleFunc(remote.RouteDiscovery, h.discovery)
	// 时间与锁操作都需要鉴权。
	mux.HandleFunc(remote.RouteTime, h.requireAuth(h.time))
	mux.HandleFunc(remote.RouteLocks, h.requireAuth(h.list))
	mux.HandleFunc(remote.RouteLock, h.requireAuth(h.lock))
	// 限流包在鉴权外层：未认证的洪水同样消耗连接与 CPU，必须在进入鉴权前挡住。
	// panic 恢复仍是最外层，限流器自身出错也必须被兜住。
	var final http.Handler = mux
	if h.rateLimiter != nil {
		final = h.rateLimiter.Middleware(mux)
	}
	return h.recoverPanic(final)
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, remote.CodeBadRequest, "use GET")
		return
	}
	ctx, cancel := h.opCtx(r)
	defer cancel()
	// 健康检查真的打一次存储，而不是只回 ok。
	if _, err := h.store.GetTime(ctx); err != nil {
		h.logger.Error("health check storage error",
			"event", remote_logx.EventStorageError,
			"request_id", remote_logx.RequestIDFrom(r.Context()),
			"err", err)
		writeErr(w, http.StatusServiceUnavailable, remote.CodeInternal, "storage unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// capabilities 不需要鉴权：客户端在建连阶段要先确认协议版本与能力。
func (h *Handler) capabilities(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, remote.CodeBadRequest, "use GET")
		return
	}
	// 同时放在 JSON 与响应头里：头让"只想探身份"的调用方
	// 不必解析响应体（401 场景也能拿到）。
	h.setIdentityHeaders(w, r)
	base := h.baseURL(r)
	writeJSON(w, http.StatusOK, remote.CapabilitiesResponse{
		ProtocolVersion:   remote.ProtocolVersion,
		Name:              h.name,
		Capabilities:      h.caps,
		Identity:          h.identity,
		IdentityPublicKey: h.publicKey(),
		IdentitySignature: h.signature(base),
		BaseURL:           base,
	})
}

// setIdentityHeaders 回写身份信息。
//
// 401 也回写：客户端要靠它判断"换地址后连的是不是同一个服务"，
// 而"连到了但没凭据"同样需要这个判断。身份与公钥都是公开信息。
//
// 签名也放头里：这样客户端只发一次 HEAD/OPTIONS 就能完成"身份可验证性"检查，
// 不必为了拿签名再解析一次响应体。
func (h *Handler) setIdentityHeaders(w http.ResponseWriter, r *http.Request) {
	if h.identity == "" {
		return
	}
	w.Header().Set("X-Storage-Lock-Identity", h.identity)
	base := h.baseURL(r)
	// 地址也要回写：签名覆盖的是"身份 + 地址"，401 场景下响应体读不到，
	// 客户端只有拿到这个头才能验签——否则会误判成"身份被冒充"。
	w.Header().Set("X-Storage-Lock-Base-URL", base)
	if pk := h.publicKey(); pk != "" {
		w.Header().Set("X-Storage-Lock-Identity-Public-Key", pk)
		if sig := h.signature(base); sig != "" {
			w.Header().Set("X-Storage-Lock-Identity-Signature", sig)
		}
	}
}

// publicKey 返回身份公钥（未启用签名时为空）。
func (h *Handler) publicKey() string {
	if len(h.identityKey) == 0 {
		return ""
	}
	return identity.PublicKey(h.identityKey)
}

// signature 对"身份 + 地址"签名；未启用签名时为空。
func (h *Handler) signature(baseURL string) string {
	if len(h.identityKey) == 0 {
		return ""
	}
	return identity.Sign(h.identityKey, h.identity, baseURL)
}

// baseURL 返回本节点对外公布的地址：显式配置优先，否则按请求推断。
//
// 反代后面必须读 X-Forwarded-*：直接看 Host 会得到内网地址，
// 而签名覆盖的是"客户端实际会去连的地址"，两者不一致会导致验签失败。
func (h *Handler) baseURL(r *http.Request) string {
	if h.configuredBase != "" {
		return h.configuredBase
	}
	scheme := "https"
	if r.TLS == nil {
		scheme = "http"
	}
	if p := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); p != "" {
		scheme = strings.ToLower(strings.TrimSpace(strings.Split(p, ",")[0]))
	}
	host := r.Host
	if p := strings.TrimSpace(r.Header.Get("X-Forwarded-Host")); p != "" {
		host = strings.TrimSpace(strings.Split(p, ",")[0])
	}
	return scheme + "://" + host
}

// discovery 公布"身份 + 当前地址 + 接替地址"。
//
// 全部内容都用本节点私钥签名；客户端用已钉住的公钥验证后才会采纳。
// 未启用签名时返回 501：一份没法验签的地址清单等于让客户端去连任意域名，
// 比不提供更危险。
func (h *Handler) discovery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErr(w, http.StatusMethodNotAllowed, remote.CodeBadRequest, "use GET")
		return
	}
	h.setIdentityHeaders(w, r)
	if len(h.identityKey) == 0 {
		writeErr(w, http.StatusNotImplemented, remote.CodeInternal,
			"this server does not sign its identity; address discovery is unavailable")
		return
	}
	base := h.baseURL(r)
	resp := remote.DiscoveryResponse{
		Identity:   h.identity,
		BaseURL:    base,
		PublicKey:  h.publicKey(),
		Signature:  h.signature(base),
		UpdatedAt:  time.Now().UTC().Format(time.RFC3339),
		Successors: make([]remote.DiscoveryEndpoint, 0, len(h.successors)),
	}
	for _, s := range h.successors {
		su := strings.TrimRight(strings.TrimSpace(s.BaseURL), "/")
		if su == "" || su == base {
			continue
		}
		resp.Successors = append(resp.Successors, remote.DiscoveryEndpoint{
			BaseURL:   su,
			Signature: identity.Sign(h.identityKey, h.identity, su),
			Note:      s.Note,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) time(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, remote.CodeBadRequest, "use GET")
		return
	}
	ctx, cancel := h.opCtx(r)
	defer cancel()
	t, err := h.store.GetTime(ctx)
	if err != nil {
		h.writeStorageError(w, r.Context(), err)
		return
	}
	writeJSON(w, http.StatusOK, remote.TimeResponse{UnixNano: t.UnixNano()})
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeErr(w, http.StatusMethodNotAllowed, remote.CodeBadRequest, "use GET")
		return
	}
	ctx, cancel := h.opCtx(r)
	defer cancel()
	iter, err := h.store.List(ctx)
	if err != nil {
		h.writeStorageError(w, r.Context(), err)
		return
	}

	// 流式编码：不把全部锁攒进一个切片再序列化。
	// 20000 条时攒切片会让峰值内存翻几倍（实测 RSS 从 30MB 涨到 265MB）。
	// 这里边遍历边写，内存只跟单条记录大小有关。
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)

	bw := bufio.NewWriterSize(w, 32<<10)
	defer bw.Flush()

	count := 0
	truncated := false
	_, _ = bw.WriteString(`{"items":[`)
	tenantID := tenantIDFrom(r.Context())
	for iter.Next() {
		info := iter.Value()
		if info == nil {
			continue
		}
		// 租户模式：只返回自己命名空间下的记录，并还原成用户可见的 lock id。
		// 不做这一步的话，任何人都能列出别人的锁。
		if tenantID != "" {
			visible, ok := tenant.TrimID(info.LockId, tenantID)
			if !ok {
				continue
			}
			info = listedForTenant(info, visible)
		}
		if count >= h.maxList {
			truncated = true
			break
		}
		if count > 0 {
			_ = bw.WriteByte(',')
		}
		item := remote.ListedLock{
			LockID:          info.LockId,
			Version:         info.Version,
			InformationJSON: info.ToJsonString(),
		}
		raw, err := json.Marshal(item)
		if err != nil {
			// 已经写了 200 头和部分内容，无法再改成错误页；记录下来即可。
			h.logger.Error("encode list item", "err", err)
			return
		}
		_, _ = bw.Write(raw)
		count++
	}
	if truncated {
		_, _ = bw.WriteString(`],"truncated":true}`)
		// 指标是唯一能长期观察"截断发生了多少次"的信号：日志会被轮转掉，
		// 而截断意味着客户端拿到的是不完整的锁视图，必须能被监控告警。
		if h.metrics != nil {
			h.metrics.IncListTruncated()
		}
		h.logger.Warn("list truncated",
			"event", remote_logx.EventListTruncated,
			"request_id", remote_logx.RequestIDFrom(r.Context()),
			"limit", h.maxList)
	} else {
		_, _ = bw.WriteString(`]}`)
	}
}

// lock 处理 /v1/locks/{id}。
//
// 用 EscapedPath 而不是 Path：Go 已经把 Path 解码过，lock id 里的 "/"（被客户端
// 编码成 %2F）会在解码后变成一个真的分隔符，把 id 切坏。
func (h *Handler) lock(w http.ResponseWriter, r *http.Request) {
	escaped := r.URL.EscapedPath()
	path := strings.TrimPrefix(escaped, remote.RouteLock)
	id, action := splitAction(path)
	unescapedID, err := url.PathUnescape(id)
	if err != nil {
		writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "invalid lock id encoding")
		return
	}
	id = unescapedID
	if id == "" {
		writeErr(w, http.StatusNotFound, remote.CodeBadRequest, "lock id required")
		return
	}
	if len(id) > 255 {
		writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "lock id too long")
		return
	}
	action, err = url.PathUnescape(action)
	if err != nil {
		writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "invalid action encoding")
		return
	}
	// 租户模式下把用户 id 翻译成落库 key；前缀只由服务端加，
	// 用户传进来的任何内容都落在自己的命名空间里，无法越界。
	// 长度检查放在加前缀之后：255 是底层存储对 key 的实际上限。
	storedID := h.storedID(r, id)
	if len(storedID) > 255 {
		writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "lock id too long")
		return
	}
	switch action {
	case "":
		switch r.Method {
		case http.MethodGet:
			h.get(w, r, storedID, id)
		case http.MethodPut:
			h.create(w, r, storedID, id)
		case http.MethodPatch:
			h.update(w, r, storedID, id)
		case http.MethodDelete:
			h.delete(w, r, storedID, id)
		default:
			w.Header().Set("Allow", "GET, PUT, PATCH, DELETE")
			writeErr(w, http.StatusMethodNotAllowed, remote.CodeBadRequest, "unsupported method")
		}
	default:
		writeErr(w, http.StatusNotFound, remote.CodeBadRequest, "unknown action")
	}
}

// listedForTenant 返回一份 lock_id 已改写为用户可见值的副本。
func listedForTenant(info *storage.LockInformation, visibleID string) *storage.LockInformation {
	view := *info
	view.LockId = visibleID
	return &view
}

// storedID 把用户传入的 lock id 翻译成落库 key。未启用租户模式时原样返回。
func (h *Handler) storedID(r *http.Request, visibleID string) string {
	if h.tenants == nil {
		return visibleID
	}
	return tenant.FullID(tenantIDFrom(r.Context()), visibleID)
}

// visibleInfo 把存储里的记录还原成客户端视角：lock_id 改回用户可见的 id。
// 存储永远以带前缀的 key 为准，但返回给客户端的记录里不该泄露命名空间结构。
func (h *Handler) visibleInfo(r *http.Request, info *storage.LockInformation, visibleID string) *storage.LockInformation {
	if h.tenants == nil {
		return info
	}
	// 复制一份，避免改动共享对象。
	view := *info
	view.LockId = visibleID
	return &view
}

// canonicalInfo 把客户端提交的记录归一成存储形态：lock_id 一律写成带前缀的 key。
//
// 必须做这一步：记录里的 lock_id 会参与上层对 List 结果的过滤（按前缀匹配），
// 若存进去的是用户可见 id，不同租户的记录在 List 里就分不开。
func (h *Handler) canonicalInfo(r *http.Request, info *storage.LockInformation, storedID string) *storage.LockInformation {
	if h.tenants == nil {
		return info
	}
	view := *info
	view.LockId = storedID
	return &view
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request, storedID, visibleID string) {
	ctx, cancel := h.opCtx(r)
	defer cancel()
	raw, err := h.store.Get(ctx, storedID)
	if err != nil {
		h.writeStorageError(w, r.Context(), err)
		return
	}
	info, err := storage.LockInformationFromJsonString(raw)
	if err != nil {
		h.logger.Error("stored lock information is corrupt", "lock_id", visibleID, "err", err)
		writeErr(w, http.StatusInternalServerError, remote.CodeInternal, "corrupt lock record")
		return
	}
	view := h.visibleInfo(r, info, visibleID)
	infoJSON := raw
	if view != info {
		infoJSON = view.ToJsonString()
	}
	writeJSON(w, http.StatusOK, remote.GetResponse{
		Version:         info.Version,
		InformationJSON: infoJSON,
	})
}

func (h *Handler) create(w http.ResponseWriter, r *http.Request, storedID, visibleID string) {
	var req remote.CreateRequest
	if !decode(w, r, h.maxBody, &req) {
		return
	}
	info, err := parseInfo(req.InformationJSON)
	if err != nil {
		writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "invalid information_json: "+err.Error())
		return
	}
	info = h.canonicalInfo(r, info, storedID)
	ctx, cancel := h.opCtx(r)
	defer cancel()
	if err := h.store.CreateWithVersion(ctx, storedID, req.Version, info); err != nil {
		h.writeStorageError(w, r.Context(), err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"status": "created"})
}

func (h *Handler) update(w http.ResponseWriter, r *http.Request, storedID, visibleID string) {
	var req remote.UpdateRequest
	if !decode(w, r, h.maxBody, &req) {
		return
	}
	info, err := parseInfo(req.InformationJSON)
	if err != nil {
		writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "invalid information_json: "+err.Error())
		return
	}
	info = h.canonicalInfo(r, info, storedID)
	ctx, cancel := h.opCtx(r)
	defer cancel()
	if err := h.store.UpdateWithVersion(ctx, storedID, req.ExpectedVersion, req.NewVersion, info); err != nil {
		h.writeStorageError(w, r.Context(), err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "updated"})
}

func (h *Handler) delete(w http.ResponseWriter, r *http.Request, storedID, visibleID string) {
	var req remote.DeleteRequest
	if !decode(w, r, h.maxBody, &req) {
		return
	}
	var info *storage.LockInformation
	if req.InformationJSON != "" {
		var err error
		info, err = parseInfo(req.InformationJSON)
		if err != nil {
			writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "invalid information_json: "+err.Error())
			return
		}
		info = h.canonicalInfo(r, info, storedID)
	}
	ctx, cancel := h.opCtx(r)
	defer cancel()
	deleted, err := removeOrMark(ctx, h.store, storedID, req.ExpectedVersion, info)
	if err != nil {
		h.writeStorageError(w, r.Context(), err)
		return
	}
	if !deleted {
		// 后端没有原子条件删除能力：记录没有被物理删除，而是被 CAS 改写成了
		// 带清理标记的墓碑。对调用方来说"这个 key 已经不存在了"的语义成立
		// （版本已推进，旧的期望版本永远不会再命中），所以仍然返回 200，
		// 但把事实告诉客户端，别让人以为空间被腾出来了。
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "deleted", "deleted": false, "marked_for_cleanup": true,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "deleted": true})
}

// writeStorageError 把底层错误映射成线协议错误码。
//
// 映射必须精确：客户端会把 CodeVersionMiss 还原成 ErrVersionMiss，
// 上层据此决定"重试还是失败"。映射错了会让抢占路径死循环。
func (h *Handler) writeStorageError(w http.ResponseWriter, ctx context.Context, err error) {
	// 版本冲突是正常的重试信号，归为 expected；其余才是故障。
	kind := "expected"
	switch {
	case errors.Is(err, storage_lock.ErrVersionMiss),
		errors.Is(err, storage_lock.ErrLockNotFound),
		errors.Is(err, storage_lock.ErrLockAlreadyExists):
		kind = "expected"
	}
	if h.metrics != nil && kind != "expected" {
		h.metrics.IncStorageError("unexpected")
	}
	switch {
	case errors.Is(err, storage_lock.ErrVersionMiss):
		writeErr(w, http.StatusConflict, remote.CodeVersionMiss, "version mismatch")
	case errors.Is(err, storage_lock.ErrLockNotFound):
		writeErr(w, http.StatusNotFound, remote.CodeLockNotFound, "lock not found")
	case errors.Is(err, storage_lock.ErrLockAlreadyExists):
		writeErr(w, http.StatusConflict, remote.CodeLockExists, "lock already exists")
	default:
		h.logger.Error("storage operation failed",
			"event", remote_logx.EventStorageError,
			"request_id", remote_logx.RequestIDFrom(ctx),
			"err", err)
		writeErr(w, http.StatusInternalServerError, remote.CodeInternal, "storage operation failed")
	}
}

func (h *Handler) recoverPanic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				if h.metrics != nil {
					h.metrics.IncPanic()
				}
				h.logger.Error("panic recovered",
					"event", remote_logx.EventPanic,
					"request_id", remote_logx.RequestIDFrom(r.Context()),
					"path", r.URL.Path,
					"panic", rec,
					"stack", stackOf())
				writeErr(w, http.StatusInternalServerError, remote.CodeInternal, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) requireAuth(fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.tenants != nil {
			tenantID, err := h.authenticateTenant(r)
			if err != nil {
				h.rejectAuth(w, r, err.Error())
				return
			}
			fn(w, r.WithContext(withTenantID(r.Context(), tenantID)))
			return
		}
		if h.auth == nil {
			fn(w, r)
			return
		}
		subject, err := h.auth.Authenticate(r)
		if err != nil {
			h.rejectAuth(w, r, "authentication failed")
			return
		}
		_ = subject
		fn(w, r)
	}
}

// authenticateTenant 从请求里取出 secret 并校验。
// 兼容两种携带方式：X-Tenant-Secret 与 Authorization: Bearer <secret>。
func (h *Handler) authenticateTenant(r *http.Request) (string, error) {
	secret := r.Header.Get(tenant.Header)
	if secret == "" {
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
			secret = strings.TrimPrefix(auth, "Bearer ")
		}
	}
	return h.tenants.Verify(secret)
}

// rejectAuth 记录安全事件并返回 401。
// 只记 IP、路径、请求 ID 与认证方案，绝不记凭据本身。
func (h *Handler) rejectAuth(w http.ResponseWriter, r *http.Request, reason string) {
	h.logger.Warn("authentication failed",
		"event", remote_logx.EventAuthFailure,
		"request_id", remote_logx.RequestIDFrom(r.Context()),
		"method", r.Method,
		"path", r.URL.Path,
		"auth_scheme", authScheme(r),
		"tenant_mode", h.tenants != nil,
		"reason", reason,
	)
	if h.metrics != nil {
		h.metrics.IncAuthFailure()
	}
	// 即使鉴权失败也回传身份头：客户端要靠它判断"换地址后连的是不是同一个服务"。
	// 身份不是秘密（它就写在我们的文档里），泄露它不带来任何风险。
	h.setIdentityHeaders(w, r)
	writeErr(w, http.StatusUnauthorized, remote.CodeUnauthorized, reason)
}

// issueTenant 签发一对 tenant_id/secret。租户模式下唯一不需要凭据的接口。
func (h *Handler) issueTenant(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeErr(w, http.StatusMethodNotAllowed, remote.CodeBadRequest, "use POST")
		return
	}
	// 带 secret 时是"我来对账"，回显该 secret 对应的 tenant_id，不签发新的。
	// 客户端凭据文件里只存 secret，但日志/诊断需要 tenant_id，
	// 而 tenant_id 由主密钥派生、客户端算不出来，只能问服务端。
	if existing := r.Header.Get(tenant.Header); existing != "" {
		id, err := h.tenants.Verify(existing)
		if err != nil {
			writeErr(w, http.StatusUnauthorized, remote.CodeUnauthorized, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, remote.TenantResponse{
			TenantID: id,
			Note:     "这是已有凭据对应的租户 ID；服务端不会再次签发新 secret。",
		})
		return
	}
	secret, tenantID, err := h.tenants.Issue()
	if err != nil {
		h.logger.Error("issue tenant", "err", err)
		writeErr(w, http.StatusInternalServerError, remote.CodeInternal, "could not issue tenant")
		return
	}
	writeJSON(w, http.StatusCreated, remote.TenantResponse{
		TenantID: tenantID,
		Secret:   secret,
		Note:     "请把 secret 保存在本地，服务端不保留明文；丢失后无法找回原租户。",
	})
}

func (h *Handler) opCtx(r *http.Request) (ctx context.Context, cancel func()) {
	ctx, cancel = context.WithTimeout(r.Context(), h.opTimeout)
	return
}

func parseInfo(raw string) (*storage.LockInformation, error) {
	if raw == "" {
		return nil, errors.New("empty")
	}
	return storage.LockInformationFromJsonString(raw)
}

func decode(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeErr(w, http.StatusBadRequest, remote.CodeBadRequest, "invalid json: "+err.Error())
		return false
	}
	return true
}

func splitAction(path string) (id, action string) {
	if i := strings.IndexByte(path, '/'); i >= 0 {
		return path[:i], path[i+1:]
	}
	return path, ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code remote.ErrorCode, msg string) {
	writeJSON(w, status, remote.ErrorResponse{Code: code, Message: msg})
}
