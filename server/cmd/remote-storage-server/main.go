// remote-storage-server 把本地存储暴露成远程 Storage 服务。
//
// 典型部署：一台 VPS 跑它（SQLite 落盘），任意机器上的进程用 client 连过来当本地存储用。
package main

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
	remote "github.com/storage-lock/go-remote-storage"
	"github.com/storage-lock/go-remote-storage/identity"
	remote_logx "github.com/storage-lock/go-remote-storage/logx"
	"github.com/storage-lock/go-remote-storage/metrics"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-remote-storage/tenant"
	sqlite3_storage "github.com/storage-lock/go-sqlite3-storage"
	"github.com/storage-lock/go-storage"
	_ "modernc.org/sqlite"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	registerSQLite3Alias()

	addr := flag.String("addr", envOr("REMOTE_STORAGE_ADDR", "127.0.0.1:8443"), "监听地址")
	data := flag.String("data", envOr("REMOTE_STORAGE_DATA", "remote-locks.db"), "SQLite 数据路径；空表示仅内存（重启即丢）")
	token := flag.String("token", envOr("REMOTE_STORAGE_TOKEN", ""), "访问令牌；为空表示不鉴权（仅适合回环/内网）")
	tlsCert := flag.String("tls-cert", os.Getenv("REMOTE_STORAGE_TLS_CERT"), "TLS 证书")
	tlsKey := flag.String("tls-key", os.Getenv("REMOTE_STORAGE_TLS_KEY"), "TLS 私钥")
	maxList := flag.Int("max-list-items", 20000, "List 一次返回的最大条数；超过时标记 truncated")
	logLevel := flag.String("log-level", envOr("REMOTE_STORAGE_LOG_LEVEL", "info"),
		"日志级别：debug/info/warn/error")
	logFormat := flag.String("log-format", envOr("REMOTE_STORAGE_LOG_FORMAT", "json"),
		"日志格式：json（生产，便于采集）或 text（人读）")
	metricsEnable := flag.Bool("metrics", true, "是否暴露 /metrics（Prometheus 指标）")
	tenantMode := flag.Bool("tenant-mode", envBool("REMOTE_STORAGE_TENANT_MODE"),
		"免注册租户模式：客户端 POST /v1/tenant 领取 secret，各租户的锁互相不可见")
	identityID := flag.String("identity", envOr("REMOTE_STORAGE_IDENTITY", "storage-lock-cloud/default"),
		"服务端对外声明的稳定身份，与域名无关。迁移域名时保持不变，"+
			"客户端才能确认新地址仍是同一个服务并复用原租户凭据")
	identityKey := flag.String("identity-key", envOr("REMOTE_STORAGE_IDENTITY_KEY", ""),
		"身份签名的 Ed25519 私钥文件（首次启动自动生成，0600）。"+
			"启用后 capabilities 与 /v1/discovery 会附带可验证签名；"+
			"**这是防止冒充者骗取租户 secret 的唯一手段，公网部署必须开启**")
	publicURL := flag.String("public-url", envOr("REMOTE_STORAGE_PUBLIC_URL", ""),
		"本节点对外公布的地址（如 https://locks.your-domain.example）。"+
			"用于身份签名与发现文档；反代后面不填会按 X-Forwarded-* 推断")
	succeed := flag.String("successors", envOr("REMOTE_STORAGE_SUCCESSORS", ""),
		"发现文档公布的其它可用地址，逗号分隔 url[|说明]。用于灰度迁移，"+
			"每一条都会带上本节点私钥的签名")
	printDiscovery := flag.Bool("print-discovery", false,
		"生成并打印一份签名的发现文档后退出。"+
			"用于把静态副本发布到 jsDelivr/GitHub 这类\"即使服务端全挂也还在\"的位置，"+
			"让客户端在新机器上也能找到当前地址")
	retentionStr := flag.String("retention", envOr("REMOTE_STORAGE_RETENTION", "720h"),
		"已释放锁记录的保留时长（如 720h=30 天）；0 表示不清理")
	retentionInterval := flag.Duration("retention-interval",
		envDuration("REMOTE_STORAGE_RETENTION_INTERVAL", time.Hour),
		"两轮清理间隔（默认 1h）。日志里打印的必须与实际生效值一致")
	sweepStale := flag.Duration("sweep-stale", 0,
		"一次性清理僵尸记录后退出：删除租约过期超过该时长的记录（如 168h），0 表示不执行。"+
			"僵尸=持有者崩溃后再没释放、永久占库的记录；后台清理永远不会碰它们")
	ratePerSecond := flag.Float64("rate-limit-per-second",
		envFloat("REMOTE_STORAGE_RATE_LIMIT_PER_SECOND", 0),
		"每个客户端（默认按 RemoteAddr）每秒允许的请求数；0 表示不限流。"+
			"被限流的请求返回 429 + code=rate_limited，并计入 rate_limited_total")
	rateBurst := flag.Int("rate-limit-burst", envInt("REMOTE_STORAGE_RATE_LIMIT_BURST", 0),
		"单客户端允许的突发量；0 表示等于每秒速率（至少 1）")
	rateGlobal := flag.Float64("rate-limit-global-per-second",
		envFloat("REMOTE_STORAGE_RATE_LIMIT_GLOBAL_PER_SECOND", 0),
		"全局每秒请求上限（保护底层存储）；0 表示不限。两级同时生效时说 429 的原因是 global/client")
	rateTrustProxy := flag.Bool("rate-limit-trust-proxy",
		envBool("REMOTE_STORAGE_RATE_LIMIT_TRUST_PROXY"),
		"从 X-Forwarded-For 首段取客户端 IP。**只有前面是可信反代时才能开**："+
			"否则任何人伪造该头即可绕过限额")
	purgePrefix := flag.String("purge-prefix", "",
		"高危：一次性删除所有以该前缀开头的记录后退出（不区分持有状态）。"+
			"用于清理压测数据/已注销租户，会让 fencing token 回退。前缀至少 12 字符")
	flag.Parse()

	logger, err := newLogger(*logLevel, *logFormat)
	if err != nil {
		return err
	}
	slog.SetDefault(logger)

	// --print-discovery 只读身份私钥、不碰数据库：它要在运维机器上跑，
	// 那里通常没有锁服务的数据库，也不该因为缺库而失败。
	if *printDiscovery {
		return printSignedDiscovery(*identityKey, *identityID, *publicURL, *succeed)
	}

	store, closer, err := openStorage(context.Background(), *data)
	if err != nil {
		return err
	}
	defer closer()

	var reg *metrics.Registry
	if *metricsEnable {
		reg = metrics.New("remote_storage")
		reg.SetVersion(remote.Version)
	}

	var auth server.Authenticator
	var tenants *tenant.Key
	if *tenantMode {
		// 租户模式下不设 Bearer token：每个用户各拿一份 secret，
		// 再叠一层全局 token 只会让客户端配置变复杂，且无法区分到人。
		key, err := tenant.NewKey(os.Getenv("REMOTE_STORAGE_TENANT_KEY"))
		if err != nil {
			return err
		}
		tenants = key
		if strings.TrimSpace(os.Getenv("REMOTE_STORAGE_TENANT_KEY")) == "" {
			logger.Warn("租户模式未设置 REMOTE_STORAGE_TENANT_KEY，主密钥每次启动随机生成；" +
				"重启后所有既有租户凭据将失效")
		}
		if strings.TrimSpace(*token) != "" {
			logger.Warn("租户模式下忽略 REMOTE_STORAGE_TOKEN；租户凭据由 /v1/tenant 签发")
		}
	} else if strings.TrimSpace(*token) != "" {
		auth = server.BearerAuth{Token: *token}
	} else {
		logger.Warn("未设置 REMOTE_STORAGE_TOKEN，服务无鉴权；只应监听回环或内网")
	}

	// 用带指标的包装器记录每次底层存储操作的耗时与结果。
	if reg != nil {
		store = metrics.WrapStorage(store, reg)
	}
	// 身份签名密钥：启用后客户端才能验证"新地址是不是同一个服务"。
	// 公网部署不开启意味着任何 DNS 劫持者都能冒充身份收走用户的 secret，
	// 因此这里默认路径生成一份，且失败即拒绝启动（不是降级告警）。
	var idKey ed25519.PrivateKey
	keyFile := strings.TrimSpace(*identityKey)
	if keyFile == "" {
		keyFile = filepath.Join(filepath.Dir(*data), "identity.key")
		if *data == "" || strings.Contains(*data, ":memory:") {
			keyFile = "identity.key"
		}
	}
	if idKey, _, err = identity.LoadOrCreate(keyFile); err != nil {
		return fmt.Errorf("加载身份签名密钥失败（%s）: %w", keyFile, err)
	}
	logger.Info("identity signing enabled",
		"event", "identity_signing", "identity", *identityID,
		"public_key", identity.PublicKey(idKey), "key_file", keyFile)

	var successors []server.DiscoveryEndpointOption
	for _, spec := range strings.Split(*succeed, ",") {
		spec = strings.TrimSpace(spec)
		if spec == "" {
			continue
		}
		u, note, _ := strings.Cut(spec, "|")
		if u = strings.TrimSpace(u); u == "" {
			continue
		}
		successors = append(successors, server.DiscoveryEndpointOption{
			BaseURL: u, Note: strings.TrimSpace(note),
		})
	}

	h, err := server.New(server.Options{
		Storage: store, Authenticator: auth, Tenants: tenants, Logger: logger,
		MaxListItems: *maxList, Metrics: reg, Identity: *identityID,
		RateLimit: server.RateLimitOptions{
			PerSecond:        *ratePerSecond,
			Burst:            *rateBurst,
			GlobalPerSecond:  *rateGlobal,
			TrustProxyHeader: *rateTrustProxy,
		},
		IdentityKey: idKey, BaseURL: strings.TrimSpace(*publicURL), Successors: successors,
	})
	if err != nil {
		return err
	}

	// 保留期清理：释放走墓碑所以记录只增不减，磁盘必须有上限。
	var retention *server.Retention
	if ttl, perr := time.ParseDuration(*retentionStr); perr != nil {
		return fmt.Errorf("--retention 不是合法时长: %w", perr)
	} else if ttl > 0 {
		retention, err = server.NewRetention(server.RetentionOptions{
			Storage: store, TTL: ttl, Interval: *retentionInterval, Logger: logger,
		})
		if err != nil {
			return err
		}
		// 打印实际生效的间隔（不是命令行原值），否则 0 会让人以为"清理只跑一次"。
		logger.Info("retention configured", "ttl", retention.TTL().String(), "interval", retention.Interval().String())
	}

	// 一次性僵尸清理：删掉租约过期超过 --sweep-stale 的记录，然后退出。
	// 这是运维手动动作，不与后台清理共享开关——后台清理永不删 LockCount>0。
	if *sweepStale > 0 {
		if retention == nil {
			return errors.New("--sweep-stale 需要同时启用 --retention（要有个保留期基准）")
		}
		res, err := retention.SweepStale(context.Background(), *sweepStale)
		if err != nil {
			return err
		}
		logger.Info("stale sweep done",
			"event", "stale_sweep",
			"swept", res.Swept,
			"eligible", res.Eligible,
			"skipped_held", res.SkippedHeld,
			"failed", res.Failed)
		return nil
	}

	// 高危一次性清理：按前缀删记录后退出。
	if *purgePrefix != "" {
		if retention == nil {
			return errors.New("--purge-prefix 需要同时启用 --retention")
		}
		res, err := retention.PurgePrefix(context.Background(), *purgePrefix)
		if err != nil {
			return err
		}
		logger.Warn("purge done",
			"event", "purge",
			"prefix", *purgePrefix,
			"swept", res.Swept,
			"marked_for_cleanup", res.MarkedForCleanup,
			"eligible", res.Eligible,
			"failed", res.Failed,
			"truncated", res.Truncated)
		return nil
	}

	// 访问日志在最外层：包住所有路由，保证每个请求都有 request_id。
	srvHandler := h.Routes()
	if reg != nil {
		srvHandler = metrics.HTTPMiddleware(reg, srvHandler)
	}
	handler := remote_logx.Middleware(remote_logx.MiddlewareOptions{
		Logger:        logger,
		SlowThreshold: 2 * time.Second,
		OnSlow: func() {
			if reg != nil {
				reg.IncSlowRequest()
			}
		},
	})(srvHandler)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	// SIGQUIT 也要接住：`docker kill` 默认发 SIGKILL，但 SIGQUIT 会被 Go 运行时
	// 当成"打印所有 goroutine 栈并退出"的调试信号——日志里出现一大段栈会让人误判成崩溃。
	// 把它当成正常关停信号处理，容器编排下行为一致。
	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM, syscall.SIGQUIT)
	defer stop()

	if retention != nil {
		go retention.Run(ctx, ctx.Done())
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("remote-storage-server listening", "addr", *addr, "data", *data,
			"tls", *tlsCert != "", "auth", auth != nil)
		var err error
		if *tlsCert != "" && *tlsKey != "" {
			err = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
		} else {
			err = srv.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

func openStorage(ctx context.Context, path string) (storage.Storage, func(), error) {
	if strings.TrimSpace(path) == "" {
		return memory_storage.NewMemoryStorage(), func() {}, nil
	}
	opts := sqlite3_storage.NewSqlite3StorageOptions()
	opts.TableName = "remote_locks"
	cm, err := sqlite3_storage.NewSqlite3ConnectionManager(sqliteDSN(path))
	if err != nil {
		return nil, nil, err
	}
	opts.ConnectionManager = cm
	store, err := sqlite3_storage.NewSqlite3Storage(ctx, opts)
	if err != nil {
		return nil, nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	return store, func() { _ = store.Close(context.Background()) }, nil
}

// sqliteDSN 给数据文件路径追加并发相关参数。
//
// 参数之间必须用 "&"：写成 "(" 会让 mattn/go-sqlite3 静默忽略整串参数，
// 表现为高并发下随机 "database is locked"。有一次压测 11316 个请求出现 21 个 500，
// 就是这里拼错导致的。
func sqliteDSN(path string) string {
	// _wal_autocheckpoint=1000：每 1000 页自动 checkpoint 回收 WAL。
	// 没有它时 WAL 会随写入持续增长（实测 20000 次写入后 WAL 达 166MB 而主库只有 4.7MB）。
	// _auto_vacuum=incremental：删除后逐步回收主库空间，不要求一次性大量重写。
	const params = "_journal_mode=WAL&_busy_timeout=5000&_synchronous=FULL&_txlock=immediate" +
		"&_wal_autocheckpoint=1000&_auto_vacuum=incremental"
	if strings.Contains(path, "?") {
		return path + "&" + params
	}
	return path + "?" + params
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// envBool 解析 "1/true/yes/on" 为真，其余为假。
func envBool(k string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(k))) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

// envFloat 读浮点环境变量；未设置或解析失败时返回默认值。
func envFloat(k string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(k))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v < 0 {
		return def
	}
	return v
}

// envInt 读整数环境变量；未设置或解析失败时返回默认值。
func envInt(k string, def int) int {
	raw := strings.TrimSpace(os.Getenv(k))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return def
	}
	return v
}

// envDuration 读时长环境变量；未设置或解析失败时返回默认值。
func envDuration(k string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(k))
	if raw == "" {
		return def
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return def
	}
	return d
}

// printSignedDiscovery 生成一份可直接托管的签名发现文档并打印到 stdout。
//
// 用途：把静态副本发布到"即使服务端全挂也还在"的位置（jsDelivr / GitHub raw）。
// 客户端在新机器上没有任何本地状态时，就靠这份文档知道当前地址——
// 而它必须能被客户端内置的（或已钉住的）公钥验证，否则等于给攻击者指路。
func printSignedDiscovery(keyFile, identityID, publicURL, successors string) error {
	if strings.TrimSpace(publicURL) == "" {
		return errors.New("--print-discovery 需要 --public-url（签名覆盖的是这个地址，不能留空）")
	}
	priv, _, err := identity.LoadOrCreate(keyFile)
	if err != nil {
		return fmt.Errorf("加载身份签名密钥失败（%s）: %w", keyFile, err)
	}
	if len(priv) == 0 {
		return errors.New("--print-discovery 需要 --identity-key（没有私钥就无法生成可验证的文档）")
	}
	base := identity.NormalizeBaseURL(publicURL)
	doc := remote.DiscoveryResponse{
		Identity:  identityID,
		BaseURL:   base,
		PublicKey: identity.PublicKey(priv),
		Signature: identity.Sign(priv, identityID, base),
		UpdatedAt: time.Now().UTC().Format(time.RFC3339),
		Note:      "由 remote-storage-server --print-discovery 生成；内容与 /v1/discovery 一致",
	}
	for _, spec := range strings.Split(successors, ",") {
		spec = strings.TrimSpace(spec)
		if spec == "" {
			continue
		}
		u, note, _ := strings.Cut(spec, "|")
		u = identity.NormalizeBaseURL(u)
		if u == "" {
			continue
		}
		doc.Successors = append(doc.Successors, remote.DiscoveryEndpoint{
			BaseURL:   u,
			Signature: identity.Sign(priv, identityID, u),
			Note:      strings.TrimSpace(note),
		})
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(doc)
}
