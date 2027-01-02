// Package server 的入站限流。
//
// 为什么放在 server 包而不是单独一个 middleware 包：限流要和服务端已有
// 的"哪些路径豁免"、租户识别的时机保持一致，拆出去会让两边慢慢漂移。
//
// 设计取舍：
//   - **零外部依赖**。go-remote-storage 目前只依赖标准库 + prometheus + sqlite，
//     引一个限流库不值得。令牌桶就是 20 行代码。
//   - **两级限流**：全局（保护底层存储）与每客户端（防单点滥用）。两级分开统计，
//     否则一个刷接口的客户端会把全局额度吃光却看不出来是谁。
//   - **默认关闭**。限流会改变已有部署的行为；老用户升级后请求被 429 是最糟的体验。
//     想要就显式打开（--rate-limit-per-second / --rate-limit-global-per-second）。
//   - **IP 取自 RemoteAddr，不信任 X-Forwarded-For**。除非运维显式声明"我在可信反代后面"，
//     否则伪造一个头就能绕过限额。信任头是部署决定的，不是默认值。
//   - **桶表有上限**。几十万个不同源 IP 会把 map 撑爆，这是被扫描器刷过的服务端的真实死法。
package server

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	remote "github.com/storage-lock/go-remote-storage"
	"github.com/storage-lock/go-remote-storage/metrics"
)

// RateLimitOptions 配置入站限流。零值表示不限制。
type RateLimitOptions struct {
	// PerSecond 是每个客户端标识每秒允许的请求数。<=0 表示不限制单客户端。
	PerSecond float64
	// Burst 是单客户端允许的突发量；<=0 时取 PerSecond（至少 1）。
	Burst int
	// GlobalPerSecond 是所有请求合计的每秒上限。<=0 表示不限制总量。
	GlobalPerSecond float64
	// GlobalBurst 是全局突发量；<=0 时取 GlobalPerSecond（至少 1）。
	GlobalBurst int

	// MaxClients 限制桶表条目上限，默认 8192。
	// 达到上限时先清扫空闲桶；仍满则拒绝新客户端（同样计 rate_limited）。
	// 这是显式背压：宁可在边界上拒绝，也不让一个扫描器把内存吃光。
	MaxClients int

	// TrustProxyHeader 为 true 时从 X-Forwarded-For 的第一个地址取客户端标识。
	// 只有确认前面是可信反代（会覆盖该头）时才可开启，否则任何人都能伪造来源绕过限额。
	TrustProxyHeader bool

	// Now 可注入时钟，用于测试。nil 表示 time.Now。
	Now func() time.Time
}

// RateLimiter 是 RateLimitOptions 的编译结果，可复用（每次请求共享桶表）。
type RateLimiter struct {
	perSecond       float64
	burst           float64
	globalPerSecond float64
	globalBurst     float64
	maxClients      int
	trustProxy      bool
	now             func() time.Time
	metrics         metricsHandle

	mu         sync.Mutex
	clients    map[string]*tokenBucket
	global     *tokenBucket
	lastSweeps time.Time
}

// tokenBucket 是一个标准令牌桶。tokens 用 float 是为了支持小于 1 的速率（如 0.5 rps）。
type tokenBucket struct {
	tokens float64
	last   time.Time
}

// NewRateLimiter 校验并构造限流器；全部为 0 时返回 nil（表示不限流）。
func NewRateLimiter(opts RateLimitOptions, reg *metrics.Registry) (*RateLimiter, error) {
	if opts.PerSecond <= 0 && opts.GlobalPerSecond <= 0 {
		return nil, nil
	}
	if opts.PerSecond < 0 || opts.GlobalPerSecond < 0 {
		return nil, &rateLimitConfigError{"rate must not be negative"}
	}
	rl := &RateLimiter{
		perSecond:       opts.PerSecond,
		burst:           burstOr(opts.Burst, opts.PerSecond),
		globalPerSecond: opts.GlobalPerSecond,
		globalBurst:     burstOr(opts.GlobalBurst, opts.GlobalPerSecond),
		maxClients:      opts.MaxClients,
		trustProxy:      opts.TrustProxyHeader,
		now:             opts.Now,
		clients:         make(map[string]*tokenBucket),
	}
	if rl.maxClients <= 0 {
		rl.maxClients = 8192
	}
	if rl.now == nil {
		rl.now = time.Now
	}
	if reg != nil {
		rl.metrics = reg
	}
	if rl.globalPerSecond > 0 {
		rl.global = &tokenBucket{tokens: rl.globalBurst}
	}
	return rl, nil
}

type rateLimitConfigError struct{ msg string }

func (e *rateLimitConfigError) Error() string { return e.msg }

// 指标注册表类型直接写死：用接口抽象时，一个 typed-nil 的 *metrics.Registry
// 装进接口后 != nil，调用时会在 nil 接收者上解引用并 panic（并且是在持锁时 panic，
// 顺带把整个限流器锁死）。这种"看起来能解耦、实际挖坑"的抽象不值得。
type metricsHandle = *metrics.Registry

func burstOr(burst int, perSecond float64) float64 {
	if burst > 0 {
		return float64(burst)
	}
	if perSecond < 1 {
		return 1
	}
	return math.Ceil(perSecond)
}

// Middleware 返回限流中间件。rl 为 nil 时直接透传。
//
// 豁免路径：/metrics 与 /health 不计入限额。监控与探活被限流会造成
// "服务看起来很健康，但 Prometheus 抓不到数据"这种最难查的故障。
func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	if rl == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isExemptPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		now := rl.now()
		key := rl.clientKey(r)

		rl.mu.Lock()
		allowed, retryAfter := rl.allow(now, key)
		rl.mu.Unlock()

		if allowed {
			next.ServeHTTP(w, r)
			return
		}
		if retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(retryAfter.Seconds()))))
		}
		writeErr(w, http.StatusTooManyRequests, remote.CodeRateLimited, "rate limit exceeded; retry later")
	})
}

// isExemptPath 判断路径是否豁免限流。
//
// 用协议常量而不是字面量：健康检查的真实路径是 /v1/health，
// 写死 "/health" 会让探活被限流而监控以为服务挂了——这类"看起来对"的
// 字面量正是最容易漏掉的那类 bug。
func isExemptPath(path string) bool {
	switch path {
	case "/metrics", remote.RouteHealth:
		return true
	}
	return false
}

// clientKey 取客户端标识：默认用 RemoteAddr 的 host；开启信任代理时用 XFF 首段。
func (rl *RateLimiter) clientKey(r *http.Request) string {
	if rl.trustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			if i := indexComma(xff); i > 0 {
				return trimSpace(xff[:i])
			}
			return trimSpace(xff)
		}
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

func indexComma(s string) int {
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			return i
		}
	}
	return -1
}

func trimSpace(s string) string {
	start := 0
	for start < len(s) && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	end := len(s)
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}

// allow 判定请求是否放行，并给出建议的重试等待。
//
// 两级都必须通过：先扣全局，再扣客户端。先扣全局是为了让"总量已满"时
// 不白扣客户端额度——否则客户端会以为自己被单独惩罚，而在总量放开后又立刻再被拒。
//
// 全局被拒时客户端额度**不扣**：这个请求根本没到客户端那一层。
func (rl *RateLimiter) allow(now time.Time, key string) (bool, time.Duration) {
	if rl.globalPerSecond > 0 {
		if !rl.global.take(now, rl.globalPerSecond, rl.globalBurst) {
			rl.inc("global")
			return false, rl.global.retryAfter(rl.globalPerSecond)
		}
	}
	if rl.perSecond > 0 {
		b, ok := rl.clientBucket(now, key)
		if !ok {
			// 桶表已满且无法回收：拒绝新客户端，但不影响已有客户端。
			rl.inc("capacity")
			return false, time.Second
		}
		if !b.take(now, rl.perSecond, rl.burst) {
			rl.inc("client")
			return false, b.retryAfter(rl.perSecond)
		}
	}
	return true, 0
}

// clientBucket 取（或新建）客户端桶。返回 false 表示表已满且无法回收。
func (rl *RateLimiter) clientBucket(now time.Time, key string) (*tokenBucket, bool) {
	if b, ok := rl.clients[key]; ok {
		return b, true
	}
	if len(rl.clients) >= rl.maxClients {
		rl.sweep(now)
		if len(rl.clients) >= rl.maxClients {
			return nil, false
		}
	}
	// 新桶按满额开始：第一次请求不该因为"桶里没令牌"被拒。
	b := &tokenBucket{tokens: rl.burst, last: now}
	rl.clients[key] = b
	return b, true
}

// sweep 回收已经回满的桶。每次最多扫一遍，避免桶表过期时反复全扫。
//
// 判据：桶里的令牌已回到上限 → 再闲置多久都和新建一个桶等价，可以删。
// 这比"按时间删"更准：速率不同时闲置窗口也不同。
func (rl *RateLimiter) sweep(now time.Time) {
	rl.lastSweeps = now
	for k, b := range rl.clients {
		if b.tokens >= rl.burst {
			// 先把令牌补到当前时刻再判断，否则一个刚建的桶永远满足条件。
			b.refill(now, rl.perSecond, rl.burst)
			if b.tokens >= rl.burst {
				delete(rl.clients, k)
			}
		}
	}
}

func (rl *RateLimiter) inc(scope string) {
	if rl.metrics != nil {
		rl.metrics.IncRateLimited(scope)
	}
}

// take 扣一个令牌，返回是否成功。
func (b *tokenBucket) take(now time.Time, rate, burst float64) bool {
	b.refill(now, rate, burst)
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// refill 按流逝时间补令牌，封顶 burst。
func (b *tokenBucket) refill(now time.Time, rate, burst float64) {
	if now.Before(b.last) {
		// 时钟回拨（NTP 校正、容器迁移）：不补，也不倒退，避免凭空多出令牌。
		return
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * rate
		if b.tokens > burst {
			b.tokens = burst
		}
		b.last = now
	}
}

// retryAfter 估算"要等多久才攒够一个令牌"。
func (b *tokenBucket) retryAfter(rate float64) time.Duration {
	if rate <= 0 {
		return 0
	}
	missing := 1 - b.tokens
	if missing <= 0 {
		return 0
	}
	d := time.Duration(missing / rate * float64(time.Second))
	if d < time.Millisecond {
		d = time.Millisecond
	}
	return d
}

// Stats 返回当前桶表规模，供测试与诊断使用。
func (rl *RateLimiter) Stats() (clients int) {
	if rl == nil {
		return 0
	}
	rl.mu.Lock()
	defer rl.mu.Unlock()
	return len(rl.clients)
}
