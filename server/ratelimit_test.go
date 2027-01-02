package server_test

// 限流相关的服务端测试。
//
// 这里刻意只测"对外可见的行为"（HTTP 状态码、Retry-After、指标变化），
// 不测令牌桶内部字段：内部实现可以换，契约不能变。

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
	remote "github.com/storage-lock/go-remote-storage"
	"github.com/storage-lock/go-remote-storage/metrics"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/stretchr/testify/require"
)

func rateLimitedServer(t *testing.T, opts server.RateLimitOptions, reg *metrics.Registry) *httptest.Server {
	t.Helper()
	h, err := server.New(server.Options{
		Storage:   memory_storage.NewMemoryStorage(),
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Metrics:   reg,
		RateLimit: opts,
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	return srv
}

// TestRateLimitRejectsBeyondBudget 超过每客户端额度必须回 429 + 稳定错误码。
//
// 用 retry 循环打同一个 httptest 客户端：RemoteAddr 固定，正好是"同一客户端"。
func TestRateLimitRejectsBeyondBudget(t *testing.T) {
	srv := rateLimitedServer(t, server.RateLimitOptions{PerSecond: 1, Burst: 2}, nil)

	var codes []int
	for i := 0; i < 6; i++ {
		resp, err := http.Get(srv.URL + remote.RouteHealth)
		require.NoError(t, err)
		codes = append(codes, resp.StatusCode)
		resp.Body.Close()
	}

	// /health 是豁免路径：任何一次都不该被限流。
	// 这条断言本身就是契约——监控探活被限流会造成"看起来健康但抓不到数据"。
	for i, c := range codes {
		require.Equal(t, http.StatusOK, c, "第 %d 次请求 /health 应豁免限流", i)
	}

	// 非豁免路径：突发量内放行，超出的必须 429。
	var saw429 bool
	var lastBody []byte
	for i := 0; i < 8; i++ {
		resp, err := http.Get(srv.URL + remote.RouteCapabilities)
		require.NoError(t, err)
		if resp.StatusCode == http.StatusTooManyRequests {
			saw429 = true
			lastBody, _ = io.ReadAll(resp.Body)
			// 必须告诉客户端什么时候可以重试，否则客户端只能盲等或立刻重试。
			require.NotEmpty(t, resp.Header.Get("Retry-After"), "429 必须带 Retry-After")
		}
		resp.Body.Close()
	}
	require.True(t, saw429, "每秒 1 次、突发 2，8 次连打必须出现 429")
	require.Contains(t, string(lastBody), string(remote.CodeRateLimited),
		"429 的响应体必须带稳定错误码 rate_limited，客户端按它分支")
}

// TestRateLimitDisabledByDefault 零值配置必须完全不限流。
//
// 这是升级安全性：老部署不开这个开关，行为不能变。
func TestRateLimitDisabledByDefault(t *testing.T) {
	srv := rateLimitedServer(t, server.RateLimitOptions{}, nil)
	for i := 0; i < 20; i++ {
		resp, err := http.Get(srv.URL + remote.RouteCapabilities)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, "不限流时第 %d 次请求不该被拦", i)
		resp.Body.Close()
	}
}

// TestRateLimitCountsMetric 被拒的请求必须计入 rate_limited_total(scope)。
//
// 指标是这个能力可被运维验证的唯一出口：没有它，"开了限流"就只是口头承诺。
func TestRateLimitCountsMetric(t *testing.T) {
	reg := metrics.New("remote_storage_test")
	srv := rateLimitedServer(t, server.RateLimitOptions{PerSecond: 1, Burst: 1}, reg)

	base := scrapeRateLimited(t, srv.URL)
	require.Equal(t, 0.0, base["client"], "初始时 client 维度应为 0")

	rejected := 0
	for i := 0; i < 6; i++ {
		resp, err := http.Get(srv.URL + remote.RouteCapabilities)
		require.NoError(t, err)
		if resp.StatusCode == http.StatusTooManyRequests {
			rejected++
		}
		resp.Body.Close()
	}
	require.Greater(t, rejected, 0, "必须有请求被拒，否则这条测试没有验证对象")

	after := scrapeRateLimited(t, srv.URL)
	require.Equal(t, float64(rejected), after["client"],
		"rate_limited_total{scope=client} 必须等于被拒次数")
}

// TestListTruncatedCountsMetric 截断必须计入 list_truncated_total。
//
// 这条同时覆盖"指标有真实采集点"：修复前 IncListTruncated 全仓零调用。
func TestListTruncatedCountsMetric(t *testing.T) {
	reg := metrics.New("remote_storage_test")
	h, err := server.New(server.Options{
		Storage:      memory_storage.NewMemoryStorage(),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Metrics:      reg,
		MaxListItems: 2,
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	// 协议要求 PUT /v1/locks/{id} + information_json。
	// 直接构造 HTTP 请求而不是用 client，是为了在现场把"服务端自己的采集点"测出来，
	// 不经过客户端的任何包装。
	for _, id := range []string{"a", "b", "c"} {
		infoJSON, jerr := json.Marshal(map[string]any{"lock_id": id, "owner_id": "o", "version": 1})
		require.NoError(t, jerr)
		body, berr := json.Marshal(map[string]any{"version": 1, "information_json": string(infoJSON)})
		require.NoError(t, berr)
		req, rerr := http.NewRequest(http.MethodPut, srv.URL+remote.RouteLock+"/"+id, strings.NewReader(string(body)))
		require.NoError(t, rerr)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.Less(t, resp.StatusCode, 300, "建锁应成功，实际 %d", resp.StatusCode)
		resp.Body.Close()
	}

	before := scrapeCounter(t, srv.URL, "remote_storage_test_list_truncated_total")
	resp, err := http.Get(srv.URL + remote.RouteLocks)
	require.NoError(t, err)
	var parsed struct {
		Truncated bool `json:"truncated"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&parsed))
	resp.Body.Close()
	require.True(t, parsed.Truncated, "3 条记录、上限 2，必须标记截断")

	after := scrapeCounter(t, srv.URL, "remote_storage_test_list_truncated_total")
	require.Equal(t, before+1, after, "截断一次，list_truncated_total 必须 +1")
}

// scrapeRateLimited 读 /metrics，取出 rate_limited_total 各 scope 的值。
func scrapeRateLimited(t *testing.T, baseURL string) map[string]float64 {
	t.Helper()
	out := map[string]float64{"global": 0, "client": 0, "capacity": 0}
	for _, line := range scrapeLines(t, baseURL) {
		if !strings.HasPrefix(line, "remote_storage_test_rate_limited_total{") {
			continue
		}
		scope := labelValue(line, "scope")
		idx := strings.LastIndex(line, " ")
		if idx < 0 {
			continue
		}
		var v float64
		require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(line[idx+1:])), &v))
		out[scope] = v
	}
	return out
}

func scrapeCounter(t *testing.T, baseURL, name string) float64 {
	t.Helper()
	for _, line := range scrapeLines(t, baseURL) {
		if strings.HasPrefix(line, name) && !strings.HasPrefix(line, "#") {
			idx := strings.LastIndex(line, " ")
			var v float64
			require.NoError(t, json.Unmarshal([]byte(strings.TrimSpace(line[idx+1:])), &v))
			return v
		}
	}
	return 0
}

func scrapeLines(t *testing.T, baseURL string) []string {
	t.Helper()
	resp, err := http.Get(baseURL + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return strings.Split(string(body), "\n")
}

// labelValue 从 Prometheus 文本行里取一个标签值。
func labelValue(line, label string) string {
	needle := label + `="`
	i := strings.Index(line, needle)
	if i < 0 {
		return ""
	}
	rest := line[i+len(needle):]
	j := strings.Index(rest, `"`)
	if j < 0 {
		return ""
	}
	return rest[:j]
}

// TestRateLimitClockSkewDoesNotGrantTokens 时钟回拨不能凭空增加额度。
//
// 容器迁移/NTP 校正会让时间倒退，若按绝对值补令牌，限流会被绕开。
func TestRateLimitClockSkewDoesNotGrantTokens(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	rl, err := server.NewRateLimiter(server.RateLimitOptions{
		PerSecond: 1, Burst: 1,
		Now: func() time.Time { return now },
	}, nil)
	require.NoError(t, err)
	require.NotNil(t, rl)

	h, err := server.New(server.Options{
		Storage:   memory_storage.NewMemoryStorage(),
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		RateLimit: server.RateLimitOptions{PerSecond: 1, Burst: 1, Now: func() time.Time { return now }},
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	// 第一次消耗掉唯一的令牌。
	resp, err := http.Get(srv.URL + remote.RouteCapabilities)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp.Body.Close()

	// 时钟回拨一小时：不能因此又多出一个令牌。
	now = now.Add(-time.Hour)
	resp, err = http.Get(srv.URL + remote.RouteCapabilities)
	require.NoError(t, err)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	resp.Body.Close()
}

// TestRateLimitCapBoundsBucketTable 桶表必须有上限，避免被扫描器撑爆内存。
//
// 这里不模拟上万个 IP（太慢），而是把 MaxClients 调到 2 看"第 3 个来源被拒"。
func TestRateLimitCapBoundsBucketTable(t *testing.T) {
	rl, err := server.NewRateLimiter(server.RateLimitOptions{
		PerSecond: 5, Burst: 5, MaxClients: 2,
	}, nil)
	require.NoError(t, err)

	var seen []int
	handler := rl.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	// httptest 的客户端来源固定，用 X-Forwarded-For 模拟不同客户端需要开信任。
	// 这里改用直接的 Handler 调用，能精确控制 RemoteAddr。
	for _, addr := range []string{"10.0.0.1:1", "10.0.0.2:2", "10.0.0.3:3"} {
		req := httptest.NewRequest(http.MethodGet, remote.RouteCapabilities, nil)
		req.RemoteAddr = addr
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		seen = append(seen, w.Code)
	}
	require.Equal(t, []int{200, 200, 429}, seen,
		"桶表上限为 2 时第三个来源被拒（显式背压，而不是无界增长）")
	_ = srv
}

var _ = context.Background
