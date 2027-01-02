# 可观测性：锁指标的真实采集点与入站限流（2027-01-02）

## 问题

`metrics/metrics.go` 里早已定义了 `rate_limited_total` 与 `list_truncated_total`，
但上一轮审查发现两处都是**空壳**：

| 指标 | 定义位置 | 修复前调用点 |
|------|----------|--------------|
| `rate_limited_total{scope}` | `metrics/metrics.go:108,194` | **零调用**——服务端没有任何限流路径 |
| `list_truncated_total` | `metrics/metrics.go:120,199` | **零调用**——`server/handler.go` 的截断分支只写日志 |

结果：`/metrics` 里这两个指标永远是 0，任何告警规则都扫不到真实事件。
"指标存在"和"指标能报警"是两回事，这次把后者补上。

## 修复内容

### 1. `list_truncated_total` 接上真实采集点

`server/handler.go` 的 list 截断分支（`List` 达到 `MaxListItems` 时）：

```go
if truncated {
    _, _ = bw.WriteString(`],"truncated":true}`)
    if h.metrics != nil {
        h.metrics.IncListTruncated()
    }
    h.logger.Warn("list truncated", ...)
}
```

为什么必须走指标而不是只留日志：日志会被轮转掉，而截断意味着客户端拿到的是
**不完整的锁视图**——这必须能被监控长期观测并告警，否则只能等出事时翻日志。

### 2. 新增入站限流（`server/ratelimit.go`）

服务端此前完全没有 429 路径。新增的两级令牌桶：

- **每客户端**（默认按 `RemoteAddr` 的 host）：`--rate-limit-per-second` / `--rate-limit-burst`
- **全局**（保护底层存储）：`--rate-limit-global-per-second` / `--rate-limit-global-burst`

被拒时返回 `429` + `{"code":"rate_limited"}` + `Retry-After`，并计入
`rate_limited_total{scope="client"|"global"|"capacity"}`。

关键设计取舍（都写进了代码注释）：

| 决定 | 理由 |
|------|------|
| **零值不限流、默认关闭** | 升级后被 429 是最难排查的故障；限流是运维选择，不是"默认安全"的隐式收紧 |
| **不信任 `X-Forwarded-For`** | 除非显式 `--rate-limit-trust-proxy`（前面确有可信反代），否则伪造该头即可绕过限额 |
| **`/metrics` 与 `/v1/health` 豁免** | 监控与探活被限流会造成"服务看起来健康但抓不到数据"这种最难查的故障 |
| **署名路径用协议常量而非字面量** | 健康检查真实路径是 `/v1/health`；写死 `/health` 会让探活照样被限流（本轮就踩了，测试抓出来了） |
| **桶表上限 8192** | 被扫描器刷过的服务端的真实死法是内存被桶表撑爆：满了先回收空闲桶，仍满则显式背压拒绝新来源 |
| **时钟回拨不补令牌** | NTP 校正/容器迁移会让时间倒退；按绝对值补令牌等于把限流关掉 |

### 3. 两个测试抓出来的真实缺陷

1. **typed-nil 接口陷阱**：`*metrics.Registry` 塞进 `interface{}` 后 `!= nil` 为真，
   `IncRateLimited` 会在 nil 接收者上解引用 panic——而 panic 发生在**持锁期间**，
   顺带把整个限流器锁死（第一个 429 之后所有请求永久挂起）。
   修复：直接用 `*metrics.Registry` 类型，不做接口抽象。
2. **豁免路径写错**：见上表。

## 验证（可复现）

### 单元/集成测试

```bash
cd go-remote-storage
GOWORK=off go test -count=1 -run 'TestRateLimit|TestListTruncatedCounts' ./server/
# ok  github.com/storage-lock/go-remote-storage/server
```

覆盖：超额度 429 + `Retry-After` + 稳定错误码、零值不限流、指标计数与拒绝数相等、
`/v1/health` 豁免、时钟回拨不补令牌、桶表上限背压。

### 端到端演示（真实进程 + 真实请求 + 指标变化）

```bash
/tmp/rss --addr=127.0.0.1:18443 --data=/tmp/e2e2.db \
  --max-list-items=2 --rate-limit-per-second=20 --rate-limit-burst=30
```

| 步骤 | 命令 | 实测输出 |
|------|------|----------|
| 基线 | `curl /metrics \| grep list_truncated_total` | `remote_storage_list_truncated_total 0` |
| 建 3 条 + List | `PUT /v1/locks/{a,b,c}` 然后 `GET /v1/locks` | 响应带 `"truncated":true` |
| 连打 80 次 | `GET /v1/capabilities` × 80 | `200=34  429=46` |
| 指标变化 | `curl /metrics` | `list_truncated_total 1`、`rate_limited_total{scope="client"} 46` |

**46 = 实际被拒次数**，指标与现场一致；且 429 也进了访问日志（`status=429`），
指标与日志两条观测路径互相印证。

### 反向验证（这些测试修复前会红）

- 去掉 `IncListTruncated` 调用 → `TestListTruncatedCountsMetric` 失败（`list_truncated_total` 不变）
- 把限流器改回接口抽象或把匿名函数返回 `(nil, 200)` → `TestRateLimitCountsMetric` 失败
- 豁免路径改回字面量 `/health` → `TestRateLimitRejectsBeyondBudget` 失败（探活被 429）

## 遗留风险

1. **限流是进程内的**。多实例部署时每个实例独立计数，合计额度会超出预期；
   全局额度同理。要精确跨实例限额，需要把计数器放到共享存储（coordination 的
   `RateLimiter` 可以，但那会引入一次 CAS/请求，不适合作为 HTTP 入口的守卫）。
   实践中入口限流通常交给 nginx `limit_req`，本进程内限流是"最后一道"。
2. **`scope=capacity` 语义**：桶表满导致的拒绝会同时计入该维度，但它和"请求太快"
   不是一回事，运维应分开看。
3. **没有按租户限流**。租户模式下仍按 IP 计；共享出口 NAT 后的多租户会互相影响。
   按租户限流需要把 `authenticateTenant` 挪到限流器之前，会改变鉴权顺序，留待有真实需求时再做。
