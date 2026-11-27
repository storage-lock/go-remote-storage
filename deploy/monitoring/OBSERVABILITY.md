# 可观测性全景

这份文档回答一个问题：**整个产品的日志和监控，到底覆盖了什么、还有哪里不支持。**

## 三层模型

```
┌─────────────────────────────────────────────────────┐
│ 指标 (Metrics)  — 「出问题了吗？什么趋势？」          │
│   /metrics 端点，Prometheus 抓取                     │
│   label 严格低基数，可安全聚合                        │
└─────────────────────────────────────────────────────┘
┌─────────────────────────────────────────────────────┐
│ 日志 (Logs)  — 「哪次请求？什么原因？」               │
│   JSON 结构化，带 request_id，凭据零泄露              │
└─────────────────────────────────────────────────────┘
┌─────────────────────────────────────────────────────┐
│ 追踪 (Traces) — 「这一次调用在系统里怎么走的？」       │
│   OpenTelemetry span，按请求维度，可含 lock.id         │
└─────────────────────────────────────────────────────┘
```

三层的 label 策略**刻意不同**：

| 层 | 能否含 lock_id / owner_id | 原因 |
|---|---|---|
| 指标 | **不能** | 聚合存储，每个新 id 都是一条新时序，会打爆 Prometheus |
| 日志 | 可以（需谨慎） | 按请求存储，但凭据必须脱敏 |
| 追踪 | **可以** | 按单次调用存储，本来就是用来定位具体请求的 |

## 服务端（两个进程）

### `remote-storage-server`

| 能力 | 状态 | 说明 |
|---|---|---|
| 访问日志 | ✅ | 每请求一条，request_id / 方法 / 路径 / 状态 / 耗时 / IP |
| 结构化日志 | ✅ | JSON（生产）/ text（人读），`--log-level` / `--log-format` |
| 安全事件 | ✅ | `auth_failure` / `rate_limited`（聚合）/ `panic_recovered` |
| 凭据脱敏 | ✅ | 中间件不记录头/体/查询串，有测试断言 |
| Prometheus 指标 | ✅ | `/metrics`，13 类指标 |
| 低基数保证 | ✅ | 路由归一化 + 状态码归 4 类 + 未知路径归 `other` |
| 健康检查 | ✅ | `/v1/health` 真的打一次存储，不是只回 ok |
| 日志轮转 | ✅ | journald（systemd）/ logrotate（文件） |

### `storage-lock-cloud-api`

| 能力 | 状态 |
|---|---|
| 访问日志 + request_id | ✅ |
| 安全事件（auth_failure / rate_limited / storage_error） | ✅ |
| 凭据零泄露（含 `X-Tenant-Secret`） | ✅ 有测试 |
| Prometheus 指标（namespace `storage_lock_cloud`） | ✅ |
| 健康检查 | ✅ |

## 客户端库层（可选挂载）

这些是**库**，不是服务，按需挂到 `options.EventListeners` 上：

| 模块 | 用途 | 数据敏感度 |
|---|---|---|
| `go-storage-lock-prometheus` | 把锁事件转成 Prometheus 指标 | 不含 lock_id / owner_id（低基数） |
| `go-storage-lock-otel` | 把锁事件转成 OTel span | **含** `lock.id` / `lock.owner_id`（追踪需要） |
| `go-storage-lock-auditlog` | JSON Lines 审计日志 | 含 owner_id（审计需要追溯谁持有） |
| `go-zap-logger-event-listener` | 把事件打进现有 zap 管道 | 取决于 zap 配置 |
| `go-event-listener-stdout` | 打印到 stdout | 调试用 |

已验证：这三个主要模块都能挂到 `RemoteStorage` 客户端上正常采集
（prometheus 采到事件计数与耗时，otel 采到 33 个 span，auditlog 写 JSON Lines）。

**注意**：库层监听器观察的是**客户端的本地事件**，不是服务端全局状态。
想知道整个集群有多少锁操作，看服务端的 `/metrics`。

## 明确不支持 / 不要做的

| 项 | 原因 |
|---|---|
| 服务端指标带 lock_id 维度 | 会导致 Prometheus 时序爆炸 |
| `/metrics` 经 nginx 暴露到公网 | 虽不含租户 ID，但泄露流量规模与错误率 |
| 审计日志含凭据 | 违反最基本的安全要求 |
| 逐条打限流命中日志 | 被攻击时日志本身成为放大攻击面；已改成周期聚合 |
| 用日志算精确指标 | 日志是排查用的，聚合应该用 metrics |

## 排障路径

```
告警（Alertmanager）
  → 看 Grafana 确认哪类指标异常（5xx？延迟？限流？）
  → 从告警时间点跳到 journald
  → 按 event 名过滤出具体请求（带 request_id）
  → 用户报障时用 X-Request-Id 响应头直接定位
  → 需要看调用链时，追 OTel span（带 lock.id）
```

## 快速自检

```bash
# 指标是否在
curl -s http://127.0.0.1:8443/metrics | grep -c remote_storage_

# 健康是否真检查存储
curl -s http://127.0.0.1:8443/v1/health

# 日志是否有 request_id
journalctl -u remote-storage-server -o json | jq -r '.request_id' | grep -v null | head -3

# 凭据是否泄露（应为 0）
journalctl -u remote-storage-server --since "1h ago" | grep -c "Bearer " || true
```
