# Changelog

## v0.2.7
_发布日期：2027-01-02_

### 修复

- **清理与删除路径的 TOCTOU（对象存储族会误删活记录）**：`DeleteWithVersion` 的
  「版本不匹配时一条都不改」只有声明了 `CapabilityAtomicDelete` 的后端才满足，
  S3/OSS/BOS 族是「读—比对—无条件删除」。服务端四条路径（保留期 `sweep`、
  僵尸 `SweepStale`、`PurgePrefix`、`DELETE /v1/locks/{id}`）此前一律直接
  `DeleteWithVersion`，比对通过到真正删除之间有人重新持有就会把活记录删掉，
  fencing token 归零、ABA 风险回归。现改走新增的 `server/cleanup.go` `removeOrMark`：
  声明了能力位的走原子删除，未声明的降级为 CAS 改写墓碑（版本 +1、
  `Extra["storage-lock-sweep-cleaned"]` 打标记），标记键与 `go-storage-lock`
  的 sweep 字面一致，两边不会互相重复改写。
- `RetentionResult` 新增 `MarkedForCleanup`，与 `Swept` 分开计数（物理删除才腾空间），
  日志 `retention_pass` / `retention_swept` / `purge` 同步打出该字段。
- `DELETE /v1/locks/{id}` 在降级路径上仍返回 200 + `status:"deleted"`
  （期望版本已推进，调用方语义不变），但新增 `deleted:false` 与
  `marked_for_cleanup:true`，如实告知记录没有被物理删除。
- 回归用例 `server/atomic_delete_test.go`（7 条）：用复刻 S3 语义的假存储把
  「比对通过后、删除前被重新持有」的窗口演出来，修复前 4 条红（两条直接报
  「记录被误删了」），修复后全绿，并守住「声明了能力的后端仍然真的删掉」。

### 新增
- **两级入站限流**（`server/ratelimit.go`）：全局并发 + 每租户速率，超限回 429 并带 `Retry-After`；
  `list_truncated_total` 接上真实采集点。设计记录 `docs/ops/2027-01-02-observability-and-rate-limit.md`。

## v0.2.6
_发布日期：2027-01-01_

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25

## v0.2.5
_发布日期：2026-12-30_

- build: 依赖对齐到 go-storage v0.2.0 / go-storage-lock v0.3.8

## v0.2.4
_发布日期：2026-12-30_

### 变更

- **文档与示例不再使用任何具体生产域名**：README、`deploy/discovery.json`、
  `--public-url` 帮助文本里的示例地址统一改成 `https://your-locks-server` /
  `https://locks.your-domain.example`。本项目的云地址由使用方显式提供，
  不内置公共托管地址；`deploy/discovery.json` 保持空文档（表示"尚未发布公共默认服务"）。


## v0.2.3

### 新增

- 服务端二进制可在 **CGO_ENABLED=0** 下构建：sqlite 驱动改为纯 Go 的
  `modernc.org/sqlite`（启动时注册成库期望的 `sqlite3` 名字，DSN 写法不变），
  升级 `go-sqlite3-storage` 到 v0.2.0。
  意义：VPS 上不再需要 C 工具链，一条静态二进制即可部署（Go 1.22 的老机器也能跑）。

### 修复

- 测试在无 CGO 环境下缺驱动：按 build tag 分流（CGO 用 mattn，纯 Go 用 modernc）。

## v0.2.0（未发布）

### 新增：地址可变但凭据不丢（发现 + 签名）

零配置方案里唯一的真实风险是"内置默认地址会过时"。三层防线：

- **重定向**：老入口还在时返回 308，客户端自动跟随（已实测自定义头与请求体都保留）。
- **签名发现文档**：`GET /v1/discovery` 与可托管到 jsDelivr/GitHub 的静态副本，
  公布"身份 + 当前地址 + 接替地址"，每一行都由服务端身份私钥签名。
  客户端在所有已知地址都连不上时自动拉取，验签通过后切换，
  并把新地址写到 `endpoints.json`——不需要重发 CLI、不需要人工改配置。
- **公钥钉住（TOFU）**：客户端首次接触时把身份公钥写进 `endpoints.json`，
  之后每次连接都要求签名由同一把公钥验证通过。冒充者即使自称同一身份、
  用一个自洽的签名，也会因为公钥不一致而被拒绝，**secret 不会被发出去**。

新增 `identity` 包（Ed25519 签名/验签，签名覆盖 `身份 + 规范化地址`）与：

- 服务端 `--identity-key`（首次启动自动生成 0600）、`--public-url`、`--successors`、
  `--print-discovery`（生成可发布的签名文档）；
- capabilities 与 401 响应都会回写 `X-Storage-Lock-Identity` /
  `-Identity-Public-Key` / `-Identity-Signature` / `-Base-URL`，
  保证"没带凭据也能完成身份可验证性检查"；
- 客户端 `Config.Fallbacks` / `DiscoveryOnFailure` / `ExplicitAddress` / `PinnedPublicKey`。

实测（真进程、真 SQLite、真网络）：老地址整台下线后，CLI 仅凭签名发现文档
自愈到新地址，旧锁与 fencing token 完整；冒充者的文档与直连冒充者均被拒绝，
且 `endpoints.json` 未被污染；公钥变化时报的是可行动的 `KeyChangedError` 而非笼统连接失败。

### 修复

- `endpoints.json` 的进程内缓存改为按文件路径区分。此前只缓存一份，
  切换 `STORAGE_LOCK_CONFIG_DIR` 后会把上一个目录钉住的公钥带进来，
  表现为"身份被冒充"的假故障。
- `learnEndpoint` 原先整体覆盖地址文件，会把刚钉住的 `public_key` 与
  `successors` 丢掉，导致下次启动又做一遍 TOFU。改为就地更新。
- `probe` 原先对 `/v1/capabilities` 打两次（先探身份、再拉能力），
  跨公网时建连时间翻倍；现在复用第一次的响应体，只在 401（租户模式首次还没凭据）时补第二次。
  `chaos_test.go` 里长期失败的 `TestSlowServerRespectsClientDeadline` 因此转为通过，
  且错误语义更准确（超时不再被误报成"连不上"）。
- 多候选地址重试时，`tenant_id` 不再因为 secret 已被加载而留空。
- 显式给了 `--dsn` / 环境变量地址时不再触发公网发现：用户已经把地址说死，
  不该再悄悄尝试内置托管文档。


### 新增：免注册租户模式（`--tenant-mode`）

公共服务的前提是"多个用户各用各的锁、彼此不可见"，而 v0.1 只有"整个服务一把
token"。现在服务端加 `--tenant-mode`：

- `POST /v1/tenant` 签发 `{tenant_id, secret}`，服务端不留明文 secret，
  只保留 HMAC 主密钥（`REMOTE_STORAGE_TENANT_KEY`）；
- 所有 lock id 落库前加 `tenant/<tenant_id>/` 前缀，`List` 按前缀过滤，
  记录里的 `lock_id` 对客户端还原成用户可见值；
- 客户端 `Config.TenantMode`：未配置 Secret 时自动领取并原子落盘
  （`~/.config/storage-lock/tenant-<服务端>.secret`，0600），
  同机所有进程复用同一份 → 多个 Agent 天然共享命名空间；
- 两种鉴权模式互斥（同时配置会拒绝启动）。

已验证：两个用户同名 lock 互不可见、互不阻塞；带别人前缀的 id 无法越界；
capabilities 探测同样需要凭据；20 并发抢锁 1 成功 19 冲突。

### 新增：保留期清理（默认 30 天）

释放锁写的是墓碑（物理删除会让 fencing token 回退），记录只增不减。
新增 `--retention 720h` + `--retention-interval`：

- 只删 `LockCount==0` 且超过保留期没变更的记录，**持有中的一律不碰**；
- 时间基准是服务端存储时间；每轮有 BatchSize 上限；`eligible` 反映积压量；
- 真实 SQLite 上已验证生效（`retention_swept swept=3`）。

### 新增：SLA 运维工具 `deploy/sla.py`

宿主机 `python3` 自带的 `sqlite3` 模块即可运行，无需额外依赖：

- `backup`：走 SQLite backup API 拿一致性快照（不是 `cp`，WAL 下 `cp` 会漏数据），
  备份完立刻 `integrity_check`，验不过返回非 0；
- `check`：完整性 + 外键 + 记录数；
- `checkpoint`：`wal_checkpoint(TRUNCATE)` 把 WAL 压回 0（批量清理后它会停在高水位，
  实测 70MB）；`--vacuum` 回收空闲页（实测 631 页里 628 页是空的）；
- `status`：磁盘水位、WAL 体积、`journal_mode` 是否符合预期；
- 四者都输出单行 JSON 且用退出码表达结果，可直接挂监控。
- 配套 `deploy/systemd/locks-sla.{service,timer}`：每小时备份，保留 7 份，
  备份后自动 check → checkpoint → status。

### 新增：两档管理员清理（§三档清理表见 README）

- `--sweep-stale 168h`：一次性清理"租约过期且没人释放"的僵尸记录；
- `--purge-prefix tenant/<id>/`：一次性按租户前缀清空（高危，前缀最少 12 字符）。
两者都跑完即退出，且要求同时给 `--retention`。

### 修复

- Prometheus `RouteLabel` 补 `/v1/tenant`，避免租户签发请求落到 `other` 而无法观测。
- `--retention-interval` 默认值从 `0` 改为 `1h`；日志改打**实际生效值**
  （此前出现 `"interval":0`，看起来像清理只跑一次）。
- 保留期清理每轮增加 DEBUG 级 `retention_pass` 日志，含 `skipped_held`，
  否则"跑了但一条没删"与"没跑"在日志上无法区分。
- 服务增加 `SIGQUIT` 处理：`docker kill` 时不再打印误导性的 goroutine 栈。

## v0.1.0

首个版本。

- 线协议 `v1`：capabilities / time / get / create / update / delete / list
- 服务端 `server`：包装任意满足 CAS + 可信时间的 `storage.Storage`，
  不满足则拒绝启动
- 客户端 `client`：实现 `storage.Storage`，能力原样转发、不缓存锁状态、
  不自行重试版本冲突、时间只取服务端
- 可执行程序 `remote-storage-server`（SQLite WAL 后端 + Bearer 鉴权）
- 错误码映射：`version_miss` → `ErrVersionMiss`，
  `lock_not_found` → `ErrLockNotFound`，`lock_exists` → `ErrLockAlreadyExists`
- 测试：真实 HTTP 服务下跑完整锁语义（互斥、并发临界区、FairLock 双实例、
  租约抢占、fencing token 单调、含 `/` 的 lock id、鉴权、协议版本、无 CAS 拒绝）

### 性能

- `List` 改为流式编码：边遍历边写 JSON，不再把全部锁攒进切片再序列化。
  20000 条时实测 RSS 从 **265MB 降到 19MB**（降 93%），响应时间不变（0.17s）。

## v0.1.9

> 说明：v0.1.8 的 tag 曾被 force push 修正，但模块代理缓存了旧快照，
> 下游 `go get` 可能拿到修正前的代码。因此发 v0.1.9 作为干净版本，
> **请使用 v0.1.9 而非 v0.1.8**。以后不再对已发布 tag 做 force push。

### 修复

- `RouteLabel` 改用精确前缀匹配。早期用子串匹配时 `/v1/locks` 会命中
  `/api/v1/locks`，导致两个服务的指标混在一起。

## v0.1.8

### 新增 Prometheus 指标

- `metrics` 包：HTTP（请求数/耗时/在飞/响应字节）、存储操作（按操作与结果）、
  鉴权失败、限流、List 截断、panic、慢请求、build_info。
- 低基数是硬约束：路由归一化（`/v1/locks/{id}`）、状态码归 2xx/4xx/5xx、
  随机路径归 `other`；绝不用 lock_id/owner_id/IP 当 label。有测试锁住。
- `WrapStorage` 只计时不改语义（版本冲突等错误原样传出），有测试断言。
- `--metrics=false` 可关闭。

### 监控配套

- `deploy/monitoring/prometheus-scrape.yml`、`alerts.yml`（11 条，PromQL 已用
  真实解析器校验）、`grafana-dashboard.json`（12 个面板）、`README.md`（含排障路径）。

## v0.1.7

### 新增 `logx` 日志体系

- 访问日志：每个请求一条，含 `request_id` / 方法 / 路径 / 状态 / 字节 / 耗时 / IP。
  按状态码分级：2xx-3xx DEBUG、4xx WARN、5xx ERROR；超过 2s 额外打 `slow_request`。
- `request_id` 回写到 `X-Request-Id` 响应头，便于用户报障时提供；客户端传入的 ID 会沿用。
- 安全事件独立打：`auth_failure` 只记 IP、路径、认证方案，**不记凭据**。
- **凭据绝不进日志**：中间件根本不记录请求头/请求体/查询串，比"先记再脱敏"更可靠。
  有测试断言日志里搜不到完整 token。
- 限流命中聚合统计（`RateLimitStats`），按周期输出。逐条打日志会在被攻击时
  把日志本身变成放大面。
- 日志级别/格式可配：`--log-level` / `--log-format`（json 生产、text 人读）。

## v0.1.6

### 修复与性能

- **WAL 无限膨胀**：默认 `wal_autocheckpoint` 在多连接下不生效，实测 20000 次写入后
  WAL 涨到 166MB 而主库只有 4.7MB。加 `_wal_autocheckpoint=1000` 与
  `_auto_vacuum=incremental` 后，14000 次写入时 WAL 稳定在 4.2MB。
- **`List` 改为流式编码**：20000 条时 RSS 从 265MB 降到 19MB（降 93%），
  响应时间不变（0.17s）。

## v0.1.5

### 修复

- **SQLite 并发参数拼错导致高并发下随机 500**。DSN 分隔符写成了 `(`
  （`?_journal_mode(WAL&_busy_timeout(5000...`），mattn/go-sqlite3 会静默忽略
  整串参数——WAL、busy_timeout、synchronous、txlock 全都没生效。
  实测 3 分钟混合负载 11316 个请求里出现 21 个 `database is locked`。
  改正为 `&` 后 WAL 真正启用（目录下出现 `-wal`/`-shm` 文件）。
- 加回归测试 `TestSQLiteDSNUsesAmpersand`，锁住这个坑。

## v0.1.4

### 新增背压

- `List` 增加条数上限（`MaxListItems`，默认 20000，命令行 `--max-list-items`）。
  超过上限时服务端在响应里标 `truncated: true`，**客户端遇到截断直接报错**，
  不会静默返回不完整列表——否则调用方会以为"锁就只有这么多"。

### 实测

18001 把锁时 List 完整返回 4.7MB / 0.17s；把上限调到 100 后
返回 100 条 + `truncated: true`，客户端明确拒绝。

## v0.1.3

只补测试，不改行为。

- 混沌测试（`chaos_test.go`）：
  - 响应丢失但服务端已处理 → 客户端必须报错，绝不返回成功
  - 服务端响应慢 → 客户端按自己的 ctx 超时返回，不等服务端
  - 16 个并发 Update 抢同一版本 → 恰好 1 个成功
- 网络分区（`partition_test.go`）：每 3 个请求断 1 个，
  6 个客户端反复抢锁，临界区零重叠
- 删除语义（`server/delete_test.go`）：版本不匹配不删、删不存在报 NotFound、
  不带 information_json 也能按版本删
- 健康检查真实性（`server/health_test.go`）：底层 GetTime 失败时返回 503，
  不再无条件回 ok
- 客户端方法全覆盖（`client/methods_test.go`）：Storage 接口每个方法都有断言，
  Init 在服务端关闭后必须失败

覆盖率：client 91.3%，server 75.8%，整体 69.4%（`cmd` 未计）。
