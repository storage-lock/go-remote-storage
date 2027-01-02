# go-remote-storage

把 `go-storage` 的 `Storage` 接口通过 HTTPS 暴露出来，让**任意机器上的任意进程**
把一台 VPS 上的锁存储当成自己的本地存储用。

## 为什么需要它

`go-storage-lock` 的正确性依赖存储提供**线性一致的 CAS**和**可信时间源**。
你有三种选择：

1. 每个客户端都连同一个 Redis/PostgreSQL/etcd —— 需要运维数据库、凭证分发、网络打通；
2. 每个客户端各用各的 SQLite/内存 —— **锁不成立**，两个进程各算各的；
3. 一台 VPS 跑这个服务，其他所有机器连过来 —— **本项目**。

第 3 种把"需要运维一个数据库"降级成"需要一台能跑二进制的小机器"，
同时保留了第 1 种的全部语义。

## 架构

```
┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│ 客户端 A    │  │ 客户端 B    │  │ 客户端 C    │
│ RemoteStorage│ │ RemoteStorage│ │ RemoteStorage│
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │  HTTPS + Bearer token          │
       └───────────────┬────────────────┘
                       ▼
          ┌────────────────────────┐
          │ remote-storage-server  │  ← 一台 VPS
          │  (只做协议转换)         │
          └───────────┬────────────┘
                      ▼
          ┌────────────────────────┐
          │ SQLite (WAL)           │  ← 唯一事实来源
          └────────────────────────┘
```

服务端**不理解锁语义**。它只把四类原子操作（create / update / delete / get）
原样转发给底层 Storage。锁算法全部在客户端，由 `go-storage-lock` 完成。

这一点很重要：服务端不做任何"补偿"，因为补偿必然意味着退化成非原子操作。

## 快速开始

### 1. 在 VPS 上起服务

```bash
go install github.com/storage-lock/go-remote-storage/server/cmd/remote-storage-server@latest

export REMOTE_STORAGE_TOKEN=$(head -c 32 /dev/urandom | base64)
remote-storage-server \
  --addr 127.0.0.1:8443 \
  --data /var/lib/remote-storage/locks.db \
  --token "$REMOTE_STORAGE_TOKEN"
```

服务会校验底层存储是否声明了 `CapabilityCAS` 与 `CapabilityReliableTime`，
不满足就**拒绝启动**——一个不能提供原子 CAS 的远程存储只会把错误传播给所有客户端。

### 两种身份模式

| 模式 | 启动参数 | 客户端 | 适用 |
|---|---|---|---|
| **租户模式**（推荐，公共/免注册） | `--tenant-mode` + 固定 `REMOTE_STORAGE_TENANT_KEY` | 首次自动领 secret，无需分发 token | 开放给多用户/多 Agent |
| 单 token | `--token $TOKEN` | 填同一个 token | 内网自用 |

租户模式下所有 lock id 落库前加 `tenant/<id>/` 前缀，`List` 只返回本租户的记录，
不同用户用同一个 lock id 也是两把互不干扰的锁，且互相看不到。

**`REMOTE_STORAGE_TENANT_KEY` 必须固定**（base64 ≥32 字节），否则每次重启随机生成，
所有既有用户的 secret 都会失效。

### 2. 在客户端使用

#### 租户模式（推荐给 Agent / 多机协作）

服务端用 `--tenant-mode` 启动时，客户端**不需要 token**，首次使用会自动领取一份
租户 secret 并落盘（`~/.config/storage-lock/tenant-<服务端>.secret`，0600）。
本机所有进程读同一份 secret，因此多个 Agent 天然共享同一个命名空间；
而不同用户的 secret 不同，锁完全隔离。

```bash
storage-lock-cli --storage=cloud --dsn=https://locks.example.com skills lock --id=job-42 --ttl=30s
```

也可以把地址固定到环境变量，之后就不用再写 `--dsn`：

```bash
export STORAGE_LOCK_CLOUD_URL=https://locks.example.com
storage-lock-cli --storage=cloud skills lock --id=job-42
```

Go 代码里等价于：

```go
store, err := client.New(ctx, client.Config{
    BaseURL:    "https://locks.example.com",
    TenantMode: true,   // 未配置 Secret 时自动领取并缓存
})
```

### 服务端地址会变，怎么办

客户端**没有内置默认地址**（本项目不自带公共托管服务），地址只会来自
`--dsn` / `STORAGE_LOCK_CLOUD_URL` / 本地 `endpoints.json` / 验签通过的发现文档。
把地址写进本地文件后，服务端迁机房/换域名就不需要动每一台机器。三层防线，
按"成本从低到高"排列：

| 场景 | 客户端行为 | 需要运维做什么 |
|---|---|---|
| 老地址还在 | 服务端 308 到新地址，客户端自动跟随（自定义头与请求体都保留） | 老入口配一条 308 |
| 老地址整台下线 | 拉**签名发现文档**，验签通过后切换并把新地址写回本地 | 发布一份签名的 `discovery.json` |
| 有人冒充同一身份 | 用**已钉住的公钥**验签失败 → 明确报错，绝不发送 secret | 无 |

**发现文档**（`deploy/discovery.json`）托管在 jsDelivr / GitHub raw：
它不依赖任何一台活着的服务端，所以老地址彻底消失后客户端仍能找到新地址。
生成方式：

```bash
# 直接从运行中的服务端抓现成的一份（内容与签名都是现成的）
curl -s https://your-locks-server/v1/discovery > deploy/discovery.json

# 或在运维机上离线生成
remote-storage-server --print-discovery \
  --identity storage-lock-cloud/default \
  --public-url https://locks.example.com \
  --identity-key /var/lib/remote-storage/identity.key \
  --successors "https://backup.example.com|备用节点"
```

**为什么必须签名**：身份字符串（`storage-lock-cloud/default`）是公开的，
任何人都能自称。只有用服务端身份私钥签出的 `identity + 地址`，
客户端用**首次接触时钉住的公钥**验证通过，才能证明"新地址确实是同一个服务"。
没有这一步，凭据迁移就等于凭据外泄——DNS 被劫持时攻击者能直接收走用户的 secret。

服务端启用方式：

```bash
remote-storage-server \
  --tenant-mode \
  --identity storage-lock-cloud/default \
  --public-url https://locks.example.com \
  --identity-key /var/lib/remote-storage/identity.key   # 首次启动自动生成，0600
```

反代后面**一定要配 `--public-url`**（或让 nginx 正确转发
`X-Forwarded-Proto` / `X-Forwarded-Host`）：签名覆盖的是"客户端实际会去连的地址"，
推断错了会验签失败。

**迁移时身份主密钥必须沿用**（`REMOTE_STORAGE_TENANT_KEY` 与 `identity.key`），
否则同一个 secret 推导出的 tenant_id 会变——这是安全模型的必然代价。

#### 显式 token（单租户内网部署）

服务端带 `--token` 启动时（未开 `--tenant-mode`），客户端填同一个 token：

```go
import (
    "github.com/storage-lock/go-remote-storage/client"
    storage_lock "github.com/storage-lock/go-storage-lock"
)

store, err := client.New(ctx, client.Config{
    BaseURL: "https://locks.example.com",
    Secret:  os.Getenv("REMOTE_STORAGE_TOKEN"),
})
if err != nil {
    log.Fatal(err)   // 探测阶段就会暴露连不上/无权限/协议不匹配
}

lock, err := storage_lock.NewStorageLock(store, "order-42")
owner := lock.NewOwnerId()
err = lock.Lock(ctx, owner)
```

之后的一切与本地存储完全一样：`TryLock`、`Renew`、读写锁、`FairLock`、
`WithLock`、fencing token、看门狗都可用。

## 持久化与 SLA

公共服务不能只是"跑起来了"，还要说清楚数据在什么情况下会丢、能恢复到什么程度。

### 落盘保证

底层是 SQLite，DSN 里写死了四个参数（`server/cmd/remote-storage-server` 的 `sqliteDSN()`）：

| 参数 | 值 | 含义 |
|---|---|---|
| `journal_mode` | WAL | 读写不互斥，崩溃后按 WAL 重放 |
| `synchronous` | FULL | **每次提交都 fsync**，进程被 `kill -9` / 断电不丢已返回成功的写 |
| `txlock` | immediate | 写事务一开始就拿写锁，避免升级锁时死锁 |
| `busy_timeout` | 5s | 短时争锁自动等待，而不是直接报错 |

`_wal_autocheckpoint=1000` + `_auto_vacuum=incremental` 控制 WAL 与主库体积
（实测 14000 次写入 WAL 稳定在 4MB 量级，不会无限膨胀）。

**数据库文件是唯一事实来源**，容器/进程重启不丢数据（见下方演练）。

### 运维工具 `deploy/sla.py`

不需要装 sqlite3 客户端，宿主机 `python3` 自带的 `sqlite3` 模块即可：

```bash
# 一致性在线备份（服务照常接受写入，走 SQLite backup API 而不是 cp）
python3 sla.py backup --db /srv/remote-storage/data/remote-locks.db \
                      --out /srv/remote-storage/backups --keep 7

# 完整性校验
python3 sla.py check  --db /srv/remote-storage/data/remote-locks.db

# WAL 截断（可选 --vacuum 回收空闲页）
python3 sla.py checkpoint --db /srv/remote-storage/data/remote-locks.db --vacuum

# 磁盘水位 / WAL 体积 / journal_mode 是否符合预期
python3 sla.py status --db /srv/remote-storage/data/remote-locks.db --disk-warn-pct 85
```

四个子命令都输出一行 JSON，且**用退出码表达结果**（0 正常、2 异常），可以直接挂进
监控或 systemd timer。`backup` 不会直接用 `cp` 拷贝——WAL 模式下那样会漏掉
尚未 checkpoint 的数据，备份出来是个坏库。备份完成后会立刻用 `integrity_check`
验一遍，验不过就返回非 0。

`checkpoint` 解决两个只在批量删除后才暴露的问题：

- **WAL 停在历史高水位**。实测批量清理后 WAL 卡在 70MB 而主库只有 2.4MB；
  `wal_checkpoint(TRUNCATE)` 把它压回 0。
- **主库留下一堆空页**。删掉上万条记录后实测 631 页里有 628 页是空的；
  `--vacuum` 在空闲页占比 ≥30% 时重写一次（VACUUM 需要额外磁盘与时间，
  所以阈值可调、默认不无脑触发）。

配套 unit 与 timer 见 `deploy/systemd/locks-sla.service` / `.timer`（默认每小时一次、
保留 7 份，备份后自动 check → checkpoint → status）。

### 灾难恢复演练（真实执行过）

流程与结果：

1. 写入 50 条锁记录；
2. 服务仍在运行时做在线备份；
3. `kill -9` 进程并**彻底删除**数据库文件（`remote-locks.db` 及其 `-wal`/`-shm`）；
4. 从备份还原，`check` 报 `record_count: 50`、`integrity_check: ok`；
5. 重启服务，同一租户 secret 读回全部 50 条，且能继续建新锁。

容器层面：`docker kill`（SIGKILL）后重启，锁记录原样读回，`RestartPolicy=unless-stopped`。
服务同时接住 `SIGTERM` 与 `SIGQUIT`，关停时不会在日志里打出误导性的 goroutine 栈。

线上验收脚本覆盖 9 项：公网可达、租户签发、`journal_mode=wal`、磁盘/WAL 无告警、
完整性校验、写入真的落到文件、kill -9 后数据完整、在线备份、单条隧道重启不影响服务。

### 公开部署的实测指标

测试拓扑：客户端 → 公网 HTTPS → 反向隧道 → 存储服务（SQLite WAL）→ `synchronous=FULL`。

| 场景 | 结果 |
|---|---|
| 单请求（含 TLS） | p50 **89ms**、min 77ms |
| 24 并发 keep-alive | **124 ops/s**，p50 89ms，p99 780ms，**0 错误** |
| 64 并发 keep-alive | **93 ops/s**，p50 228ms，**0 错误**（链路排队，非服务端） |
| 服务端自身处理耗时 | 全部 < 500ms（`remote_storage_http_request_duration_seconds`） |
| 直连隧道（绕过公网入口） | **415 ops/s**，p50 43ms |

读法：
- 吞吐上限由**出口链路**决定，不是 SQLite。服务端处理很快，瓶颈在公网入口路径。
- **客户端必须复用连接**（HTTP keep-alive）。每次新建连接会让吞吐掉一个数量级
  （实测 20 ops/s vs 124 ops/s）——CLI 每次都是新进程，所以设计目标不是高吞吐，
  而是"每次操作 90ms 内返回"。
- 对多 Agent 协调（每秒几十次加解锁）这个上限绰绰有余。

### 限度（诚实说明）

- **单节点**：SQLite 只能单机。要多地域/多副本，必须把底层换成 PostgreSQL/MySQL/Redis，
  见 `storage-lock-cloud-api/deploy/MULTI-NODE.md`。
- **备份是同机的**：`deploy/sla.py` 备份到同一台机器的另一个目录，防的是"误删/库损坏"，
  不防"整机丢失"。真要跨机，把 `--out` 指到一个已挂载的远端卷即可，代码不用改。
- **保留期 30 天**：超过期限的**已释放**记录会被清理。持有中的记录永远不删。
- **僵尸记录**：持有者崩溃/被抢占后再也没人来释放的记录会永久占库。
  后台清理有意不碰它们（见下），只有管理员显式执行 `--sweep-stale` 才会清。
- **出口依赖隧道**：公网入口是反向 SSH + 中转机 nginx。隧道由 systemd
  `Restart=always` 托管，实测杀掉后 4 秒自愈；中转机本身故障则入口不可用。

### 三种清理，权限与风险逐级递增

| 动作 | 触发方式 | 删什么 | 风险 |
|---|---|---|---|
| 保留期清理 | 后台，每小时 | 已释放且超过 30 天的记录 | 低（不碰持有中的） |
| `--sweep-stale 168h` | 管理员一次性 | 租约过期超过 168h 的僵尸 | 中（依赖时钟准确性） |
| `--purge-prefix tenant/<id>/` | 管理员一次性 | **该前缀下全部记录**，不管持有与否 | 高（fencing token 会回退） |

后两个都是**跑完立即退出**的一次性模式，必须同时给 `--retention`。
`--purge-prefix` 前缀至少要 12 个字符——防止一条命令清空整个库。

## 保留期（数据不会无限增长）

释放锁不会物理删除记录——删除会让 fencing token 回到 1 并产生 ABA，所以释放写的是
"墓碑"（`LockCount=0`、版本 +1）。代价是记录只增不减，公共服务必须有上限。

默认 `--retention 720h`（30 天）：只清理**已释放且 30 天没有变更过**的记录。

```bash
remote-storage-server --tenant-mode --retention 720h --retention-interval 1h
```

安全边界（这些是刻意的）：

- **持有中的记录一律不碰**（`LockCount>0`），哪怕租约早已过期——留一条过期记录
  不影响互斥性，抢锁时会正常抢占；误删正在被持有的记录却会让 fencing token 回退。
- 时间基准用**服务端存储时间**，不是本机时钟。
- 每轮最多删 `BatchSize`（默认 500）条，宁可下一轮继续，也不长时间占着数据库。
- 判定时间取 `LockBeginTime` 与 `LeaseExpireTime` 的较大值；记录缺时间字段就不删。

日志里每轮打一条 `retention_swept`，含 `swept`（删除数）、`eligible`（候选总数，
能看出积压）、`skipped_held`、`failed`、`truncated`。

## 协议

| 方法 | 路径 | 对应 Storage 方法 |
|---|---|---|
| GET | `/v1/capabilities` | `Capabilities()` / `GetName()` |
| POST | `/v1/tenant` | 租户模式：签发 `{tenant_id, secret}`（唯一免凭据接口） |
| GET | `/v1/health` | — |
| GET | `/v1/time` | `GetTime()` |
| GET | `/v1/locks/{id}` | `Get()` |
| PUT | `/v1/locks/{id}` | `CreateWithVersion()` |
| PATCH | `/v1/locks/{id}` | `UpdateWithVersion()` |
| DELETE | `/v1/locks/{id}` | `DeleteWithVersion()` |
| GET | `/v1/locks` | `List()` |

错误用**语义码**而不是只看 HTTP 状态：

| code | HTTP | 还原成 |
|---|---|---|
| `version_miss` | 409 | `ErrVersionMiss`（可重试） |
| `lock_not_found` | 404 | `ErrLockNotFound`（硬错误） |
| `lock_exists` | 409 | `ErrLockAlreadyExists` |

这个映射必须精确。上层 `go-storage-lock` 的抢占逻辑只把 `ErrVersionMiss`
当成"可以重试"，映射错了会让抢占路径死循环或直接失败。

## 跨网络要调重试间隔

`go-storage-lock` 默认 `VersionMissRetryInterval` 是 1 秒——为本地存储设计。
跨公网时单次 CAS 往返几十毫秒，多客户端争抢会让抢不到的一方等 1 秒才重试，
30 秒超时内试不了几次，会**饿死**。

实测：8 进程跨公网抢同一把锁，用默认值时有 2 个进程 30 秒超时；
改用推荐值后 80/80 全部成功、零重叠。

```go
// 固定 100ms（适合 RTT < 70ms）
opts := client.RecommendedOptions("order-42")

// 按实测 RTT 自适应（取 1.5 倍，下限 50ms）
rtt := measureRTT(store)          // 用几次 GetTime 的平均值
opts := client.RecommendedOptionsForRTT("order-42", rtt)

lock, err := storage_lock.NewStorageLockWithOptions(store, opts)
```

间隔不能小于单次 CAS 往返，否则会在网络上空转。

## 设计约束（都有测试覆盖）

**能力必须来自服务端。** 客户端 `Capabilities()` 原样转发服务端的声明，
不补全、不增强。能力是服务端的事，客户端无权替它背书。

**客户端不缓存锁状态。** 每次 CAS 都真的打到服务端。本地缓存会让两个客户端
都以为自己持有锁——这正是分布式锁最典型的失效方式。

**客户端不自己重试版本冲突。** `ErrVersionMiss` 原样返回，由上层决定策略。

**时间只来自服务端。** `GetTime()` 必须走 `/v1/time`，绝不回退本机时钟。
否则不同客户端在租约过期判断上各算各的。

**协议版本必须一致。** 不匹配就拒绝启动，不静默降级。

## 已验证

`go test ./...` 用真实 HTTP 服务（`httptest`）跑完整锁语义：

- 基础互斥
- 8 并发 × 10 轮临界区零重叠
- `FairLock` 双实例互斥（v0.0.7 那个 P0 漏洞的场景）
- 租约过期后可被抢占
- fencing token 单调递增
- 含 `/` 的 lock id 不被切坏
- 无 token 拒绝建连、协议版本不匹配拒绝启动
- 底层无 CAS 的存储被拒绝启动

## 部署到 VPS

一键安装（systemd）：

```bash
sudo git clone https://github.com/storage-lock/go-remote-storage.git
cd go-remote-storage && sudo ./deploy/install.sh
```

脚本会建专用用户、生成 token、编译安装、装 systemd unit（含 `MemoryMax=256M`
与 `ProtectSystem=strict` 等加固项），然后打印 nginx/TLS 下一步。

Docker：`docker build -f deploy/Dockerfile -t remote-storage .`，
数据挂卷到 `/data`，token 通过 `REMOTE_STORAGE_TOKEN` 固定。
Docker Hub 拉不动时用 `--build-arg RUNTIME_BASE=nginx:1.27-alpine`。

nginx 反代模板在 `deploy/nginx.conf`（强制 TLS + HSTS + 覆写 XFF）。

## 完整产品链路

```bash
# 1. 存储服务（唯一事实来源）
remote-storage-server --addr 127.0.0.1:8443 --data /var/lib/remote-storage/locks.db --token "$TOKEN"

# 2. 对外锁 API（storage-lock-cloud-api）
storage-lock-cloud-api --remote https://127.0.0.1:8443 --remote-token "$TOKEN"

# 3. nginx 终止 TLS，公网只开 443
```

`storage-lock-cloud-api` 的 `--remote` 参数就是为这个准备的：
配了它就不再用本地 SQLite，而是把 `go-remote-storage` 当后端。
这样同一台 VPS 可以同时对外提供锁 API，也可以被自己的其他服务直接用。

## 监控与日志

- **指标**：`/metrics` 暴露 Prometheus 指标（HTTP/存储/限流/鉴权/panic/慢请求），
  label 严格低基数（不用 lock_id/owner_id/IP）。`--metrics=false` 可关闭。
  其中 `list_truncated_total` 与 `rate_limited_total{scope}` 都有真实采集点：
  前者在 List 达到 `--max-list-items` 时 +1，后者每次 429 时 +1（见
  [docs/ops/2027-01-02-observability-and-rate-limit.md](docs/ops/2027-01-02-observability-and-rate-limit.md)）。
- **入站限流（默认关闭）**：`--rate-limit-per-second` / `--rate-limit-burst` 限单客户端，
  `--rate-limit-global-per-second` 限总量；超限返回 `429 + code=rate_limited + Retry-After`。
  `/metrics` 与 `/v1/health` 豁免。代理后面要用真实客户端 IP 时加 `--rate-limit-trust-proxy`
  （**只有前面是可信反代才能开**，否则伪造 `X-Forwarded-For` 即可绕过）。
- **日志**：结构化 JSON，每请求带 `request_id`（回写 `X-Request-Id`），
  安全事件用固定 `event` 名，**凭据绝不进日志**。
- **配套**：`deploy/monitoring/` 有 Prometheus 抓取配置、11 条告警规则
  （已用真实 PromQL 解析器校验）、Grafana 面板 JSON。

详见 [deploy/monitoring/README.md](deploy/monitoring/README.md)。

## 边界

- `List()` 一次性返回全部锁。规模在几十到几千把锁时没问题；
  更大规模需要改游标分页。
- 单个服务端是单点。要高可用，需要把底层换成 PostgreSQL/etcd 并跑多个
  `remote-storage-server` 实例——它们必须连**同一个**底层存储。
- 传输层必须 TLS。`--addr 127.0.0.1:8443` 是刻意的：公网入口交给 nginx，
  不要在公网直接暴露明文端口，token 会以明文传输。
