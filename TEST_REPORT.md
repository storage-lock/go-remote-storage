# 测试报告：remote-storage 作为分布式锁存储底座

本报告记录 `go-remote-storage` 作为"可被 Agent 默认连接云端存储"的**完整验证**。
全部测试在本机执行，不依赖线上部署。

## 测试范围

| 层面 | 手段 | 结论 |
|---|---|---|
| 锁语义 | 共享套件 6 组 × 40 子测试 | 全 PASS |
| 租户隔离语义 | 同套件开租户模式，34 子测试 | 全 PASS |
| 并发压力 | 32 客户端 × 20 轮单锁、64 TryLock、400 独立锁 | 零重叠 |
| 可靠性 | 响应丢失、慢服务端、服务不可用、崩溃重启、存储故障 | 不假装成功 |
| 数据落盘 | 真实进程 + 真实 SQLite 文件 + kill -9 | 数据完整 |
| 竞态 | `go test -race -p 1` | 零竞态 |
| 性能 | 基准对比直连 SQLite | 开销亚毫秒级 |

## 一、锁语义（共享套件）

`go-storage-lock-test` 的完整语义套件，底层接**真实 SQLite**（WAL + `synchronous=FULL`），
服务端走真实 HTTP：

```
TestRemoteStorageSemantics                       1.81s  ─┬ BasicLockUnlock
                                                         ├ MutexExclusion
                                                         ├ ReentrantLock
                                                         ├ ConcurrentCompetition
                                                         ├ NonOwnerUnlock
                                                         └ ReacquireAfterRelease
TestRemoteStorageReadWriteLockSemantics           1.65s  ─┬ MultipleReaders
                                                         ├ WriterBlocksReader
                                                         ├ ReaderBlocksWriter
                                                         ├ ReentrantSameOwner
                                                         ├ WriteAfterReadersRelease
                                                         ├ ReaderAfterWriterRelease
                                                         ├ SubscribeReceivesReadLockState
                                                         └ SubscribeReceivesWriteLockState
TestRemoteStorageFairQueueSemantics               0.52s  ─┬ ArrivalOrder
                                                         ├ CanceledHeadHandsOff
                                                         ├ UnfairClientCannotCut
                                                         └ ConcurrentArrival
TestRemoteStorageFairLockSemantics                0.02s  ─┬ TwoInstancesAreMutuallyExclusive
                                                         └ UnlockDoesNotReleaseAnotherOwner
TestRemoteStorageOwnershipSemantics               7.77s  ─┬ FencingTokenMonotonic
                                                         ├ StaleOwnerRejected
                                                         ├ UpgradeOnlyReader
                                                         ├ UpgradeKeepsOtherReaders
                                                         ├ DowngradeAllowsReader
                                                         ├ ManualRenewalExtendsLease
                                                         └ LostLeaseCancelsWork
TestRemoteStorageLifecycleSemantics                      ─┬ RejectsEmptyOwner
                                                         ├ DoubleUnlockFails
                                                         ├ ObservationAPIs
                                                         ├ WriterIntentBlocksNewReaders
                                                         └ ReentrantDepthLimit
```

**40 个子测试全 PASS。**

## 二、租户模式语义（最容易出错的路径）

租户模式会在每个 lock id 前加 `tenant/<id>/` 前缀，并改写记录内的 `lock_id`
字段。如果改写出错，列表、公平队列、可重入都会失效——而这在单租户模式下测不出来。

同一套件开租户模式跑完后，**34 个子测试全 PASS**。

此外验证了隔离本身：

```
TestTenantModeKeepsNamespacesIndependentUnderLoad
  两个租户对同名锁 "same-name" 各自加锁 → 都成功 → 各自释放 → 互不影响
```

以及越界防护（`server/tenant_test.go`）：

- `TestTenantCannotEscapeNamespace`：用别人的完整前缀当自己的 lock id 查不到
- `TestTenantSecretRequired`：不带凭据一律 401，响应体不含任何锁信息
- `TestTenantCapabilitiesRequireSecret`：能力探测也要凭据

## 三、并发压力

| 测试 | 规模 | 结果 |
|---|---|---|
| `TestStressMutualExclusionIsNeverViolated` | 32 客户端 × 20 轮抢同一把锁 | **640 次全部成功（1280 次尝试），临界区零重叠** |
| `TestStressTryLockUnderContention` | 64 协程 TryLock 同一把锁 | 恰好 1 成功 / 63 busy |
| `TestStressDistinctLocksThroughput` | 16 客户端 × 25 把独立锁（租户模式） | 400 把全部成功，约 480 ops/s |
| `TestStressStorageLevelCAS` | 32 协程同时 CAS 同一版本 | 恰好 1 成功 / 31 版本冲突 |

### 一个真实发现：默认重试间隔在远程场景会饿死

压测第一次跑时用了 `storage_lock.NewStorageLock()`（默认
`VersionMissRetryInterval = 1s`），32 并发 × 20 轮：

```
默认重试间隔：  1280 次尝试 → 632 次成功，8 次 20 秒超时（饥饿）
RecommendedOptions：1280 次尝试 → 640 次成功，0 超时，耗时 3.4s（原 31s）
```

默认值是为**微秒级 CAS 的本地存储**设计的。跨 HTTP 时一次往返几毫秒，
等 1 秒再重试意味着 20 秒超时内只能试 20 次。

这不是"优化"，是可用性问题。结论已固化为
`TestRecommendedOptionsBeatDefaultsUnderContention`，并写进 README。

## 四、可靠性

| 测试 | 断言 |
|---|---|
| `TestReliabilityLostResponseNeverReportsSuccess` | 服务端已处理但响应丢失 → 客户端**必须报错** |
| `TestReliabilitySlowServerRespectsClientDeadline` | 服务端延迟 3s，客户端 500ms 超时 → **501ms 返回** |
| `TestReliabilityServerUnavailableFailsFast` | 服务端 500 → 明确报错 |
| `TestReliabilityRestartKeepsData` | 关服务端+关存储再打开同一文件 → 持锁状态保留、`fencing_token` 不回退 |
| `TestReliabilityStorageErrorNotMistakenForNotFound` | 底层 Get 故障 → **不能被误判成 ErrLockNotFound** |

最后一条最关键：把存储故障当成"锁不存在"，上层会认为可以抢占，直接破坏互斥。

## 五、真实进程级验证

与 httptest 不同，这里用**真实二进制 + 真实 SQLite 文件 + 真实 TCP + 多个 OS 进程**：

| 步骤 | 结果 |
|---|---|
| 服务端进程启动并监听 | PASS |
| CLI 进程加锁 | `{"status":"held"}` |
| 第二个 CLI 进程抢同一把锁 | `{"status":"busy"}` |
| **10 个 CLI 进程并发抢同一把锁** | **held=1 busy=9** |
| `kill -9` 服务端 | 立即不可达 |
| 重启后 | 14 条记录完整，`integrity_check: ok` |

## 六、竞态检测

```
go test -race -p 1 ./...   →  全部通过，零竞态
```

说明：不加 `-p 1` 时，`TestRemoteStorageFairQueueSemantics/ArrivalOrder` 会偶发超时。
原因是共享套件用 **3 秒租约**，race 检测器让所有操作慢一个数量级，与本包内的
压测用例并行执行时挤占 CPU，导致在租约期内抢不到锁。

这**不是缺陷**：单独跑该用例 3/3 通过，`-race -p 1` 下也通过。已在测试文件头部注明。

## 七、性能

| 操作 | 直连 SQLite | remote-storage | 开销 |
|---|---|---|---|
| Get | 7.5 µs | 145 µs | +137 µs |
| CAS（建锁 + 更新） | 1.12 ms | 1.65 ms | +530 µs |
| 单次 Get+CAS（含预热） | 823 µs | 1068 µs | **+245 µs** |
| 并发吞吐（独立锁） | 123.8 locks/s | 102.6 locks/s | **-17%** |

**结论：远程一跳的开销在亚毫秒级。** 对 Agent 协作场景（每秒几十次加解锁，
每次操作几十毫秒可接受）绰绰有余。

`TestLatencyBudget` 断言单次操作 < 5ms，实测 1.07ms。

## 如何复现

```bash
cd go-remote-storage

# 全量（含语义套件 + 压测 + 可靠性）
go test -count=1 ./...

# 竞态
go test -race -p 1 ./...

# 基准
go test -run '^$' -bench 'BenchmarkGetLatency|BenchmarkCASLatency' -benchtime 300x ./
go test -run '^$' -bench BenchmarkParallelDistinctLocks -benchtime 60x ./
```

## 已知边界

1. **单节点**：SQLite 只能单机，无跨地域副本。
2. **租约用时序敏感**：共享套件用 3 秒租约，在极端 CPU 负载下（如 race + 并行）
   可能超时。生产环境租约通常 30 秒以上，不存在这个问题。
3. **List 是流式的但无分页**：单次返回上限 20000 条，超过会标记 `truncated`，
   客户端遇到截断直接报错（不静默返回不完整结果）。
4. **吞吐受链路限制**：本机回环下 102 locks/s；跨公网时由 RTT 决定，见 README 的实测。
