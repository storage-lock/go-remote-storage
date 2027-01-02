# 远程存储清理路径的条件删除能力分流（TOCTOU 修复）

日期：2027-01-02
影响仓：`go-remote-storage`（服务端 + 客户端响应语义）
关联：`go-storage-lock` 的 `sweep.DeleteWithVersion` 能力分流（v0.4.5 已发布）

## 一、问题

`go-storage` 的 `DeleteWithVersion` 契约写的是「版本不匹配时一条都不改」，但这条契约只有**声明了
`CapabilityAtomicDelete`** 的后端才真正满足。对象存储族（S3 / OSS / BOS）的实现是：

```
读取对象 → 解析当前版本 → 与期望版本比对 → 无条件 RemoveObject
```

比对通过到真正删除之间有一段窗口。窗口里另一个实例完全可能抢到这把锁（版本 +1、`LockCount=1`），
随后这条**活记录**被一并删掉。这正是 S3 实现注释里写的「这不是原子的（not atomic）」。

`go-remote-storage` 有**四条**会遍历后删除的路径，修复前全部直接 `DeleteWithVersion`：

| 路径 | 位置（修复前） | 用途 |
|------|--------------|------|
| 保留期清理 | `server/retention.go` `sweep` | 后台每小时清已释放墓碑 |
| 僵尸清理 | 同上 `sweep`（`includeStale`） | 管理员 `SweepStale` 清崩溃持有者 |
| 租户数据清理 | `server/retention.go` `PurgePrefix` | 高危运维动作（删压测/注销租户数据） |
| 删除端点 | `server/handler.go` `delete` | `DELETE /v1/locks/{id}` |

后果分层：

- **互斥性不受影响**。抢锁本身走 CAS 写墓碑，删除不是互斥路径。
- **fencing token 会归零**。记录被物理删掉后重建从版本 1 开始，持有旧 token 的客户端
  会误以为「我还是最新的持有者」——这正是墓碑设计要防的 ABA。

默认配置下风险有多大：保留期 30 天、租约通常秒级，被误删的窗口极窄；但 `PurgePrefix`
是无保留期门槛的即时删除，窗口明显更大。

## 二、修复

新增 `server/cleanup.go` 的 `removeOrMark`，四条路径全部改走它：

```go
func removeOrMark(ctx, store, lockID, expectedVersion, info) (deleted bool, err error) {
    if storage.SupportsAtomicDelete(store) {
        return true, store.DeleteWithVersion(ctx, lockID, expectedVersion, info)
    }
    // 降级：CAS 改写墓碑 + 打清理标记
    return false, updateToTombstone(ctx, store, lockID, expectedVersion, infoOrGet(ctx, store, lockID))
}
```

降级写入的墓碑：

- `Version = expected + 1`（保留 fencing token 单调，绝不回退）；
- `LockCount = 0`、`OwnerId = ""`，并把 `ReadOwners` / `Waiters` / 写意图等字段留空；
- `Extra["storage-lock-sweep-cleaned"] = 原 LeaseExpireTime(RFC3339Nano)`。

标记键与 `go-storage-lock` 的 `sweepCleanedMarkerKey` **字面一致**，客户端自己的 sweep
与服务端清理能认出对方处理过的记录，不会每轮互相重复改写。

`RetentionResult` 新增 `MarkedForCleanup`，与 `Swept` 分开计数：物理删除才腾出空间，
改写墓碑只是让下一轮跳过，混在一起会让运维误判清理进度。日志里同步打出该字段
（`retention_pass` / `retention_swept` / `purge` 三个事件）。

`sweep` 的候选判定同步收紧：`Extra["storage-lock-sweep-cleaned"]` 非空的墓碑直接不进候选。

## 三、端点语义

`DELETE /v1/locks/{id}` 的响应：

```json
{"status":"deleted","deleted":true}                        // 后端支持原子删除，记录已物理删除
{"status":"deleted","deleted":false,
 "marked_for_cleanup":true}                                // 降级：记录仍在，已改写为墓碑
```

两种情况都保持 HTTP 200 + `status:"deleted"`，因为对调用方而言「这个期望版本永远不会再命中」
的语义成立（版本已推进）。`deleted:false` 只是如实告知记录没有被物理删除，不改变
`go-storage-lock` 依赖的重试/失败判定。

## 四、验证

新增 `server/atomic_delete_test.go`，假存储 `noAtomicDeleteStorage` 忠实复刻 S3 语义
（声明 CAS/ReliableTime/Watch，**不声明** `CapabilityAtomicDelete`，`DeleteWithVersion`
在比对通过后、删除前留出窗口）：

| 用例 | 断言 |
|------|------|
| `TestRetentionSweepDoesNotUnconditionallyDeleteOnNonAtomicBackend` | 窗口内被重新持有的记录**没被删**、版本 2、清理标记非空、`UnconditionalDelete == 0` |
| `TestRetentionSweepSkipsAlreadyMarked` | 已打标记的墓碑不进候选、版本不变 |
| `TestStaleSweepDoesNotUnconditionallyDeleteOnNonAtomicBackend` | 僵尸路径同样降级 |
| `TestPurgePrefixDegradesOnNonAtomicBackend` | purge 降级为墓碑改写 |
| `TestDeleteEndpointDegradesOnNonAtomicBackend` | 端点在无原子删除能力的后端不物理删 |
| `TestDeleteEndpointReportsDegradedDeletion` | 响应体如实给出 `deleted:false` / `marked_for_cleanup:true` |
| `TestAtomicDeleteBackendStillPhysicallyDeletes` | 声明了能力的后端行为不变（真的删掉，回归不放松） |

修复前后的对照（复现证据）：

```
# 修复前（只加了 MarkedForCleanup 字段，未改逻辑）
--- FAIL: TestRetentionSweepDoesNotUnconditionallyDeleteOnNonAtomicBackend
    Messages: 记录被误删了：fencing token 归零，ABA 风险回归
--- FAIL: TestDeleteEndpointDegradesOnNonAtomicBackend
    Messages: 记录被误删了，fencing token 归零
# 修复后
ok  github.com/storage-lock/go-remote-storage/server
```

全量：`GOWORK=off go test -count=1 ./...` 全包通过（含原有的 `semantics`/`chaos`/`stress` 套件）。

## 五、遗留

- `PurgePrefix` 在无原子删除能力的后端上仍然不会**腾出空间**，只是让记录变成墓碑。
  真要物理清库，应该在后端支持原子删除（SQL/内存/KV）或直接在对象存储侧删桶。
- 服务端自身的能力声明来自底层 `Capabilities()`（`server/handler.go` `New` 直接采纳），
  客户端 `Capabilities()` 原样转发服务端能力，因此客户端也会看到「缺 AtomicDelete」，
  与 `go-storage-lock` 的 sweep 分流判定一致。
