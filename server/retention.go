package server

// 保留期（retention）清理。
//
// 为什么必须有：锁记录在释放后不会被物理删除——删除会让 fencing token 回到 1
// 并产生 ABA，所以释放走"墓碑"（LockCount=0、版本 +1）。代价是记录只增不减。
// 免费公共服务的磁盘不是无限的，必须给一个明确的生命周期上限。
//
// 清理规则刻意保守：
//   - 只删除"已释放且超过保留期"的记录（LockCount==0，说明没人持有）；
//   - 持有中的记录（LockCount>0）不删——哪怕租约早已过期。留一条过期记录
//     不影响互斥性，抢锁时会被正常抢占；误删一条可能正在被持有的记录却会让
//     fencing token 回退，是真正的事故；
//   - 判定的时间基准是服务端存储时间（GetTime），不是本机时钟；
//   - 到达上限时一轮只删这么多，宁可下一轮继续删，也不长时间占着数据库。
//
// 有一个例外路径：被盗/崩溃的持有者留下的记录（LockCount>0 但租约早就过期）
// 永远等不到"释放"，会一直占着库。这类记录只有管理员显式调用 SweepStale
// 才会被清掉——默认清理循环绝不碰它们。

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/storage-lock/go-storage"
)

// RetentionOptions 是清理循环的配置。
type RetentionOptions struct {
	// Storage 被清理的底层存储。
	Storage storage.Storage
	// TTL 记录的保留时长，从"最后一次变更"算起。默认 30 天。
	TTL time.Duration
	// Interval 两轮清理之间的间隔，默认 1 小时。
	Interval time.Duration
	// BatchSize 一轮最多删多少条，默认 500。
	BatchSize int
	// Logger 默认 slog 默认 logger。
	Logger *slog.Logger
	// Observer 可选，每次清理后回调（用于打点）。
	Observer func(RetentionResult)
}

// RetentionResult 是单轮清理的结果。
type RetentionResult struct {
	// Swept 本轮实际物理删除的记录数。
	Swept int
	// MarkedForCleanup 本轮降级为"改写墓碑 + 打清理标记"的记录数。
	//
	// 底层没有声明 CapabilityAtomicDelete 时（S3/OSS/BOS 等对象存储），
	// 直接 DeleteWithVersion 是"读—比对—无条件删除"，读与删之间有人重新持有
	// 这把锁就会被一起删掉，fencing token 归零、ABA 风险回归。这类后端改为
	// CAS 改写墓碑（版本 +1）并写清理标记，因此不会物理删除，单独计数。
	MarkedForCleanup int
	// Eligible 本轮扫到的、符合删除条件的记录数。
	Eligible int
	// SkippedHeld 因为仍被持有（LockCount>0）而跳过的记录数。
	SkippedHeld int
	// Failed 删除失败次数（通常是版本竞争，下一轮会再试）。
	Failed int
	// Truncated 本轮达到 BatchSize 上限，说明还有积压。
	Truncated bool
	// Duration 本轮耗时。
	Duration time.Duration
}

// Retention 是可停止的后台清理器。
type Retention struct {
	opts RetentionOptions
	mu   sync.Mutex
	// staleAfter 非 0 时，sweep 会额外清理"租约过期超过此时长"的僵尸记录。
	// 只在管理员显式调用 SweepStale 时临时置位。
	staleAfter time.Duration
}

// NewRetention 校验配置后构造清理器。TTL <= 0 表示不启用。
func NewRetention(opts RetentionOptions) (*Retention, error) {
	if opts.Storage == nil {
		return nil, errors.New("server: retention requires a storage")
	}
	if opts.TTL <= 0 {
		return nil, errors.New("server: retention ttl must be positive")
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Hour
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = 500
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Retention{opts: opts}, nil
}

// Interval 返回实际生效的清理间隔。
// 配置里写 0 会被兜底成 1h，调用方需要能看到真实值而不是原值。
func (r *Retention) Interval() time.Duration { return r.opts.Interval }

// TTL 返回实际生效的保留时长。
func (r *Retention) TTL() time.Duration { return r.opts.TTL }

// Run 启动后台清理，直到 stop 关闭。启动时先跑一轮，便于观察配置是否生效。
func (r *Retention) Run(ctx context.Context, stop <-chan struct{}) {
	tk := time.NewTicker(r.opts.Interval)
	defer tk.Stop()
	r.sweepOnce(ctx)
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-tk.C:
			r.sweepOnce(ctx)
		}
	}
}

// Sweep 手动跑一轮清理，便于测试与运维触发。
func (r *Retention) Sweep(ctx context.Context) (RetentionResult, error) {
	return r.sweep(ctx, false)
}

// SweepStale 额外清理"租约早已过期但记录仍在"的僵尸。
//
// 只有管理员显式调用时才会走这条路径。判断条件是租约过期时间早于
// now - staleAfter，且记录本身也不是新释放的墓碑。这解决的是
// "持有者崩溃/被抢占后再也没人来释放，记录永久占库"的问题。
//
// 为什么不能默认开：租约的"过期"判定依赖存储时钟，而清理器与锁算法
// 用的是同一个时间源，理论上一致；但一旦时钟被校正（NTP 回拨/主机搬迁），
// 就可能把一条刚被续租的记录误判成僵尸。所以这是运维手动动作，不是后台任务。
func (r *Retention) SweepStale(ctx context.Context, staleAfter time.Duration) (RetentionResult, error) {
	if staleAfter <= 0 {
		return RetentionResult{}, errors.New("retention: staleAfter must be positive")
	}
	r.mu.Lock()
	r.staleAfter = staleAfter
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.staleAfter = 0
		r.mu.Unlock()
	}()
	return r.sweep(ctx, true)
}

func (r *Retention) sweepOnce(ctx context.Context) {
	// 单轮加个上限，避免存储卡住时清理任务无限占着 goroutine。
	opCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	res, err := r.sweep(opCtx, false)
	if err != nil {
		r.opts.Logger.Error("retention sweep failed", "event", "retention_error", "err", err)
		return
	}
	// 每轮都打 debug：sweep 正常运行但"一条都没删"是最常见的误判场景
	// （比如所有记录都还被持有），没有这条日志就无法区分"没跑"和"跑了但没得删"。
	r.opts.Logger.Debug("retention pass",
		"event", "retention_pass",
		"swept", res.Swept,
		"marked_for_cleanup", res.MarkedForCleanup,
		"eligible", res.Eligible,
		"skipped_held", res.SkippedHeld,
		"failed", res.Failed,
		"truncated", res.Truncated,
		"ttl", r.opts.TTL.String())
	if res.Swept > 0 || res.Truncated {
		r.opts.Logger.Info("retention swept",
			"event", "retention_swept",
			"swept", res.Swept,
			"marked_for_cleanup", res.MarkedForCleanup,
			"eligible", res.Eligible,
			"skipped_held", res.SkippedHeld,
			"failed", res.Failed,
			"truncated", res.Truncated,
			"duration_ms", res.Duration.Milliseconds())
	}
}

// PurgePrefix 删除以给定 key 前缀开头的全部记录，不区分持有状态。
//
// 这是"删租户数据"级别的高危动作，只用于运维清理（如压测数据、已注销的租户）。
// 它会让被删锁的 fencing token 回退，因此绝不能挂到任何自动流程上，
// 也不接受空的/过短的前缀——否则一条命令就能清库。
func (r *Retention) PurgePrefix(ctx context.Context, prefix string) (RetentionResult, error) {
	if len(prefix) < 12 {
		return RetentionResult{}, errors.New("retention: purge prefix must be at least 12 chars")
	}
	start := time.Now()
	var res RetentionResult

	iter, err := r.opts.Storage.List(ctx)
	if err != nil {
		return res, fmt.Errorf("retention: list: %w", err)
	}
	for iter.Next() {
		info := iter.Value()
		if info == nil || !strings.HasPrefix(info.LockId, prefix) {
			continue
		}
		res.Eligible++
		if res.Swept >= r.opts.BatchSize {
			res.Truncated = true
			continue
		}
		switch deleted, err := removeOrMark(ctx, r.opts.Storage, info.LockId, info.Version, info); {
		case err == nil && deleted:
			res.Swept++
		case err == nil:
			res.MarkedForCleanup++
		case classifyCleanupError(err):
			res.Failed++
		default:
			res.Failed++
			r.opts.Logger.Warn("purge delete failed",
				"event", "purge_delete_error", "lock_id", info.LockId, "err", err)
		}
	}
	res.Duration = time.Since(start)
	return res, nil
}

// sweep 是清理的核心：遍历一次存储，按条件逐条做条件删除。
//
// includeStale 为真时额外清理"租约过期超过 staleAfter 但仍被标记为持有"的僵尸
// （崩溃/被抢占后没人释放的记录）。默认 false——后台清理绝不碰 LockCount>0。
//
// 删除走 removeOrMark：声明了 CapabilityAtomicDelete 的后端用 DeleteWithVersion
// （版本不匹配时一条都不改），遍历期间这把锁被别人重新持有会让删除失败，下轮再看；
// 未声明的后端（对象存储族）降级为 CAS 改写墓碑 + 清理标记，绝不做无条件删除。
func (r *Retention) sweep(ctx context.Context, includeStale bool) (RetentionResult, error) {
	start := time.Now()
	var res RetentionResult

	now, err := r.opts.Storage.GetTime(ctx)
	if err != nil {
		return res, fmt.Errorf("retention: get storage time: %w", err)
	}
	deadline := now.Add(-r.opts.TTL)

	r.mu.Lock()
	staleAfter := r.staleAfter
	r.mu.Unlock()
	staleDeadline := now
	if includeStale {
		staleDeadline = now.Add(-staleAfter)
	}

	iter, err := r.opts.Storage.List(ctx)
	if err != nil {
		return res, fmt.Errorf("retention: list: %w", err)
	}
	for iter.Next() {
		info := iter.Value()
		if info == nil {
			continue
		}
		// 时间字段可能缺失（旧记录/外部写入的元数据），拿不到就不删。
		lastChange := lastChangeTime(info)
		eligible := false
		if info.LockCount > 0 {
			// 僵尸：仍然标记为持有，但租约早已过期。
			expiredHeld := includeStale && !info.LeaseExpireTime.IsZero() &&
				info.LeaseExpireTime.Before(staleDeadline)
			if expiredHeld {
				eligible = true
			} else {
				res.SkippedHeld++
			}
		} else if !lastChange.IsZero() && !lastChange.After(deadline) &&
			info.Extra[cleanupMarkerKey] == "" {
			// 已经走过降级清理的墓碑直接跳过，避免在"没有原子删除能力"的
			// 后端上每轮都改写同一条记录。
			eligible = true
		}
		if !eligible {
			continue
		}
		res.Eligible++
		if res.Swept >= r.opts.BatchSize {
			// 达到本轮删除上限后不再删，但仍继续数——"还有多少积压"
			// 对运维判断清理是否跟得上很重要。
			res.Truncated = true
			continue
		}
		switch deleted, err := removeOrMark(ctx, r.opts.Storage, info.LockId, info.Version, info); {
		case err == nil && deleted:
			res.Swept++
		case err == nil:
			// 后端没有原子条件删除能力：降级为改写墓碑 + 打清理标记，
			// 记录仍在，下一轮按标记跳过。不计入 Swept，否则运维会以为空间腾出来了。
			res.MarkedForCleanup++
		case classifyCleanupError(err):
			// 刚好被并发改动/已删除，不是故障。
			res.Failed++
		default:
			res.Failed++
			r.opts.Logger.Warn("retention delete failed",
				"event", "retention_delete_error", "lock_id", info.LockId, "err", err)
		}
	}
	res.Duration = time.Since(start)
	if r.opts.Observer != nil {
		r.opts.Observer(res)
	}
	return res, nil
}

// lastChangeTime 取记录"最后一次变更"的时间。
//
// 墓碑释放时 LeaseExpireTime 被写成释放时刻（见 go-storage-lock 的
// unlockReleaseByTombstone），所以对已释放记录它恰好就是释放时间；
// 它能晚于锁开始时间，取两者较大值最稳妥。
func lastChangeTime(info *storage.LockInformation) time.Time {
	last := info.LockBeginTime
	if info.LeaseExpireTime.After(last) {
		last = info.LeaseExpireTime
	}
	return last
}
