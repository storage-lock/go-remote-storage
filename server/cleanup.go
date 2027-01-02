package server

// 清理与删除路径的"条件删除能力分流"。
//
// 背景：go-storage 的 DeleteWithVersion 契约要求"版本不匹配时一条都不改"，
// 但这条契约只有声明了 CapabilityAtomicDelete 的后端才真正满足。对象存储族
// （S3/OSS/BOS）的实现是"读—比对版本—无条件删除"：比对通过之后、真正删除
// 之前有一段窗口，这期间另一个实例可能刚好抢到这把锁（版本 +1、LockCount>0），
// 随后这条活记录被一并删掉。
//
// 后果分两层：
//   - 互斥性不受影响——抢锁本身走 CAS 写墓碑，删除不是互斥路径；
//   - 但 fencing token 会归零。记录被物理删掉后重新创建从版本 1 开始，
//     持有旧 token 的客户端会误以为"我还是最新的持有者"，ABA 风险回归。
//
// 因此所有"遍历后删除"的路径（后台保留期清理、僵尸清理、租户数据清理、
// DELETE /v1/locks 端点）都必须先问一句"这个后端真的支持原子删除吗"，
// 不支持就降级成 CAS 改写墓碑：保留记录、版本 +1、Extra 打清理标记。
// 与 go-storage-lock 的 sweepDelete 保持同一套语义与同一个标记键。

import (
	"context"
	"errors"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// cleanupMarkerKey 是"已清理墓碑"写在 Extra 里的标记键。
//
// 必须与 go-storage-lock 的 sweepCleanedMarkerKey 保持字面一致：
// 客户端自己的 sweep 与服务端保留期清理会看到同一批记录，
// 标记不一致就会互相以为对方没清过，每轮重复改写。
const cleanupMarkerKey = "storage-lock-sweep-cleaned"

// removeOrMark 按存储能力选择删除方式。
//
// deleted=true 表示记录已经物理删除；false 表示降级成了"改写墓碑 + 打标记"。
// 调用方应把两种情况分开计数：物理删除腾出了空间，墓碑改写只是让下一轮跳过。
func removeOrMark(ctx context.Context, store storage.Storage,
	lockID string, expectedVersion storage.Version,
	info *storage.LockInformation) (deleted bool, err error) {
	if storage.SupportsAtomicDelete(store) {
		return true, store.DeleteWithVersion(ctx, lockID, expectedVersion, info)
	}
	// 降级：即使调用方没带完整信息，也要能构造出墓碑（版本是唯一必需的前提）。
	base := info
	if base == nil {
		raw, gerr := store.Get(ctx, lockID)
		if gerr != nil {
			return false, gerr
		}
		parsed, perr := storage.LockInformationFromJsonString(raw)
		if perr != nil {
			return false, perr
		}
		base = parsed
	}
	return false, updateToTombstone(ctx, store, lockID, expectedVersion, base)
}

// updateToTombstone 把一条记录 CAS 改写成墓碑并打清理标记。
//
// 保留 LockBeginTime / LeaseExpireTime：它们是"最后一次变更"的时间基准，
// 下一轮清理据此判断是否已过保留期。清空演练相关字段（持有者、排队者、
// 写意图），让这条记录在任何读路径上都表现为"没人持有"。
func updateToTombstone(ctx context.Context, store storage.Storage,
	lockID string, expectedVersion storage.Version,
	base *storage.LockInformation) error {
	next, err := advanceVersion(expectedVersion)
	if err != nil {
		return err
	}
	extra := cloneExtra(base.Extra)
	extra[cleanupMarkerKey] = base.LeaseExpireTime.UTC().Format(time.RFC3339Nano)
	tombstone := &storage.LockInformation{
		LockId:          lockID,
		OwnerId:         "",
		Version:         next,
		LockCount:       0,
		LockBeginTime:   base.LockBeginTime,
		LeaseExpireTime: base.LeaseExpireTime,
		Extra:           extra,
	}
	return store.UpdateWithVersion(ctx, lockID, expectedVersion, next, tombstone)
}

// cloneExtra 复制 Extra；nil 时返回带容量的空 map，避免改写后写入 nil map 崩溃。
func cloneExtra(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src)+1)
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// advanceVersion 推进版本号，拒绝 0（0 是"不存在"哨兵值）。
func advanceVersion(v storage.Version) (storage.Version, error) {
	if v == 0 {
		return 0, errors.New("server: cannot advance version 0 (record does not exist)")
	}
	if v == ^storage.Version(0) {
		return 0, errors.New("server: version overflow")
	}
	return v + 1, nil
}

// classifyCleanupError 把清理过程中的错误归成"正常竞争"与"真故障"。
func classifyCleanupError(err error) (expected bool) {
	return errors.Is(err, storage_lock.ErrVersionMiss) ||
		errors.Is(err, storage_lock.ErrLockNotFound)
}
