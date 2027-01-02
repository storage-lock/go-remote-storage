package server_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	go_iterator "github.com/golang-infrastructure/go-iterator"
	"github.com/storage-lock/go-remote-storage/client"
	"github.com/storage-lock/go-remote-storage/server"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// noAtomicDeleteStorage 模拟对象存储族（S3/OSS/BOS）的存储实现：
//
//   - 声明 CAS 与 ReliableTime（满足远程服务端的启动条件）；
//   - **不**声明 CapabilityAtomicDelete；
//   - DeleteWithVersion 是"读—比对版本—无条件删除"，读与删之间存在窗口，
//     这正是那份实现注释里明说的"不能保证原子性"。
//
// onDeleteWindow 在版本比对通过之后、真正删除之前被调用，用来在测试里
// 精确地把"另一个实例在这段窗口里重新持有这把锁"演出来。
type noAtomicDeleteStorage struct {
	mu      sync.Mutex
	records map[string]*storage.LockInformation
	now     time.Time

	deleteCalls   []string
	onDeleteWindow func(lockID string)
	// declareAtomicDelete 为真时把同一个假存储装扮成"声明了原子删除"的后端，
	// 用来确认降级只是未声明能力时的路径，而不是把清理整体废掉。
	declareAtomicDelete bool
}

func newNoAtomicDeleteStorage() *noAtomicDeleteStorage {
	return &noAtomicDeleteStorage{
		records: make(map[string]*storage.LockInformation),
		now:     time.Now().UTC(),
	}
}

func (s *noAtomicDeleteStorage) GetName() string { return "no-atomic-delete-storage" }

// Capabilities 刻意不含 CapabilityAtomicDelete（除非显式装扮）。
func (s *noAtomicDeleteStorage) Capabilities() []storage.StorageCapability {
	caps := []storage.StorageCapability{
		storage.CapabilityCAS,
		storage.CapabilityReliableTime,
		storage.CapabilityWatch,
	}
	if s.declareAtomicDelete {
		caps = append(caps, storage.CapabilityAtomicDelete)
	}
	return caps
}

func (s *noAtomicDeleteStorage) Init(ctx context.Context) error  { return nil }
func (s *noAtomicDeleteStorage) Close(ctx context.Context) error { return nil }

func (s *noAtomicDeleteStorage) GetTime(ctx context.Context) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now, nil
}

func (s *noAtomicDeleteStorage) CreateWithVersion(ctx context.Context, lockID string,
	version storage.Version, info *storage.LockInformation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[lockID]; ok {
		return storage_lock.ErrLockAlreadyExists
	}
	s.records[lockID] = cloneInfo(info)
	return nil
}

func (s *noAtomicDeleteStorage) UpdateWithVersion(ctx context.Context, lockID string,
	expected, next storage.Version, info *storage.LockInformation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.records[lockID]
	if !ok || cur.Version != expected {
		return storage_lock.ErrVersionMiss
	}
	s.records[lockID] = cloneInfo(info)
	return nil
}

// DeleteWithVersion 忠实复刻 S3 实现的语义：读完比对，然后无条件删除。
func (s *noAtomicDeleteStorage) DeleteWithVersion(ctx context.Context, lockID string,
	expected storage.Version, info *storage.LockInformation) error {
	s.mu.Lock()
	cur, ok := s.records[lockID]
	s.mu.Unlock()
	if !ok {
		return storage_lock.ErrLockNotFound
	}
	if cur.Version != expected {
		return storage_lock.ErrVersionMiss
	}
	// 窗口：此刻另一个实例可能已经抢到这把锁（新版本、LockCount>0）。
	if s.onDeleteWindow != nil {
		s.onDeleteWindow(lockID)
	}
	// 无条件删除：不看版本、不看是否被持有。
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, lockID)
	s.deleteCalls = append(s.deleteCalls, lockID)
	return nil
}

func (s *noAtomicDeleteStorage) Get(ctx context.Context, lockID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.records[lockID]
	if !ok {
		return "", storage_lock.ErrLockNotFound
	}
	return cur.ToJsonString(), nil
}

func (s *noAtomicDeleteStorage) List(ctx context.Context) (go_iterator.Iterator[*storage.LockInformation], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := make([]*storage.LockInformation, 0, len(s.records))
	for _, v := range s.records {
		items = append(items, cloneInfo(v))
	}
	return go_iterator.FromSlice(items), nil
}

func (s *noAtomicDeleteStorage) put(info *storage.LockInformation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[info.LockId] = cloneInfo(info)
}

// peek 返回记录的副本，不存在时返回 nil。
func (s *noAtomicDeleteStorage) peek(lockID string) *storage.LockInformation {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.records[lockID]
	if !ok {
		return nil
	}
	return cloneInfo(cur)
}

// unconditionalDeleteCount 统计真正执行了"无条件删除"的次数。
func (s *noAtomicDeleteStorage) unconditionalDeleteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.deleteCalls)
}

func cloneInfo(info *storage.LockInformation) *storage.LockInformation {
	if info == nil {
		return nil
	}
	raw := info.ToJsonString()
	clone, err := storage.LockInformationFromJsonString(raw)
	if err != nil {
		panic("clone lock information: " + err.Error())
	}
	return clone
}

// TestRetentionSweepDoesNotUnconditionallyDeleteOnNonAtomicBackend 是本轮的复现用例。
//
// 修复前：retention 无条件调用 DeleteWithVersion，后端在"比对通过"与"删除之间"
// 有窗口，窗口里活锁被重新建立，随后被一并删掉 —— 记录消失、fencing token 归零，
// 下一个持有者拿到版本 1，ABA 风险回归。
//
// 修复后：未声明 CapabilityAtomicDelete 的后端不走 DeleteWithVersion，
// 而是 CAS 改写墓碑（版本 +1）并打清理标记。
func TestRetentionSweepDoesNotUnconditionallyDeleteOnNonAtomicBackend(t *testing.T) {
	store := newNoAtomicDeleteStorage()
	old := time.Now().UTC().Add(-40 * 24 * time.Hour)
	store.put(&storage.LockInformation{
		LockId: "revive-while-sweeping", OwnerId: "old-owner", Version: 1, LockCount: 0,
		LockBeginTime: old, LeaseExpireTime: old,
	})
	// 清理方比对完版本之后，另一个实例抢到了这把锁。
	store.onDeleteWindow = func(lockID string) {
		store.put(&storage.LockInformation{
			LockId: lockID, OwnerId: "live-owner", Version: 2, LockCount: 1,
			LockBeginTime: time.Now().UTC(),
			LeaseExpireTime: time.Now().UTC().Add(time.Minute),
		})
	}

	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store,
		TTL:     30 * 24 * time.Hour,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	res, err := r.Sweep(context.Background())
	require.NoError(t, err)

	// 关键断言 1：记录还在（不能被删成不存在）。
	after := store.peek("revive-while-sweeping")
	require.NotNil(t, after, "记录被误删了：fencing token 归零，ABA 风险回归")

	// 关键断言 2：绝不走"无条件删除"。
	require.Equal(t, 0, store.unconditionalDeleteCount(),
		"未声明 CapabilityAtomicDelete 的后端不得调用 DeleteWithVersion")

	// 关键断言 3：降级为墓碑 + 版本递增 + 清理标记。
	require.Equal(t, storage.Version(2), after.Version, "降级路径必须推进版本，fencing token 不能回退")
	require.Equal(t, 0, after.LockCount)
	require.NotEmpty(t, after.Extra[cleanupMarkerKeyForTest],
		"必须打清理标记，下一轮按已清理跳过，避免每轮重复改写")

	require.Equal(t, 0, res.Swept)
	require.Equal(t, 1, res.MarkedForCleanup)
}

// cleanupMarkerKeyForTest 与服务端写的标记键保持一致。
const cleanupMarkerKeyForTest = "storage-lock-sweep-cleaned"

// TestRetentionSweepSkipsAlreadyMarked 验证第二轮不再重复改写同一条记录。
func TestRetentionSweepSkipsAlreadyMarked(t *testing.T) {
	store := newNoAtomicDeleteStorage()
	old := time.Now().UTC().Add(-40 * 24 * time.Hour)
	store.put(&storage.LockInformation{
		LockId: "already-marked", OwnerId: "", Version: 5, LockCount: 0,
		LockBeginTime: old, LeaseExpireTime: old,
		Extra: map[string]string{cleanupMarkerKeyForTest: old.Format(time.RFC3339Nano)},
	})
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	res, err := r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, res.Eligible, "已打清理标记的墓碑不应再被计入候选")
	require.Equal(t, 0, res.MarkedForCleanup)
	require.Equal(t, storage.Version(5), store.peek("already-marked").Version, "不应再改写")
}

// TestStaleSweepDoesNotUnconditionallyDeleteOnNonAtomicBackend 覆盖僵尸清理路径。
func TestStaleSweepDoesNotUnconditionallyDeleteOnNonAtomicBackend(t *testing.T) {
	store := newNoAtomicDeleteStorage()
	long := time.Now().UTC().Add(-30 * 24 * time.Hour)
	store.put(&storage.LockInformation{
		LockId: "crash-owner", OwnerId: "dead", Version: 3, LockCount: 1,
		LockBeginTime: long, LeaseExpireTime: long,
	})
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	res, err := r.SweepStale(context.Background(), 24*time.Hour)
	require.NoError(t, err)
	require.Equal(t, 0, store.unconditionalDeleteCount())
	after := store.peek("crash-owner")
	require.NotNil(t, after)
	require.Equal(t, storage.Version(4), after.Version)
	require.Equal(t, 0, after.LockCount)
	require.Equal(t, 1, res.MarkedForCleanup)
}

// TestDeleteEndpointDegradesOnNonAtomicBackend 覆盖 /v1/locks 删除端点。
func TestDeleteEndpointDegradesOnNonAtomicBackend(t *testing.T) {
	store := newNoAtomicDeleteStorage()
	store.put(&storage.LockInformation{
		LockId: "endpoint-removal", OwnerId: "o", Version: 7, LockCount: 0,
	})
	h, err := server.New(server.Options{
		Storage: store,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	rs, err := client.New(context.Background(), client.Config{BaseURL: srv.URL})
	require.NoError(t, err)
	require.NoError(t, rs.DeleteWithVersion(context.Background(), "endpoint-removal", 7,
		&storage.LockInformation{LockId: "endpoint-removal", OwnerId: "o", Version: 7}))

	// 客户端语义上"删掉了"，但物理记录是墓碑，没有被无条件删除。
	after := store.peek("endpoint-removal")
	require.NotNil(t, after, "记录被误删了，fencing token 归零")
	require.Equal(t, 0, store.unconditionalDeleteCount())
	require.Equal(t, storage.Version(8), after.Version)
	require.Equal(t, 0, after.LockCount)
}

// TestPurgePrefixDegradesOnNonAtomicBackend 覆盖"删租户数据"路径。
func TestPurgePrefixDegradesOnNonAtomicBackend(t *testing.T) {
	store := newNoAtomicDeleteStorage()
	store.put(&storage.LockInformation{
		LockId: "tenant-abcdef123456-x", OwnerId: "o", Version: 2, LockCount: 0,
	})
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	res, err := r.PurgePrefix(context.Background(), "tenant-abcdef123456")
	require.NoError(t, err)
	require.Equal(t, 0, store.unconditionalDeleteCount())
	after := store.peek("tenant-abcdef123456-x")
	require.NotNil(t, after, "purge 在无原子删除能力的后端降级为改写墓碑，不是物理删除")
	require.Equal(t, storage.Version(3), after.Version)
	require.Equal(t, 1, res.MarkedForCleanup)
}

// TestAtomicDeleteBackendStillPhysicallyDeletes 保证降级只是"未声明能力时"的路径，
// 声明了能力的后端行为不变（否则清理会永远清不掉）。
func TestAtomicDeleteBackendStillPhysicallyDeletes(t *testing.T) {
	store := newNoAtomicDeleteStorage()
	// 通过能力注入让同一个假存储表现"声明了原子删除"。
	store.declareAtomicDelete = true
	old := time.Now().UTC().Add(-40 * 24 * time.Hour)
	store.put(&storage.LockInformation{
		LockId: "physically-gone", OwnerId: "", Version: 1, LockCount: 0,
		LockBeginTime: old, LeaseExpireTime: old,
	})
	r, err := server.NewRetention(server.RetentionOptions{
		Storage: store, TTL: 30 * 24 * time.Hour,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	res, err := r.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, res.Swept)
	require.Nil(t, store.peek("physically-gone"), "声明了原子删除的后端必须真的删掉")
}

// TestDeleteEndpointReportsDegradedDeletion 验证降级不是"静默假装删掉了"：
// 客户端必须能从响应里看出记录还在（只是变成了墓碑）。
func TestDeleteEndpointReportsDegradedDeletion(t *testing.T) {
	store := newNoAtomicDeleteStorage()
	store.put(&storage.LockInformation{
		LockId: "reported", OwnerId: "o", Version: 4, LockCount: 0,
	})
	h, err := server.New(server.Options{
		Storage: store,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)

	req, err := http.NewRequest(http.MethodDelete, srv.URL+"/v1/locks/reported",
		strings.NewReader(`{"expected_version":4}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var body map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "deleted", body["status"])
	require.Equal(t, false, body["deleted"], "必须如实告知记录没有被物理删除")
	require.Equal(t, true, body["marked_for_cleanup"])

	// 版本已推进：客户端拿旧版本再删会得到 version miss，
	// 也就是说"这个期望版本永远不会再命中"，调用方的语义仍然成立。
	require.Equal(t, storage.Version(5), store.peek("reported").Version)
}
