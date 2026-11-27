package client

// 首次领取租户凭据时的跨进程互斥。
//
// ## 问题（实测可复现，会摧毁全部互斥语义）
//
// 多个 Agent 进程在同一台机器上**同时首次**使用 `--storage=cloud` 时，
// 每个进程都会走一遍"本地没有 secret → POST /v1/tenant 领一份 → 落盘"。
// 结果是各进程手里拿着**不同的** secret，推导出**不同的** tenant_id，
// 于是它们把锁写进互不相干的两个命名空间：
//
//	进程 A 拿锁成功，进程 B 也拿锁成功 —— 两个都以为自己是唯一持有者
//
// 实测：12 个进程冷启动并发抢一把 once 锁，出现 2 个持锁者
// （预热过一次 secret 之后再并发则是 1 个）。用户看到的现象是
// "分布式锁偶尔完全失效"，而且没有任何报错。
//
// ## 解法：领凭据是临界区，用文件锁排队
//
//	1. 打开 tenant-<identity>.secret.lock，阻塞式获取排他文件锁；
//	2. 拿到锁后**再看一次** secret 文件（前一个持锁者可能已经写好）；
//	3. 仍然没有才去领，领完落盘再释放锁。
//
// 用 sid 而不是进程内存锁：这些进程彼此无关，共享的只有文件系统。
// 文件锁随进程退出自动释放（内核保证），进程被 SIGKILL 也不会留下死锁。

import (
	"errors"
	"os"
	"path/filepath"
)

// fileHandle 是 lockFile 需要的文件句柄抽象，让各平台实现共享同一份调用代码。
type fileHandle = os.File

// withFileLock 在 path 上加排他锁执行 fn，返回后自动释放。
//
// path 上的锁文件本身可以长期存在；锁的语义由 flock 提供，与文件是否存在无关。
// 阻塞语义很重要：并发首次使用是有界且短暂的（一次 HTTP 请求），
// 等一会儿比"领了第二个租户"好得多。
func withFileLock(path string, fn func() error) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	unlock, err := lockFile(f)
	if err != nil {
		return err
	}
	defer func() { _ = unlock() }()
	return fn()
}

// errLockUnsupported 表示该平台不支持文件锁。
//
// 不支持时要**明确让调用方知道**：静默退回"不排队"会让上面那个 Bug 悄悄回来。
var errLockUnsupported = errors.New("client: file locking is not supported on this platform")

// isNotExist 便于平台实现统一处理"文件不存在"。
func isNotExist(err error) bool { return errors.Is(err, os.ErrNotExist) }
