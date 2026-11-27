//go:build windows

package client

// Windows：用 LockFileEx 做排他锁。
//
// 语义与 flock 一致：锁随句柄关闭自动释放，进程被强杀也不会留下死锁。
// LockFileEx 在 syscall 包里没有导出，走 x/sys/windows（已在依赖树里）。

import (
	"golang.org/x/sys/windows"
)

func lockFile(f *fileHandle) (func() error, error) {
	h := windows.Handle(f.Fd())
	var ol windows.Overlapped
	if err := windows.LockFileEx(h, windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &ol); err != nil {
		return nil, err
	}
	return func() error {
		return windows.UnlockFileEx(h, 0, 1, 0, &ol)
	}, nil
}
