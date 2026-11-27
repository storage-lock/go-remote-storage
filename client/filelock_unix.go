//go:build unix

package client

// Linux/macOS/BSD：用 flock 做排他锁。
//
// flock 的锁属于"打开的文件描述"，进程退出（包括被 SIGKILL）时内核自动释放，
// 不存在"崩溃留下死锁"的问题。这正是我们要的语义。

import (
	"syscall"
)

func lockFile(f *fileHandle) (func() error, error) {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return nil, err
	}
	return func() error { return syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }, nil
}
