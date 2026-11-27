//go:build !unix && !windows

package client

// 其他平台：明确报"不支持"，而不是静默退化成无锁。

func lockFile(f *fileHandle) (func() error, error) {
	return nil, errLockUnsupported
}
