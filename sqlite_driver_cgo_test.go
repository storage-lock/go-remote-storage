//go:build cgo

package remote_storage_test

// 测试用驱动：mattn/go-sqlite3 需要 CGO，因此放带 build tag 的文件里。
// CGO_ENABLED=0 时不参与编译（对应纯 Go 构建路径）。
import _ "github.com/mattn/go-sqlite3"
