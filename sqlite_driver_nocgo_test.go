//go:build !cgo

package remote_storage_test

// CGO 关闭时用纯 Go 驱动，并把 "sqlite3" 注册成库期望的名字。
import (
	"database/sql"

	"modernc.org/sqlite"
)

func init() {
	for _, n := range sql.Drivers() {
		if n == "sqlite3" {
			return
		}
	}
	sql.Register("sqlite3", &sqlite.Driver{})
}
