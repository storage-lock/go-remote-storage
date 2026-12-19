package main

// SQLite 驱动注册。
//
// 为什么需要这一层：go-sqlite3-storage 默认打开的是 "sqlite3" 这个驱动名，
// 而纯 Go 驱动 modernc.org/sqlite 注册的名字是 "sqlite"。
//
// 发行版二进制用 CGO_ENABLED=0 编译（不依赖系统 C 库、可交叉编译），
// mattn/go-sqlite3 在那种构建里不可用，只剩下 modernc——名字对不上，
// 进程会以 "no usable driver registered for sqlite3" 启动失败。
//
// 这里在启动时把 modernc 以 "sqlite3" 之名再注册一次：DSN 写法与行为对使用者
// 完全不变，而二进制不再需要 CGO。

import (
	"database/sql"

	"modernc.org/sqlite"
)

// registerSQLite3Alias 把纯 Go 驱动注册成库期望的 "sqlite3" 名字。
// 由 database/sql 保证重复注册会 panic，所以只在确实没有时注册。
func registerSQLite3Alias() {
	for _, name := range sql.Drivers() {
		if name == "sqlite3" {
			return
		}
	}
	sql.Register("sqlite3", &sqlite.Driver{})
}
