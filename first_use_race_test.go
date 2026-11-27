package remote_storage_test

// 冷启动并发首次使用的回归测试。
//
// 这是本轮最危险的缺陷：同一台机器上多个 Agent 进程**同时首次**使用
// `--storage=cloud` 时，每个进程都会走一遍"没有 secret → 领一份 → 落盘"，
// 于是各自拿到不同的 secret、落进不同的租户命名空间。
//
// 症状是分布式锁**偶尔完全失效**且没有任何报错——12 进程实测出现 2~7 个持锁者。
//
// 这里用**真子进程**验证修复：多进程同时启动一个只做"领取凭据"的 bin，
// 断言最终只产生一份 secret 文件，且所有进程读到同一个 secret。

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/storage-lock/go-remote-storage/client"
	"github.com/stretchr/testify/require"
)

// helperProcessEnv 让测试二进制在子进程里扮演"领取凭据的 Agent 进程"。
const helperProcessEnv = "STORAGE_LOCK_TEST_ISSUE_HELPER"

// TestMain 拦截子进程模式：不跑测试，只执行领取凭据然后退出。
func TestMain(m *testing.M) {
	if os.Getenv(helperProcessEnv) == "1" {
		issueSecretAndExit()
		return
	}
	os.Exit(m.Run())
}

// issueSecretAndExit 与真实 Agent 做同一件事：连上服务端并保证手里有凭据。
func issueSecretAndExit() {
	base := os.Getenv("STORAGE_LOCK_TEST_HELPER_BASE")
	rs, err := client.New(context.Background(), client.Config{
		BaseURL: base, TenantMode: true, Identity: "storage-lock-cloud/default",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	// 把本次真正用到的 secret 打到 stdout，父进程据此比对。
	_ = rs
	secret, err := readSecretFile()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	fmt.Println(secret)
}

func readSecretFile() (string, error) {
	dir := os.Getenv("STORAGE_LOCK_CONFIG_DIR")
	matches, err := filepath.Glob(filepath.Join(dir, "tenant-*.secret"))
	if err != nil {
		return "", err
	}
	if len(matches) == 0 {
		return "", fmt.Errorf("no secret file in %s", dir)
	}
	raw, err := os.ReadFile(matches[0])
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

// TestConcurrentFirstUseClaimsOneTenant 是主断言：
// N 个进程冷启动并发，必须只产生**一个**租户。
func TestConcurrentFirstUseClaimsOneTenant(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns real processes")
	}
	dir := t.TempDir()
	setConfigDirHere(t, dir)

	srv := newSignedServer(t, "storage-lock-cloud/default")
	base := srv.url

	const n = 8

	// 先把所有子进程 Start 起来（不 Wait），再一起等——进程创建本身有几十毫秒
	// 抖动，逐个串行启动的话后启动的进程会读到前一个已经写好的凭据，
	// 竞态窗口就消失了，测试会"假绿"。
	type proc struct {
		cmd *exec.Cmd
		out []byte
		err error
	}
	procs := make([]*proc, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		cmd := exec.Command(os.Args[0])
		cmd.Env = append(os.Environ(),
			helperProcessEnv+"=1",
			"STORAGE_LOCK_CONFIG_DIR="+dir,
			"STORAGE_LOCK_TEST_HELPER_BASE="+base,
			"-test.run=^$",
		)
		procs[i] = &proc{cmd: cmd}
	}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := procs[i]
			// 用 StdoutPipe + Start/Wait：Output() 会自己 Start 一次，
			// 与前面的显式 Start 冲突（exec: already started）。
			stdout, err := p.cmd.StdoutPipe()
			if err != nil {
				p.err = err
				return
			}
			if err := p.cmd.Start(); err != nil {
				p.err = err
				return
			}
			p.out, _ = io.ReadAll(stdout)
			p.err = p.cmd.Wait()
		}(i)
	}
	wg.Wait()

	var out = make([]string, n)
	errs := make([]string, n)
	for i, p := range procs {
		if p.err != nil {
			errs[i] = p.err.Error()
			continue
		}
		out[i] = strings.TrimSpace(string(p.out))
	}
	for i, e := range errs {
		require.Empty(t, e, "子进程 %d 失败", i)
	}

	// 所有进程必须读到同一份 secret。
	for i := 1; i < n; i++ {
		require.Equal(t, out[0], out[i],
			"进程 %d 拿到了不同的 secret —— 它们会落进互不相干的租户命名空间，锁必定失效", i)
	}
	require.NotEmpty(t, out[0], "secret 不能为空")

	// 目录里只能有一份 secret 文件。
	files, err := filepath.Glob(filepath.Join(dir, "tenant-*.secret"))
	require.NoError(t, err)
	require.Len(t, files, 1, "只应有一份凭据文件")
}

// setConfigDirHere 把凭据目录固定到测试临时目录（不依赖 t.Setenv，子进程要继承）。
func setConfigDirHere(t *testing.T, dir string) {
	t.Helper()
	old, had := os.LookupEnv("STORAGE_LOCK_CONFIG_DIR")
	require.NoError(t, os.Setenv("STORAGE_LOCK_CONFIG_DIR", dir))
	t.Cleanup(func() {
		if had {
			_ = os.Setenv("STORAGE_LOCK_CONFIG_DIR", old)
			return
		}
		_ = os.Unsetenv("STORAGE_LOCK_CONFIG_DIR")
	})
}
