package checklogging

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTempGoFile(t *testing.T, root, rel, content string) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", rel, err)
	}
	if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

func TestCheckRepo_CompliantPatternsAndExemptionsPass(t *testing.T) {
	root := t.TempDir()

	// 1. pkg/logger 允许桥接 logx 并配置标准库 log.SetOutput
	writeTempGoFile(t, root, "pkg/logger/bridge.go", `package logger

import (
	"io"
	"log"

	"github.com/zeromicro/go-zero/core/logx"
)

func initBridge() {
	log.SetOutput(io.Discard)
	logx.SetLevel(logx.InfoLevel)
}
`)

	// 2. 业务包中的 fmt.Fprintf(&buf, ...) 与局部同名变量 log.Print 不应误报
	writeTempGoFile(t, root, "pkg/mail/smtp.go", `package mail

import (
	"bytes"
	"fmt"
)

type dummyLogger struct{}
func (dummyLogger) Print(string) {}

func formatHeader() string {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Subject: %s\r\n", "hello")
	log := dummyLogger{}
	log.Print("not stdlib log")
	return buf.String()
}
`)

	// 3. 测试文件豁免
	writeTempGoFile(t, root, "services/system/internal/server/sample_test.go", `package server

import (
	"fmt"
	"log"

	"github.com/zeromicro/go-zero/core/logx"
)

func helper() {
	logx.Info("ok in test")
	log.Println("ok in test")
	fmt.Println("ok in test")
}
`)

	// 4. 离线 CLI 豁免 stdlib log 与 fmt.Print*（仍禁止 logx）
	writeTempGoFile(t, root, "services/auth/cmd/email-recovery/main.go", `package main

import (
	"fmt"
	"log"
)

func main() {
	log.Println("cli hint")
	fmt.Printf("done %d\n", 1)
}
`)
	writeTempGoFile(t, root, "services/commerce/cmd/vpn-renewal-audit/main.go", `package main

import "log"

func main() {
	log.Fatal("cli error")
}
`)
	writeTempGoFile(t, root, "services/vpn/cmd/renewal-audit/main.go", `package main

import "log"

func main() {
	log.Printf("audit %s", "ok")
}
`)

	var stdout, stderr bytes.Buffer
	if err := Run([]string{"-root", root}, &stdout, &stderr); err != nil {
		t.Fatalf("expected compliant repo to pass, got err=%v stderr=%s", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "0 处违规") {
		t.Fatalf("unexpected stdout: %s", stdout.String())
	}
}

func TestCheckRepo_DetectsViolationsWithExactFileAndLine(t *testing.T) {
	root := t.TempDir()

	// 违规 1：pkg 非 logger 包通过别名导入并调用 logx
	writeTempGoFile(t, root, "pkg/cache/bad_logx.go", `package cache

import zlog "github.com/zeromicro/go-zero/core/logx"

func boom() {
	zlog.Errorf("bad %s", "msg")
}
`)

	// 违规 2：服务 internal 包调用标准库 log 别名与 fmt.Println/fmt.Fprintf(os.Stderr, ...)
	writeTempGoFile(t, root, "services/system/internal/server/bad_print.go", `package server

import (
	"fmt"
	stdlog "log"
	"os"
)

func bad() {
	stdlog.Printf("bad %d", 1)
	fmt.Println("bad stdout")
	fmt.Fprintf(os.Stderr, "bad stderr %d\n", 2)
}
`)

	// 违规 3：服务 cmd/api 入口调用 log.Fatalf 与 fmt.Print
	writeTempGoFile(t, root, "services/gateway/cmd/api/main.go", `package main

import (
	"fmt"
	"log"
)

func main() {
	fmt.Print("booting")
	log.Fatalf("fatal %s", "err")
}
`)

	// 违规 4：离线 CLI 依然禁止导入 logx
	writeTempGoFile(t, root, "services/auth/cmd/email-recovery/main.go", `package main

import "github.com/zeromicro/go-zero/core/logx"

func main() {
	logx.Info("still forbidden")
}
`)

	var stdout, stderr bytes.Buffer
	err := Run([]string{"-root", root}, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected violations to fail Run with non-nil error")
	}

	out := stderr.String()
	expected := []string{
		"pkg/cache/bad_logx.go:3: [no-logx]",
		"pkg/cache/bad_logx.go:6: [no-logx]",
		"services/auth/cmd/email-recovery/main.go:3: [no-logx]",
		"services/auth/cmd/email-recovery/main.go:6: [no-logx]",
		"services/gateway/cmd/api/main.go:9: [no-fmt-print]",
		"services/gateway/cmd/api/main.go:10: [no-stdlib-log]",
		"services/system/internal/server/bad_print.go:10: [no-stdlib-log]",
		"services/system/internal/server/bad_print.go:11: [no-fmt-print]",
		"services/system/internal/server/bad_print.go:12: [no-fmt-print]",
	}
	for _, want := range expected {
		if !strings.Contains(out, want) {
			t.Errorf("missing expected violation %q in stderr:\n%s", want, out)
		}
	}
}
