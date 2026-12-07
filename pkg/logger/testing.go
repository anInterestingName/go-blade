package logger

import (
	"bytes"
	"encoding/json"
	"io"
	"log"
	"log/slog"
	"strings"
	"sync"

	"github.com/zeromicro/go-zero/core/logx"
)

// TestingT 抽象单元测试所需的最小契约（兼容 *testing.T、*testing.B 与 testing.TB），
// 避免 pkg/logger 在生产二进制中引入标准库 testing 包并向全局 flag.CommandLine 注入 -test.* 标志。
type TestingT interface {
	Helper()
	Cleanup(func())
	Fatalf(format string, args ...any)
}

// TestCapture 是线程安全的测试内存日志捕获器，用于对结构化日志 JSON 字段执行精确断言。
type TestCapture struct {
	tb  TestingT
	buf *syncBuffer
}

// CaptureOption 定义 CaptureForTest 的可选初始化配置项。
type CaptureOption func(*Config)

// WithCaptureLevel 指定测试捕获器的最低日志级别（默认 debug，便于捕获全量日志）。
func WithCaptureLevel(level string) CaptureOption {
	return func(cfg *Config) {
		cfg.Level = level
	}
}

// WithCaptureFormat 指定测试捕获器的输出格式（默认 json，可切换为 text 验证文本模式）。
func WithCaptureFormat(format string) CaptureOption {
	return func(cfg *Config) {
		cfg.Format = format
	}
}

// WithCaptureService 指定测试捕获器的全局 service 字段（默认 service-test）。
func WithCaptureService(service string) CaptureOption {
	return func(cfg *Config) {
		cfg.Service = service
	}
}

// WithCaptureEnv 指定测试捕获器的全局 env 字段（默认 test）。
func WithCaptureEnv(env string) CaptureOption {
	return func(cfg *Config) {
		cfg.Env = env
	}
}

// WithCaptureVersion 指定测试捕获器的全局 version 字段（默认 BuildVersion）。
func WithCaptureVersion(version string) CaptureOption {
	return func(cfg *Config) {
		cfg.Version = version
	}
}

// WithCaptureAddSource 控制测试捕获器是否为 DEBUG/INFO 日志附加 caller 源码位置。
func WithCaptureAddSource(enabled bool) CaptureOption {
	return func(cfg *Config) {
		cfg.AddSource = enabled
	}
}

// CaptureForTest 安装线程安全的内存日志捕获器，同时接管 pkg/logger、logx、stdlib log 与 Slog，
// 并在测试结束时通过 tb.Cleanup 自动还原先前全局状态。
func CaptureForTest(tb TestingT, opts ...CaptureOption) *TestCapture {
	tb.Helper()

	buf := &syncBuffer{}
	cfg := Config{
		Service: "service-test",
		Env:     "test",
		Version: BuildVersion,
		Level:   "debug",
		Format:  FormatJSON,
		Output:  buf,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.Output == nil {
		cfg.Output = buf
	}

	resolved, err := normalizeConfig(cfg)
	if err != nil {
		tb.Fatalf("logger.CaptureForTest: invalid config: %v", err)
	}

	initMu.Lock()
	prevState := globalState.Load()
	prevSlog := slog.Default()
	prevLogFlags := log.Flags()
	prevLogPrefix := log.Prefix()
	prevLogOut := log.Writer()
	prevLogxWriter := logx.Reset()
	var sinkWriter io.Writer = buf
	prevSink := testOutputSink.Swap(&sinkWriter)

	applyGlobalStateLocked(resolved)
	initMu.Unlock()

	tb.Cleanup(func() {
		initMu.Lock()
		defer initMu.Unlock()

		testOutputSink.Store(prevSink)
		if prevState != nil {
			globalState.Store(prevState)
			logx.SetLevel(prevState.logxLevel)
		}
		if prevLogxWriter != nil {
			logx.SetWriter(prevLogxWriter)
		} else {
			logx.Reset()
		}
		if prevSlog != nil {
			slog.SetDefault(prevSlog)
		}
		log.SetFlags(prevLogFlags)
		log.SetPrefix(prevLogPrefix)
		log.SetOutput(prevLogOut)
	})

	return &TestCapture{
		tb:  tb,
		buf: buf,
	}
}

// Raw 返回当前已捕获的完整原始日志文本（线程安全）。
func (c *TestCapture) Raw() string {
	return c.buf.String()
}

// Lines 返回按行切分且去除空行后的日志行列表（线程安全）。
func (c *TestCapture) Lines() []string {
	raw := c.buf.String()
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, "\n")
	lines := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	return lines
}

// Len 返回当前已捕获的日志条数。
func (c *TestCapture) Len() int {
	return len(c.Lines())
}

// TryEntries 将已捕获的每一行 JSON 日志解析为 map[string]any；遇到非法 JSON 时返回错误。
func (c *TestCapture) TryEntries() ([]map[string]any, error) {
	lines := c.Lines()
	entries := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			return nil, err
		}
		entries = append(entries, m)
	}
	return entries, nil
}

// Entries 将已捕获的每一行 JSON 日志解析为 map[string]any；若有非合法 JSON 行则直接令当前测试失败。
func (c *TestCapture) Entries() []map[string]any {
	c.tb.Helper()
	entries, err := c.TryEntries()
	if err != nil {
		c.tb.Fatalf("logger.TestCapture.Entries: invalid JSON line: %v\nraw:\n%s", err, c.Raw())
	}
	return entries
}

// Last 返回最后一条已捕获的 JSON 日志对象；若无记录则返回 nil。
func (c *TestCapture) Last() map[string]any {
	c.tb.Helper()
	entries := c.Entries()
	if len(entries) == 0 {
		return nil
	}
	return entries[len(entries)-1]
}

// Reset 清空当前捕获缓冲内容（线程安全）。
func (c *TestCapture) Reset() {
	c.buf.Reset()
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}
