package logger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/slogtest"
	"time"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	pkgtrace "github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	zerotrace "github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/rest"
)

func TestJSONSchema_UTCTimestampLevelsAndGlobalFields(t *testing.T) {
	cap := logger.CaptureForTest(t,
		logger.WithCaptureService("service-gateway"),
		logger.WithCaptureEnv("prod"),
		logger.WithCaptureVersion("5.0.1"),
		logger.WithCaptureLevel("debug"),
	)

	ctx := context.Background()
	logger.Debug(ctx, "debug msg", logger.Event("test.debug"))
	logger.Info(ctx, "info msg", logger.Event("test.info"), logger.DurationMs(18*time.Millisecond))
	logger.Warn(ctx, "warn msg", logger.Event("test.warn"), logger.ErrorCode("invalid_arg"))
	logger.Error(ctx, "error\nmultiline msg", logger.Event("test.error"), logger.Err(errors.New("boom")))

	lines := cap.Lines()
	require.Len(t, lines, 4, "每条日志（含多行内容）必须编码为严格单行 JSON")

	entries := cap.Entries()
	require.Len(t, entries, 4)

	wantLevels := []string{"DEBUG", "INFO", "WARN", "ERROR"}
	for i, entry := range entries {
		require.Equal(t, wantLevels[i], entry[logger.FieldLevel])
		require.Equal(t, "service-gateway", entry[logger.FieldService])
		require.Equal(t, "prod", entry[logger.FieldEnv])
		require.Equal(t, "5.0.1", entry[logger.FieldVersion])

		tsRaw, ok := entry[logger.FieldTimestamp].(string)
		require.True(t, ok, "ts 必须为字符串")
		require.True(t, strings.HasSuffix(tsRaw, "Z"), "ts 必须为 UTC Z 结尾: %q", tsRaw)
		parsed, err := time.Parse(time.RFC3339Nano, tsRaw)
		require.NoError(t, err)
		require.Equal(t, time.UTC, parsed.Location())

		// 无上下文注入时不得产生噪声字段
		require.NotContains(t, entry, logger.FieldTraceID)
		require.NotContains(t, entry, logger.FieldSpanID)
		require.NotContains(t, entry, logger.FieldTenantID)
		require.NotContains(t, entry, logger.FieldUserID)
	}

	require.Equal(t, float64(18), entries[1][logger.FieldDurationMs])
	require.Equal(t, "invalid_arg", entries[2][logger.FieldErrorCode])
	require.Equal(t, "error\nmultiline msg", entries[3][logger.FieldMessage])
	require.Equal(t, "boom", entries[3][logger.FieldError])

	// 默认 AddSource=false：DEBUG/INFO 无 caller，WARN/ERROR 有 caller
	require.NotContains(t, entries[0], logger.FieldCaller)
	require.NotContains(t, entries[1], logger.FieldCaller)
	require.Contains(t, entries[2], logger.FieldCaller)
	require.Contains(t, entries[3], logger.FieldCaller)
}

func TestHandler_NonUTCRecordTimeNormalizedToUTC(t *testing.T) {
	var buf bytes.Buffer
	h, err := logger.NewHandler(logger.Config{
		Service: "service-system",
		Env:     "dev",
		Level:   "info",
		Format:  logger.FormatJSON,
		Output:  &buf,
	})
	require.NoError(t, err)

	cst := time.FixedZone("CST", 8*3600)
	recTime := time.Date(2026, 12, 7, 14, 15, 0, 123456000, cst)
	rec := slog.NewRecord(recTime, slog.LevelInfo, "utc check", 0)
	require.NoError(t, h.Handle(context.Background(), rec))

	var entry map[string]any
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry))
	require.Equal(t, "2026-12-07T06:15:00.123456Z", entry[logger.FieldTimestamp])
}

func TestLevelFilteringAndConfigValidation(t *testing.T) {
	cap := logger.CaptureForTest(t, logger.WithCaptureLevel("warn"))
	ctx := context.Background()

	require.False(t, logger.Enabled(ctx, logger.LevelDebug))
	require.False(t, logger.Enabled(ctx, logger.LevelInfo))
	require.True(t, logger.Enabled(ctx, logger.LevelWarn))
	require.True(t, logger.Enabled(ctx, logger.LevelError))

	logger.Debug(ctx, "drop debug")
	logger.Info(ctx, "drop info")
	logger.Warn(ctx, "keep warn")
	logger.Error(ctx, "keep error")

	entries := cap.Entries()
	require.Len(t, entries, 2)
	require.Equal(t, "WARN", entries[0][logger.FieldLevel])
	require.Equal(t, "ERROR", entries[1][logger.FieldLevel])

	_, err := logger.ParseLevel("verbose")
	require.Error(t, err)
	_, err = logger.ParseFormat("xml")
	require.Error(t, err)
	require.Error(t, logger.Init(logger.Config{Level: "fatal"}))
	require.Error(t, logger.Init(logger.Config{Format: "yaml"}))
}

func TestTextFormatMode(t *testing.T) {
	cap := logger.CaptureForTest(t,
		logger.WithCaptureService("service-dev"),
		logger.WithCaptureEnv("dev"),
		logger.WithCaptureFormat(logger.FormatText),
	)
	logger.Component("http.access").Info(context.Background(), "request completed",
		logger.Event("http.request"),
		logger.Int(logger.FieldHTTPStatus, 200),
	)

	raw := cap.Raw()
	require.Contains(t, raw, "ts=")
	require.Contains(t, raw, "level=INFO")
	require.Contains(t, raw, "service=service-dev")
	require.Contains(t, raw, "env=dev")
	require.Contains(t, raw, "component=http.access")
	require.Contains(t, raw, "event=http.request")
	require.Contains(t, raw, "http_status=200")
}

func TestContextExtraction_TraceTenantAndUser(t *testing.T) {
	cap := logger.CaptureForTest(t)

	tpHolder, err := pkgtrace.InitTracer(pkgtrace.Config{
		ServiceName: "service-test",
		Disabled:    true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tpHolder.Shutdown(context.Background()) })

	t.Run("otel_span_tenant_and_claims", func(t *testing.T) {
		cap.Reset()
		ctx, span := pkgtrace.StartSpan(context.Background(), "logger-test-span")
		defer span.End()

		ctx = tenant.WithTenant(ctx, "000000")
		ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
			TenantID: "999999",
			UserID:   1782390182301987654,
		})

		logger.Info(ctx, "with full context")
		entry := cap.Last()
		require.NotNil(t, entry)
		require.Equal(t, span.SpanContext().TraceID().String(), entry[logger.FieldTraceID])
		require.Equal(t, span.SpanContext().SpanID().String(), entry[logger.FieldSpanID])
		require.Equal(t, "000000", entry[logger.FieldTenantID])
		// 雪花 UserID 必须序列化为精确字符串，防止 JS 精度截断
		require.Equal(t, "1782390182301987654", entry[logger.FieldUserID])
	})

	t.Run("fallback_trace_id_and_claims_tenant", func(t *testing.T) {
		cap.Reset()
		ctx := pkgtrace.WithTraceID(context.Background(), "4bf92f3577b34da6a3ce929d0e0e4736")
		ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
			TenantID: "100001",
			UserID:   0,
		})

		logger.Info(ctx, "with fallback trace")
		entry := cap.Last()
		require.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", entry[logger.FieldTraceID])
		require.NotContains(t, entry, logger.FieldSpanID)
		require.Equal(t, "100001", entry[logger.FieldTenantID])
		require.NotContains(t, entry, logger.FieldUserID)
	})

	t.Run("nil_ctx_and_blank_tenant_no_noise", func(t *testing.T) {
		cap.Reset()
		var nilCtx context.Context
		logger.Info(nilCtx, "nil ctx safe")
		entry := cap.Last()
		require.Equal(t, "nil ctx safe", entry[logger.FieldMessage])
		require.NotContains(t, entry, logger.FieldTenantID)

		cap.Reset()
		blankTenantCtx := tenant.WithTenant(context.Background(), "   ")
		logger.Info(blankTenantCtx, "blank tenant")
		entry = cap.Last()
		require.NotContains(t, entry, logger.FieldTenantID)
	})

	t.Run("explicit_attr_overrides_ctx_without_duplicate_keys", func(t *testing.T) {
		cap.Reset()
		ctx := tenant.WithTenant(context.Background(), "000000")
		ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{UserID: 42})

		logger.Info(ctx, "override fields",
			logger.String(logger.FieldTenantID, "200002"),
			logger.String(logger.FieldUserID, "99"),
		)
		raw := cap.Raw()
		require.Equal(t, 1, strings.Count(raw, `"tenant_id":`), "不得输出重复 tenant_id 键: %s", raw)
		require.Equal(t, 1, strings.Count(raw, `"user_id":`), "不得输出重复 user_id 键: %s", raw)
		entry := cap.Last()
		require.Equal(t, "200002", entry[logger.FieldTenantID])
		require.Equal(t, "99", entry[logger.FieldUserID])
	})
}

func logThroughWrapper(ctx context.Context, msg string) {
	logger.Component("gorm").WithCallerSkip(1).Warn(ctx, msg, logger.Event("db.slow_query"))
}

func TestCallerResolutionAndCallerSkip(t *testing.T) {
	cap := logger.CaptureForTest(t)
	ctx := context.Background()

	_, _, linePkg, _ := runtime.Caller(0)
	logger.Error(ctx, "direct pkg error") // linePkg + 1

	_, _, lineMethod, _ := runtime.Caller(0)
	logger.Component("auth").Warn(ctx, "component warn") // lineMethod + 1

	_, _, lineWrapper, _ := runtime.Caller(0)
	logThroughWrapper(ctx, "wrapped slow sql") // lineWrapper + 1

	entries := cap.Entries()
	require.Len(t, entries, 3)

	require.Equal(t, fmt.Sprintf("logger/logger_test.go:%d", linePkg+1), entries[0][logger.FieldCaller])
	require.Equal(t, fmt.Sprintf("logger/logger_test.go:%d", lineMethod+1), entries[1][logger.FieldCaller])
	require.Equal(t, fmt.Sprintf("logger/logger_test.go:%d", lineWrapper+1), entries[2][logger.FieldCaller])
	require.Equal(t, "gorm", entries[2][logger.FieldComponent])

	for _, entry := range entries {
		caller, _ := entry[logger.FieldCaller].(string)
		require.NotContains(t, caller, "logger/logger.go")
		require.NotContains(t, caller, "logger/handler.go")
		require.NotContains(t, caller, "logger/logx_bridge.go")
	}

	t.Run("add_source_enables_caller_for_debug_and_info", func(t *testing.T) {
		capSrc := logger.CaptureForTest(t, logger.WithCaptureAddSource(true))
		_, _, lineInfo, _ := runtime.Caller(0)
		logger.Info(ctx, "info with source") // lineInfo + 1
		entry := capSrc.Last()
		require.Equal(t, fmt.Sprintf("logger/logger_test.go:%d", lineInfo+1), entry[logger.FieldCaller])
	})

	t.Run("component_override_deduplicates_key", func(t *testing.T) {
		cap.Reset()
		logger.Component("first").Component("second").Info(ctx, "dedup")
		raw := cap.Raw()
		require.Equal(t, 1, strings.Count(raw, `"component":`), "重复调用 Component 不得产生重复键: %s", raw)
		require.Equal(t, "second", cap.Last()[logger.FieldComponent])
	})
}

func TestFourWayTakeover_LogxBridgeSurvivesRestMustNewServer(t *testing.T) {
	// 预先将 logx 设为 Disable 状态，验证 Init 内部会先恢复级别再安装 Writer。
	logx.Disable()

	cap := logger.CaptureForTest(t,
		logger.WithCaptureService("service-gateway"),
		logger.WithCaptureEnv("test"),
		logger.WithCaptureLevel("debug"),
	)

	// 模拟真实微服务在 logger.Init 之后创建 go-zero rest.Server（触发 ServiceConf.MustSetUp -> logx.SetUp）
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	require.NoError(t, lis.Close())

	restSrv := rest.MustNewServer(rest.RestConf{
		ServiceConf: service.ServiceConf{
			Name:      "trap-test",
			Telemetry: zerotrace.Config{Disabled: true},
		},
		Host: "127.0.0.1",
		Port: port,
	})
	t.Cleanup(restSrv.Stop)
	cap.Reset()

	// 1. 验证 logx 全量接口在 rest.MustNewServer 之后仍由 slogBridge 承接
	tpHolder, err := pkgtrace.InitTracer(pkgtrace.Config{ServiceName: "service-gateway", Disabled: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tpHolder.Shutdown(context.Background()) })

	ctx, span := pkgtrace.StartSpan(context.Background(), "logx-bridge-span")
	defer span.End()

	logx.Debugw("logx debug", logx.Field("k", "v1"))
	logx.Infow("logx info", logx.Field("k", "v2"))
	logx.Stat("logx stat")
	logx.Sloww("logx slow", logx.Field("cost_ms", 320))
	logx.WithContext(ctx).Errorw("logx error", logx.Field("order_id", "ord-1"))
	logx.Alert("logx alert")
	logx.Severe("logx severe")
	logx.ErrorStack("logx stack")

	entries := cap.Entries()
	require.Len(t, entries, 8)

	require.Equal(t, "DEBUG", entries[0][logger.FieldLevel])
	require.Equal(t, "v1", entries[0]["k"])
	require.Equal(t, "logx", entries[0][logger.FieldComponent])

	require.Equal(t, "INFO", entries[1][logger.FieldLevel])
	require.Equal(t, "v2", entries[1]["k"])

	require.Equal(t, "INFO", entries[2][logger.FieldLevel])
	require.Equal(t, "logx.stat", entries[2][logger.FieldEvent])

	require.Equal(t, "WARN", entries[3][logger.FieldLevel])
	require.Equal(t, "logx.slow", entries[3][logger.FieldEvent])
	require.Equal(t, float64(320), entries[3]["cost_ms"])
	require.Contains(t, entries[3], logger.FieldCaller)

	require.Equal(t, "ERROR", entries[4][logger.FieldLevel])
	require.Equal(t, "ord-1", entries[4]["order_id"])
	require.Equal(t, span.SpanContext().TraceID().String(), entries[4][logger.FieldTraceID])
	require.Equal(t, span.SpanContext().SpanID().String(), entries[4][logger.FieldSpanID])
	require.Contains(t, entries[4][logger.FieldCaller], "logger_test.go:")

	require.Equal(t, "ERROR", entries[5][logger.FieldLevel])
	require.Equal(t, "logx.alert", entries[5][logger.FieldEvent])
	require.Contains(t, entries[5][logger.FieldCaller], "logger_test.go:")

	require.Equal(t, "ERROR", entries[6][logger.FieldLevel])
	require.Equal(t, "logx.severe", entries[6][logger.FieldEvent])

	require.Equal(t, "ERROR", entries[7][logger.FieldLevel])
	require.Equal(t, "logx.stack", entries[7][logger.FieldEvent])
}

func TestFourWayTakeover_StdlibLogAndRiverSlog(t *testing.T) {
	// 预先创建 Slog 实例，验证它在后续 CaptureForTest 时能自动跟随全局状态切换
	riverSlog := logger.SlogWithLevel("river", logger.LevelWarn)
	plainSlog := logger.Slog("thirdparty")

	cap := logger.CaptureForTest(t,
		logger.WithCaptureService("service-system"),
		logger.WithCaptureEnv("test"),
		logger.WithCaptureLevel("debug"),
		logger.WithCaptureAddSource(true),
	)

	// 标准库 log.Printf 被 slog.SetDefault 接管为单行 JSON
	_, _, logLine, _ := runtime.Caller(0)
	log.Printf("stdlib message %d", 7) // logLine + 1

	// log.Panic 仍保留标准恐慌语义且输出结构化日志
	require.Panics(t, func() {
		log.Panic("stdlib panic check")
	})

	// River Slog（minLevel=WARN）过滤 INFO，仅输出 WARN/ERROR 并自动携带上下文与真实 caller
	ctx := tenant.WithTenant(pkgtrace.WithTraceID(context.Background(), "trace-river-1"), "000000")
	riverSlog.InfoContext(ctx, "river verbose info dropped")
	_, _, riverWarnLine, _ := runtime.Caller(0)
	riverSlog.WarnContext(ctx, "river job retry", slog.String("kind", "cleanup")) // riverWarnLine + 1

	// 普通 Slog("thirdparty") 遵循全局级别
	plainSlog.InfoContext(ctx, "thirdparty ready")

	entries := cap.Entries()
	require.Len(t, entries, 4)

	require.Equal(t, "INFO", entries[0][logger.FieldLevel])
	require.Equal(t, "stdlib message 7", entries[0][logger.FieldMessage])
	require.Equal(t, fmt.Sprintf("logger/logger_test.go:%d", logLine+1), entries[0][logger.FieldCaller])

	require.Equal(t, "stdlib panic check", entries[1][logger.FieldMessage])

	require.Equal(t, "WARN", entries[2][logger.FieldLevel])
	require.Equal(t, "river", entries[2][logger.FieldComponent])
	require.Equal(t, "river job retry", entries[2][logger.FieldMessage])
	require.Equal(t, "trace-river-1", entries[2][logger.FieldTraceID])
	require.Equal(t, "000000", entries[2][logger.FieldTenantID])
	require.Equal(t, "cleanup", entries[2]["kind"])
	require.Equal(t, fmt.Sprintf("logger/logger_test.go:%d", riverWarnLine+1), entries[2][logger.FieldCaller])

	require.Equal(t, "INFO", entries[3][logger.FieldLevel])
	require.Equal(t, "thirdparty", entries[3][logger.FieldComponent])
	require.Equal(t, "thirdparty ready", entries[3][logger.FieldMessage])
}

func TestWithGroupKeepsContextDimensionsAtRoot(t *testing.T) {
	cap := logger.CaptureForTest(t)
	sl := logger.Slog("grouped").WithGroup("http")
	ctx := tenant.WithTenant(pkgtrace.WithTraceID(context.Background(), "trace-group-1"), "000000")

	sl.WarnContext(ctx, "grouped warning", slog.Int("status", 429))
	entry := cap.Last()
	require.Equal(t, "trace-group-1", entry[logger.FieldTraceID])
	require.Equal(t, "000000", entry[logger.FieldTenantID])
	require.Contains(t, entry, logger.FieldCaller)

	httpGroup, ok := entry["http"].(map[string]any)
	require.True(t, ok, "http 分组应为嵌套对象")
	require.Equal(t, float64(429), httpGroup["status"])
}

func TestIsolatedNewLoggerDoesNotMutateGlobal(t *testing.T) {
	cap := logger.CaptureForTest(t, logger.WithCaptureService("service-global"))

	var isolatedBuf bytes.Buffer
	iso, err := logger.New(logger.Config{
		Service: "service-isolated",
		Env:     "dev",
		Level:   "info",
		Output:  &isolatedBuf,
	})
	require.NoError(t, err)

	iso.Component("iso.a").Component("iso.b").Info(context.Background(), "isolated only")
	logger.Info(context.Background(), "global only")

	require.Equal(t, 1, cap.Len())
	require.Equal(t, "service-global", cap.Last()[logger.FieldService])

	var isoEntry map[string]any
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(isolatedBuf.Bytes()), &isoEntry))
	require.Equal(t, "service-isolated", isoEntry[logger.FieldService])
	require.Equal(t, "iso.b", isoEntry[logger.FieldComponent])
	require.Equal(t, 1, strings.Count(isolatedBuf.String(), `"component":`))
}

func TestCaptureForTest_ConcurrentRaceSafetyAndCleanupRestore(t *testing.T) {
	// 验证内层 CaptureForTest 退出后自动还原外层捕获器
	outer := logger.CaptureForTest(t, logger.WithCaptureService("service-outer"))

	t.Run("inner_capture_concurrent", func(t *testing.T) {
		inner := logger.CaptureForTest(t, logger.WithCaptureService("service-inner"))
		comp := logger.Component("worker")
		sl := logger.Slog("river")

		const workers = 8
		const perWorker = 10
		var wg sync.WaitGroup
		for i := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				ctx := tenant.WithTenant(context.Background(), "000000")
				for j := range perWorker {
					comp.Info(ctx, "concurrent logger", logger.Int("worker", id), logger.Int("seq", j))
					logx.Infow("concurrent logx", logx.Field("worker", id))
					log.Printf("concurrent stdlib %d-%d", id, j)
					sl.WarnContext(ctx, "concurrent slog", slog.Int("worker", id))
				}
			}(i)
		}
		wg.Wait()

		entries := inner.Entries()
		require.Len(t, entries, workers*perWorker*4)
		for _, entry := range entries {
			require.Equal(t, "service-inner", entry[logger.FieldService])
		}
	})

	// 内层 t.Cleanup 执行完毕后，日志必须自动恢复路由至 outer
	logger.Info(context.Background(), "back to outer")
	logx.Info("logx back to outer")
	log.Print("stdlib back to outer")

	entries := outer.Entries()
	require.Len(t, entries, 3)
	for _, entry := range entries {
		require.Equal(t, "service-outer", entry[logger.FieldService])
	}
}

func TestHandler_SlogtestCompliance(t *testing.T) {
	var buf bytes.Buffer
	h, err := logger.NewHandler(logger.Config{
		Service: "service-slogtest",
		Env:     "test",
		Level:   "debug",
		Format:  logger.FormatJSON,
		Output:  &buf,
	})
	require.NoError(t, err)

	err = slogtest.TestHandler(h, func() []map[string]any {
		var results []map[string]any
		for _, line := range strings.Split(buf.String(), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var m map[string]any
			require.NoError(t, json.Unmarshal([]byte(line), &m))
			// 将本项目标准字段 ts 映射回 slogtest 约定的 time 键以验证处理器语义合规性
			if ts, ok := m[logger.FieldTimestamp]; ok {
				m[slog.TimeKey] = ts
				delete(m, logger.FieldTimestamp)
			}
			results = append(results, m)
		}
		return results
	})
	require.NoError(t, err)
}

func TestCaptureForTest_ReInitStillCaptured(t *testing.T) {
	cap := logger.CaptureForTest(t, logger.WithCaptureService("service-before"))
	require.NoError(t, logger.Init(logger.Config{
		Service: "service-after",
		Env:     "dev",
		Level:   "info",
	}))
	logger.Info(context.Background(), "reinit routed to capture")

	entry := cap.Last()
	require.NotNil(t, entry)
	require.Equal(t, "service-after", entry[logger.FieldService])
	require.Equal(t, "dev", entry[logger.FieldEnv])
	require.Equal(t, "reinit routed to capture", entry[logger.FieldMessage])
}

func TestLogger_NeedsSource(t *testing.T) {
	t.Run("default_add_source_false", func(t *testing.T) {
		_ = logger.CaptureForTest(t, logger.WithCaptureAddSource(false))
		l := logger.Component("gorm").WithMinLevel(logger.LevelInfo)
		require.False(t, l.NeedsSource(slog.LevelDebug))
		require.False(t, l.NeedsSource(slog.LevelInfo))
		require.True(t, l.NeedsSource(slog.LevelWarn))
		require.True(t, l.NeedsSource(slog.LevelError))

		var nilLogger *logger.Logger
		require.False(t, nilLogger.NeedsSource(slog.LevelInfo))
		require.True(t, nilLogger.NeedsSource(slog.LevelWarn))
	})

	t.Run("add_source_true", func(t *testing.T) {
		_ = logger.CaptureForTest(t, logger.WithCaptureAddSource(true))
		l := logger.Component("gorm").WithMinLevel(logger.LevelInfo)
		require.True(t, l.NeedsSource(slog.LevelDebug))
		require.True(t, l.NeedsSource(slog.LevelInfo))
		require.True(t, l.NeedsSource(slog.LevelWarn))
		require.True(t, l.NeedsSource(slog.LevelError))
	})

	t.Run("isolated_new_logger_with_min_level", func(t *testing.T) {
		var buf bytes.Buffer
		offLogger, err := logger.New(logger.Config{AddSource: false, Output: &buf})
		require.NoError(t, err)
		require.False(t, offLogger.WithMinLevel(logger.LevelDebug).NeedsSource(slog.LevelInfo))
		require.True(t, offLogger.WithMinLevel(logger.LevelDebug).NeedsSource(slog.LevelWarn))

		onLogger, err := logger.New(logger.Config{AddSource: true, Output: &buf})
		require.NoError(t, err)
		require.True(t, onLogger.WithMinLevel(logger.LevelDebug).NeedsSource(slog.LevelInfo))
	})
}
