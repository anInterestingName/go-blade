package job

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/trace"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func scrapeCollectorMetrics(t *testing.T, c *metrics.Collector) string {
	t.Helper()
	rec := httptest.NewRecorder()
	c.Handler()(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	return rec.Body.String()
}

func withSpanRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	oldTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(oldTP)
	})
	return recorder
}

func TestRiverObservabilityMiddleware_SuccessErrorAndPanic_WithOTelRootSpan(t *testing.T) {
	recorder := withSpanRecorder(t)
	collector := metrics.NewCollector()
	mw := NewRiverObservabilityMiddleware("commerce", collector)

	jobRow := &rivertype.JobRow{
		ID:          1001,
		Kind:        "commerce_payment_reconcile",
		Queue:       river.QueueDefault,
		Attempt:     1,
		MaxAttempts: 3,
		EncodedArgs: []byte(`{"payment_secret":"never_in_span_or_metrics_999"}`),
	}

	// 即使外层 ctx 已有父 Span，River 作业中间件仍应开启独立的 Root Span
	outerCtx, outerSpan := otel.Tracer("outer").Start(context.Background(), "outer-parent")
	outerTraceID := outerSpan.SpanContext().TraceID().String()
	defer outerSpan.End()

	// 1. 成功执行路径
	var observedInFlight string
	var innerTraceID string
	err := mw.Work(outerCtx, jobRow, func(workCtx context.Context) error {
		innerTraceID = trace.TraceIDFromContext(workCtx)
		observedInFlight = scrapeCollectorMetrics(t, collector)
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, innerTraceID)
	assert.NotEqual(t, outerTraceID, innerTraceID, "River 作业应创建独立 OTel Root Span")
	assert.Contains(t, observedInFlight, `blade_job_in_flight{job="commerce_payment_reconcile",service="commerce"} 1`)

	// 2. 失败返回路径（记录耗时与 Span Error，不重复写 runs_total）
	jobRow.Attempt = 2
	err = mw.Work(context.Background(), jobRow, func(workCtx context.Context) error {
		return errors.New("gateway timeout token=secret_err_tok")
	})
	require.Error(t, err)

	// 3. Panic 路径（记录耗时与 Span Error 后必须继续抛出 panic 交由 River ErrorHandler）
	jobRow.Attempt = 3
	assert.Panics(t, func() {
		_ = mw.Work(context.Background(), jobRow, func(workCtx context.Context) error {
			panic("worker crash password=panic_mw_pwd")
		})
	})

	body := scrapeCollectorMetrics(t, collector)
	assert.Contains(t, body, `blade_job_runs_total{job="commerce_payment_reconcile",result="ok",service="commerce"} 1`)
	assert.NotContains(t, body, `result="error"`, "错误计数应统一交由 RiverErrorHandler 记录避免重复")
	assert.NotContains(t, body, `result="panic"`, "Panic 计数应统一交由 RiverErrorHandler 记录避免重复")
	assert.Contains(t, body, `blade_job_duration_seconds_count{job="commerce_payment_reconcile",service="commerce"} 3`)
	assert.Contains(t, body, `blade_job_last_success_timestamp_seconds{job="commerce_payment_reconcile",service="commerce"} `)
	assert.Contains(t, body, `blade_job_in_flight{job="commerce_payment_reconcile",service="commerce"} 0`)

	// 验证 OTel Root Spans（过滤掉 outer-parent）
	ended := recorder.Ended()
	var jobSpans []sdktrace.ReadOnlySpan
	for _, sp := range ended {
		if sp.Name() == "job/commerce_payment_reconcile" {
			jobSpans = append(jobSpans, sp)
		}
	}
	require.Len(t, jobSpans, 3)

	assert.False(t, jobSpans[0].Parent().IsValid(), "成功作业应为 Root Span")
	assert.Equal(t, innerTraceID, jobSpans[0].SpanContext().TraceID().String())
	assert.NotEqual(t, codes.Error, jobSpans[0].Status().Code)

	assert.Equal(t, codes.Error, jobSpans[1].Status().Code)
	assert.NotContains(t, jobSpans[1].Status().Description, "secret_err_tok")

	assert.Equal(t, codes.Error, jobSpans[2].Status().Code)
	assert.NotContains(t, jobSpans[2].Status().Description, "panic_mw_pwd")

	for _, sp := range jobSpans {
		for _, attr := range sp.Attributes() {
			assert.NotContains(t, attr.Value.Emit(), "never_in_span_or_metrics_999")
		}
	}
}

type stubErrorHandler struct {
	errCalled   int
	panicCalled int
}

func (s *stubErrorHandler) HandleError(context.Context, *rivertype.JobRow, error) *river.ErrorHandlerResult {
	s.errCalled++
	return &river.ErrorHandlerResult{SetCancelled: true}
}

func (s *stubErrorHandler) HandlePanic(context.Context, *rivertype.JobRow, any, string) *river.ErrorHandlerResult {
	s.panicCalled++
	return &river.ErrorHandlerResult{SetCancelled: true}
}

func TestRiverErrorHandler_ErrorDiscardedPanic_MetricsAndRedaction(t *testing.T) {
	capture := logger.CaptureForTest(t)

	collector := metrics.NewCollector()
	delegate := &stubErrorHandler{}
	handler := NewRiverErrorHandler("auth", collector, delegate)

	sensitiveArgs := []byte(`{"api_key":"sk_live_never_log_me","verification_code":"889900","smtp_password":"secret_smtp_pass"}`)

	// 1. 中间失败重试（Attempt < MaxAttempts -> result="error"）
	retryRow := &rivertype.JobRow{
		ID:          2001,
		Kind:        "auth_email_flow_cleanup",
		Queue:       river.QueueDefault,
		Attempt:     1,
		MaxAttempts: 3,
		EncodedArgs: sensitiveArgs,
	}
	res1 := handler.HandleError(context.Background(), retryRow, errors.New("smtp relay error password=raw_err_pwd"))
	require.NotNil(t, res1)
	assert.True(t, res1.SetCancelled)

	// 2. 最终耗尽丢弃（Attempt >= MaxAttempts -> result="discarded" + 告警日志）
	discardRow := &rivertype.JobRow{
		ID:          2002,
		Kind:        "auth_email_flow_cleanup",
		Queue:       river.QueueDefault,
		Attempt:     3,
		MaxAttempts: 3,
		EncodedArgs: sensitiveArgs,
	}
	res2 := handler.HandleError(context.Background(), discardRow, errors.New("db unreachable token=raw_discard_tok"))
	require.NotNil(t, res2)

	// 3. Panic 回调（result="panic" + 脱敏栈）
	res3 := handler.HandlePanic(
		context.Background(),
		discardRow,
		"nil deref postgres://blade:panic_secret_pw@127.0.0.1:5433/blade_go",
		"goroutine 42 [running]:\nmain.work()\n\t/app/worker.go:88\nsecret=stack_secret_val",
	)
	require.NotNil(t, res3)
	assert.Equal(t, 2, delegate.errCalled)
	assert.Equal(t, 1, delegate.panicCalled)

	body := scrapeCollectorMetrics(t, collector)
	assert.Contains(t, body, `blade_job_runs_total{job="auth_email_flow_cleanup",result="error",service="auth"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="auth_email_flow_cleanup",result="discarded",service="auth"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="auth_email_flow_cleanup",result="panic",service="auth"} 1`)

	entries := capture.Entries()
	require.Len(t, entries, 3)

	assert.Equal(t, "job.river.retry_scheduled", entries[0][logger.FieldEvent])
	assert.Equal(t, "auth_email_flow_cleanup", entries[0]["job"])
	assert.Equal(t, "auth", entries[0]["job_service"])
	assert.Equal(t, "error", entries[0]["result"])

	assert.Equal(t, "job.river.discarded", entries[1][logger.FieldEvent])
	assert.Equal(t, true, entries[1]["alert"])
	assert.Equal(t, "critical", entries[1]["severity"])
	assert.Equal(t, "discarded", entries[1]["result"])

	assert.Equal(t, "job.river.panic", entries[2][logger.FieldEvent])
	assert.Equal(t, "panic", entries[2]["result"])
	assert.Contains(t, entries[2][logger.FieldStack], "goroutine 42 [running]")

	logged := capture.Raw()
	// 严禁输出 EncodedArgs 原文及错误/Panic/堆栈中的凭据
	for _, secret := range []string{
		"sk_live_never_log_me",
		"889900",
		"secret_smtp_pass",
		"raw_err_pwd",
		"raw_discard_tok",
		"panic_secret_pw",
		"stack_secret_val",
	} {
		assert.NotContains(t, logged, secret, "RiverErrorHandler 日志严禁泄露敏感字段 %q", secret)
	}
}

func TestScheduler_OTelRootSpanAndJobMetrics(t *testing.T) {
	recorder := withSpanRecorder(t)
	collector := metrics.NewCollector()

	s := NewScheduler()
	s.SetServiceName("auth-fallback")
	s.SetMetricsCollector(collector)

	// 1. 成功任务：验证 Root Span + TraceID 透传 + ok 指标
	var capturedTraceID string
	require.NoError(t, s.RegisterInterval("mem_ok_job", time.Minute, func(ctx context.Context) error {
		capturedTraceID = trace.TraceIDFromContext(ctx)
		return nil
	}, WithDistributedLock(false)))
	require.NoError(t, s.RunOnce(context.Background(), "mem_ok_job"))
	require.NotEmpty(t, capturedTraceID)

	// 2. 失败任务：验证 Error Span + error 指标
	require.NoError(t, s.RegisterInterval("mem_err_job", time.Minute, func(ctx context.Context) error {
		return errors.New("cleanup failed")
	}, WithDistributedLock(false)))
	require.Error(t, s.RunOnce(context.Background(), "mem_err_job"))

	// 3. Panic 任务：验证 Error Span + panic 指标
	require.NoError(t, s.RegisterInterval("mem_panic_job", time.Minute, func(ctx context.Context) error {
		panic("boom in memory scheduler")
	}, WithDistributedLock(false)))
	require.Error(t, s.RunOnce(context.Background(), "mem_panic_job"))

	// 4. 抢锁跳过任务：两次连续触发同一分布式锁窗口，第 1 次 ok，第 2 次 skipped
	require.NoError(t, s.RegisterInterval("mem_locked_job", time.Minute, func(ctx context.Context) error {
		return nil
	}, WithDistributedLock(true, 2*time.Second)))
	require.NoError(t, s.RunOnce(context.Background(), "mem_locked_job"))
	require.NoError(t, s.RunOnce(context.Background(), "mem_locked_job"))

	body := scrapeCollectorMetrics(t, collector)
	assert.Contains(t, body, `blade_job_runs_total{job="mem_ok_job",result="ok",service="auth-fallback"} 1`)
	assert.Contains(t, body, `blade_job_last_success_timestamp_seconds{job="mem_ok_job",service="auth-fallback"} `)
	assert.Contains(t, body, `blade_job_runs_total{job="mem_err_job",result="error",service="auth-fallback"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="mem_panic_job",result="panic",service="auth-fallback"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="mem_locked_job",result="ok",service="auth-fallback"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="mem_locked_job",result="skipped",service="auth-fallback"} 1`)
	assert.Contains(t, body, `blade_job_duration_seconds_count{job="mem_locked_job",service="auth-fallback"} 1`)
	assert.Contains(t, body, `blade_job_in_flight{job="mem_ok_job",service="auth-fallback"} 0`)

	spansByName := make(map[string]sdktrace.ReadOnlySpan)
	for _, sp := range recorder.Ended() {
		spansByName[sp.Name()] = sp
	}
	require.Contains(t, spansByName, "job/mem_ok_job")
	assert.False(t, spansByName["job/mem_ok_job"].Parent().IsValid())
	assert.Equal(t, capturedTraceID, spansByName["job/mem_ok_job"].SpanContext().TraceID().String())
	assert.NotEqual(t, codes.Error, spansByName["job/mem_ok_job"].Status().Code)

	require.Contains(t, spansByName, "job/mem_err_job")
	assert.Equal(t, codes.Error, spansByName["job/mem_err_job"].Status().Code)

	require.Contains(t, spansByName, "job/mem_panic_job")
	assert.Equal(t, codes.Error, spansByName["job/mem_panic_job"].Status().Code)
}

func TestRunLoop_MetricsIdleSuppressionWorkedErrorAndPanic(t *testing.T) {
	collector := metrics.NewCollector()

	// 1. 默认 IdleMetrics=false 时，空闲空轮询（worked=false, err=nil）不刷 runs_total
	ctx1, cancel1 := context.WithCancel(context.Background())
	var step atomic.Int32
	var inFlightBody string
	RunLoop(ctx1, LoopConfig{
		Name:        "state_machine_loop",
		Service:     "vpn",
		Interval:    10 * time.Millisecond,
		RunOnStart:  true,
		IdleMetrics: false,
		Metrics:     collector,
	}, func(loopCtx context.Context) (bool, error) {
		switch step.Add(1) {
		case 1:
			inFlightBody = scrapeCollectorMetrics(t, collector)
			return false, nil // 空闲：不记 runs_total
		case 2:
			return true, nil // 有业务处理：记 ok
		case 3:
			return true, errors.New("panel transient error") // 错误：记 error
		case 4:
			panic("loop panic") // Panic：记 panic 并继续
		default:
			cancel1()
			return false, nil
		}
	})

	assert.Contains(t, inFlightBody, `blade_job_in_flight{job="state_machine_loop",service="vpn"} 1`)
	body := scrapeCollectorMetrics(t, collector)
	assert.Contains(t, body, `blade_job_runs_total{job="state_machine_loop",result="ok",service="vpn"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="state_machine_loop",result="error",service="vpn"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="state_machine_loop",result="panic",service="vpn"} 1`)
	assert.Contains(t, body, `blade_job_duration_seconds_count{job="state_machine_loop",service="vpn"} 3`)
	assert.Contains(t, body, `blade_job_in_flight{job="state_machine_loop",service="vpn"} 0`)

	// 2. 开启 IdleMetrics=true 时，空闲轮询也会记录 ok
	ctx2, cancel2 := context.WithCancel(context.Background())
	RunLoop(ctx2, LoopConfig{
		Name:        "idle_tracked_loop",
		Service:     "vpn",
		Interval:    10 * time.Millisecond,
		RunOnStart:  true,
		IdleMetrics: true,
		Metrics:     collector,
	}, func(loopCtx context.Context) (bool, error) {
		cancel2()
		return false, nil
	})
	body2 := scrapeCollectorMetrics(t, collector)
	assert.Contains(t, body2, `blade_job_runs_total{job="idle_tracked_loop",result="ok",service="vpn"} 1`)
}
