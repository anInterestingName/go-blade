package logpipeline

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	oteltrace "go.opentelemetry.io/otel/trace"
)

type sampleEntry struct {
	TenantID string `json:"tenant_id"`
	Value    string `json:"value"`
}

type failRecorder struct{}

func (failRecorder) Record(context.Context, sampleEntry) error {
	return errors.New("sink unavailable")
}

func TestPipelineRecorders_MemoryMQLogAndMulti(t *testing.T) {
	mem := NewMemoryRecorder(2, func(e *sampleEntry) {
		if e.TenantID == "" {
			e.TenantID = "000000"
		}
	})
	broker := mq.NewMemoryBroker(mq.Config{Driver: mq.DriverMemory, ServiceName: "pipeline-test"})
	defer func() { _ = broker.Close(context.Background()) }()

	received := make(chan sampleEntry, 4)
	require.NoError(t, broker.Subscribe("blade.test.pipeline", func(_ context.Context, msg mq.Message) error {
		var e sampleEntry
		if err := msg.DecodeJSON(&e); err == nil {
			received <- e
		}
		return nil
	}))

	mqRec := NewMQRecorder(broker, "blade.test.pipeline", func(e *sampleEntry) string {
		return e.TenantID
	})
	logRec := NewLogRecorder("test log", "payload", func(e *sampleEntry) {
		if e.Value == "raw" {
			e.Value = "masked"
		}
	})

	multi := NewMultiRecorder[sampleEntry](nil, mem, mqRec, logRec, failRecorder{})
	err := multi.Record(context.Background(), sampleEntry{Value: "raw"})
	require.EqualError(t, err, "sink unavailable")

	// 写入超过容量 2 的条目，验证环形淘汰。
	require.NoError(t, mem.Record(context.Background(), sampleEntry{TenantID: "1", Value: "v2"}))
	require.NoError(t, mem.Record(context.Background(), sampleEntry{TenantID: "2", Value: "v3"}))
	entries := mem.Entries()
	require.Len(t, entries, 2)
	assert.Equal(t, "v2", entries[0].Value)
	assert.Equal(t, "v3", entries[1].Value)

	msg := <-received
	assert.Equal(t, "raw", msg.Value)
}

func TestMemoryRecorder_RingWrapOrderAndConcurrency(t *testing.T) {
	empty := NewMemoryRecorder[sampleEntry](4, nil)
	gotEmpty := empty.Entries()
	require.NotNil(t, gotEmpty)
	assert.Empty(t, gotEmpty)

	var nilRec *MemoryRecorder[sampleEntry]
	assert.Nil(t, nilRec.Entries())

	single := NewMemoryRecorder[sampleEntry](1, nil)
	require.NoError(t, single.Record(context.Background(), sampleEntry{Value: "a"}))
	require.NoError(t, single.Record(context.Background(), sampleEntry{Value: "b"}))
	require.Len(t, single.Entries(), 1)
	assert.Equal(t, "b", single.Entries()[0].Value)

	ring := NewMemoryRecorder[sampleEntry](3, nil)
	for _, v := range []string{"1", "2", "3", "4", "5"} {
		require.NoError(t, ring.Record(context.Background(), sampleEntry{Value: v}))
	}
	got := ring.Entries()
	require.Len(t, got, 3)
	assert.Equal(t, []string{"3", "4", "5"}, []string{got[0].Value, got[1].Value, got[2].Value})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				_ = ring.Record(context.Background(), sampleEntry{TenantID: "t", Value: "concurrent"})
				_ = ring.Entries()
			}
		}(g)
	}
	wg.Wait()
	assert.Len(t, ring.Entries(), 3)
}

type publishedRecord struct {
	topic        string
	entry        sampleEntry
	partitionKey string
	tenantID     string
	traceID      string
	spanCtx      oteltrace.SpanContext
	ctxErr       error
}

type mockAsyncBroker struct {
	publishFn func(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error
	closeFn   func(ctx context.Context) error
}

func (m *mockAsyncBroker) Publish(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error {
	if m.publishFn != nil {
		return m.publishFn(ctx, topic, payload, opts...)
	}
	return nil
}

func (m *mockAsyncBroker) Subscribe(string, mq.HandlerFunc, ...mq.SubscribeOption) error {
	return nil
}

func (m *mockAsyncBroker) Close(ctx context.Context) error {
	if m.closeFn != nil {
		return m.closeFn(ctx)
	}
	return nil
}

type capturedFallback struct {
	mu      sync.Mutex
	entries []publishedRecord
}

func (f *capturedFallback) Record(ctx context.Context, entry sampleEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append(f.entries, publishedRecord{
		entry:    entry,
		tenantID: tenant.FromTenant(ctx),
		traceID:  trace.TraceIDFromContext(ctx),
		spanCtx:  oteltrace.SpanContextFromContext(ctx),
		ctxErr:   ctx.Err(),
	})
	return nil
}

func (f *capturedFallback) snapshot() []publishedRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]publishedRecord, len(f.entries))
	copy(out, f.entries)
	return out
}

func TestAsyncMQRecorder_NonBlockingAndDetachedContext(t *testing.T) {
	tpHolder, err := trace.InitTracer(trace.Config{ServiceName: "pipeline-async-test", Sampler: 1.0, Disabled: true})
	require.NoError(t, err)
	defer func() { _ = tpHolder.Shutdown(context.Background()) }()

	collector := metrics.NewCollector()
	releaseCh := make(chan struct{})
	startedCh := make(chan struct{}, 4)

	var mu sync.Mutex
	var published []publishedRecord

	broker := &mockAsyncBroker{
		publishFn: func(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error {
			select {
			case startedCh <- struct{}{}:
			default:
			}
			<-releaseCh
			var pubOpts mq.PublishOptions
			for _, opt := range opts {
				if opt != nil {
					opt(&pubOpts)
				}
			}
			mu.Lock()
			published = append(published, publishedRecord{
				topic:        topic,
				entry:        payload.(sampleEntry),
				partitionKey: pubOpts.Key,
				tenantID:     tenant.FromTenant(ctx),
				traceID:      trace.TraceIDFromContext(ctx),
				spanCtx:      oteltrace.SpanContextFromContext(ctx),
				ctxErr:       ctx.Err(),
			})
			mu.Unlock()
			return nil
		},
	}

	fb := &capturedFallback{}
	rec := NewAsyncMQRecorder(broker, "blade.audit.api", func(e *sampleEntry) string {
		return e.TenantID
	}, AsyncMQOptions[sampleEntry]{
		BufferSize:     8,
		Workers:        1,
		PublishTimeout: time.Second,
		Fallback:       fb,
		ServiceName:    "service-gateway",
		Metrics:        collector,
	})

	reqCtx, cancelReq := context.WithCancel(context.Background())
	reqCtx = tenant.WithTenant(reqCtx, "100001")
	reqCtx, span := trace.StartSpan(reqCtx, "POST /blade-system/user/submit")
	expectedSpanCtx := oteltrace.SpanContextFromContext(reqCtx)
	expectedTraceID := trace.TraceIDFromContext(reqCtx)

	start := time.Now()
	require.NoError(t, rec.Record(reqCtx, sampleEntry{TenantID: "100001", Value: "audit-1"}))
	elapsed := time.Since(start)
	assert.Less(t, elapsed, 20*time.Millisecond, "AsyncMQRecorder.Record 不得受阻塞 Broker 拖累")

	// 模拟 HTTP 请求返回后 net/http 立即 cancel r.Context() 与结束 Span
	span.End()
	cancelReq()
	<-startedCh

	// 放行阻塞中的 Publish
	close(releaseCh)
	require.NoError(t, rec.Close(context.Background()))

	mu.Lock()
	require.Len(t, published, 1)
	got := published[0]
	mu.Unlock()

	assert.Equal(t, "blade.audit.api", got.topic)
	assert.Equal(t, "100001", got.partitionKey)
	assert.Equal(t, "100001", got.tenantID)
	assert.Equal(t, expectedTraceID, got.traceID)
	assert.Equal(t, expectedSpanCtx.TraceID(), got.spanCtx.TraceID())
	assert.Equal(t, expectedSpanCtx.SpanID(), got.spanCtx.SpanID())
	assert.NoError(t, got.ctxErr, "后台发布必须使用脱离请求生命周期的独立上下文")
	assert.Empty(t, fb.snapshot())
	assert.Equal(t, float64(1), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.LogPipelineResultQueued)))
	assert.Equal(t, float64(1), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.LogPipelineResultOK)))
	assert.Equal(t, float64(0), testutil.ToFloat64(collector.MQPublishTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.MQPublishResultOK)), "AsyncMQRecorder 不得重复递增 blade_mq_publish_total")
}

func TestAsyncMQRecorder_QueueFullAndConcurrentCloseSafety(t *testing.T) {
	collector := metrics.NewCollector()
	blockCh := make(chan struct{})
	firstEntered := make(chan struct{})
	var firstOnce sync.Once
	var publishedCount atomic.Int64

	broker := &mockAsyncBroker{
		publishFn: func(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error {
			firstOnce.Do(func() { close(firstEntered) })
			select {
			case <-blockCh:
			case <-ctx.Done():
				return ctx.Err()
			}
			publishedCount.Add(1)
			return nil
		},
	}

	fb := &capturedFallback{}
	rec := NewAsyncMQRecorder(broker, "blade.audit.api", func(e *sampleEntry) string {
		return e.TenantID
	}, AsyncMQOptions[sampleEntry]{
		BufferSize:     2,
		Workers:        1,
		PublishTimeout: 2 * time.Second,
		Fallback:       fb,
		ServiceName:    "service-gateway",
		Metrics:        collector,
	})

	// 1. 首条进入唯一 worker 并阻塞，接着填满容量为 2 的缓冲通道
	require.NoError(t, rec.Record(context.Background(), sampleEntry{TenantID: "1", Value: "inflight"}))
	<-firstEntered
	require.NoError(t, rec.Record(context.Background(), sampleEntry{TenantID: "1", Value: "buf-1"}))
	require.NoError(t, rec.Record(context.Background(), sampleEntry{TenantID: "1", Value: "buf-2"}))

	// 2. 第 4 条因缓冲满立即非阻塞触发 Fallback 并计入 dropped
	reqCtx, cancel := context.WithCancel(tenant.WithTenant(context.Background(), "200002"))
	reqCtx = trace.WithTraceID(reqCtx, "trace-dropped-1")
	cancel()

	start := time.Now()
	require.NoError(t, rec.Record(reqCtx, sampleEntry{TenantID: "200002", Value: "overflow"}))
	assert.Less(t, time.Since(start), 20*time.Millisecond)

	fbEntries := fb.snapshot()
	require.Len(t, fbEntries, 1)
	assert.Equal(t, "overflow", fbEntries[0].entry.Value)
	assert.Equal(t, "200002", fbEntries[0].tenantID)
	assert.Equal(t, "trace-dropped-1", fbEntries[0].traceID)
	assert.NoError(t, fbEntries[0].ctxErr)
	assert.Equal(t, float64(3), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.LogPipelineResultQueued)))
	assert.Equal(t, float64(1), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.LogPipelineResultDropped)))
	assert.Equal(t, float64(0), testutil.ToFloat64(collector.MQPublishTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.MQPublishResultDropped)))

	close(blockCh)
	require.NoError(t, rec.Close(context.Background()))
	assert.Equal(t, int64(3), publishedCount.Load())

	// 3. 高并发写入 + 并发 Close 绝不出现 send on closed channel panic
	collector2 := metrics.NewCollector()
	fb2 := &capturedFallback{}
	var ok2 atomic.Int64
	rec2 := NewAsyncMQRecorder(&mockAsyncBroker{
		publishFn: func(context.Context, string, any, ...mq.PublishOption) error {
			time.Sleep(100 * time.Microsecond)
			ok2.Add(1)
			return nil
		},
	}, "blade.log.error", nil, AsyncMQOptions[sampleEntry]{
		BufferSize:     16,
		Workers:        2,
		PublishTimeout: time.Second,
		Fallback:       fb2,
		ServiceName:    "service-gateway",
		Metrics:        collector2,
	})

	const goroutines = 16
	const perG = 25
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				assert.NotPanics(t, func() {
					_ = rec2.Record(context.Background(), sampleEntry{TenantID: "000000", Value: "burst"})
				})
				if id == 0 && i == 5 {
					_ = rec2.Close(context.Background())
				}
			}
		}(g)
	}
	wg.Wait()
	require.NoError(t, rec2.Close(context.Background()))

	total := int64(goroutines * perG)
	queued := int64(testutil.ToFloat64(collector2.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.LogPipelineResultQueued)))
	dropped := int64(testutil.ToFloat64(collector2.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.LogPipelineResultDropped)))
	okMetric := int64(testutil.ToFloat64(collector2.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.LogPipelineResultOK)))
	assert.Equal(t, total, queued+dropped)
	assert.Equal(t, queued, okMetric)
	assert.Equal(t, total, okMetric+dropped)
	assert.Equal(t, okMetric, ok2.Load())
	assert.Equal(t, dropped, int64(len(fb2.snapshot())))
	assert.Equal(t, float64(0), testutil.ToFloat64(collector2.MQPublishTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.MQPublishResultOK)))
	assert.Equal(t, float64(0), testutil.ToFloat64(collector2.MQPublishTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.MQPublishResultDropped)))
}

func TestAsyncMQRecorder_PublishFailureTimeoutAndCloseDrain(t *testing.T) {
	t.Run("PublishErrorAndTimeoutTriggerFallback", func(t *testing.T) {
		collector := metrics.NewCollector()
		fb := &capturedFallback{}
		var calls atomic.Int32
		rec := NewAsyncMQRecorder(&mockAsyncBroker{
			publishFn: func(ctx context.Context, _ string, _ any, _ ...mq.PublishOption) error {
				if calls.Add(1) == 1 {
					return errors.New("broker down")
				}
				<-ctx.Done()
				return ctx.Err()
			},
		}, "blade.audit.api", nil, AsyncMQOptions[sampleEntry]{
			BufferSize:     8,
			Workers:        1,
			PublishTimeout: 40 * time.Millisecond,
			Fallback:       fb,
			ServiceName:    "service-gateway",
			Metrics:        collector,
		})

		ctx1 := trace.WithTraceID(tenant.WithTenant(context.Background(), "100001"), "trace-err")
		ctx2 := trace.WithTraceID(tenant.WithTenant(context.Background(), "100002"), "trace-timeout")
		require.NoError(t, rec.Record(ctx1, sampleEntry{Value: "err-item"}))
		require.NoError(t, rec.Record(ctx2, sampleEntry{Value: "timeout-item"}))
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer closeCancel()
		require.NoError(t, rec.Close(closeCtx))

		fbEntries := fb.snapshot()
		require.Len(t, fbEntries, 2)
		assert.Equal(t, "err-item", fbEntries[0].entry.Value)
		assert.Equal(t, "trace-err", fbEntries[0].traceID)
		assert.NoError(t, fbEntries[0].ctxErr)
		assert.Equal(t, "timeout-item", fbEntries[1].entry.Value)
		assert.Equal(t, "trace-timeout", fbEntries[1].traceID)
		assert.NoError(t, fbEntries[1].ctxErr)
		assert.Equal(t, float64(2), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.LogPipelineResultQueued)))
		assert.Equal(t, float64(2), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.LogPipelineResultFallback)))
		assert.Equal(t, float64(0), testutil.ToFloat64(collector.MQPublishTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.MQPublishResultFallback)))
	})

	t.Run("PublishErrorWithoutFallbackRecordsErrorAndStructuredLog", func(t *testing.T) {
		capture := logger.CaptureForTest(t)
		collector := metrics.NewCollector()
		rec := NewAsyncMQRecorder(&mockAsyncBroker{
			publishFn: func(context.Context, string, any, ...mq.PublishOption) error {
				return errors.New("broker offline")
			},
		}, "blade.log.error", nil, AsyncMQOptions[sampleEntry]{
			BufferSize:     4,
			Workers:        1,
			PublishTimeout: time.Second,
			ServiceName:    "service-gateway",
			Metrics:        collector,
		})

		ctx := trace.WithTraceID(tenant.WithTenant(context.Background(), "100001"), "trace-err-nofb")
		require.NoError(t, rec.Record(ctx, sampleEntry{TenantID: "100001", Value: "lost"}))
		require.NoError(t, rec.Close(context.Background()))

		assert.Equal(t, float64(1), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.LogPipelineResultQueued)))
		assert.Equal(t, float64(1), testutil.ToFloat64(collector.LogPipelineEventsTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.LogPipelineResultError)))
		assert.Equal(t, float64(0), testutil.ToFloat64(collector.MQPublishTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.MQPublishResultError)))

		entries := capture.Entries()
		require.Len(t, entries, 1)
		assert.Equal(t, "ERROR", entries[0][logger.FieldLevel])
		assert.Equal(t, "logpipeline", entries[0][logger.FieldComponent])
		assert.Equal(t, "logpipeline.publish.failed", entries[0][logger.FieldEvent])
		assert.Equal(t, "blade.log.error", entries[0]["topic"])
		assert.Equal(t, "service-gateway", entries[0]["pipeline_service"])
		assert.Equal(t, "100001", entries[0][logger.FieldTenantID])
		assert.Equal(t, "trace-err-nofb", entries[0][logger.FieldTraceID])
		assert.Equal(t, "broker offline", entries[0][logger.FieldError])
	})

	t.Run("CloseDrainsBacklogAndHonorsContextTimeout", func(t *testing.T) {
		// 1. 积压排空：Close(ctx) 等待所有已入队条目投递完成后返回
		var drained atomic.Int32
		recDrain := NewAsyncMQRecorder(&mockAsyncBroker{
			publishFn: func(context.Context, string, any, ...mq.PublishOption) error {
				time.Sleep(15 * time.Millisecond)
				drained.Add(1)
				return nil
			},
		}, "blade.audit.api", nil, AsyncMQOptions[sampleEntry]{
			BufferSize:     16,
			Workers:        1,
			PublishTimeout: time.Second,
		})
		for i := 0; i < 5; i++ {
			require.NoError(t, recDrain.Record(context.Background(), sampleEntry{Value: "drain"}))
		}
		drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer drainCancel()
		require.NoError(t, recDrain.Close(drainCtx))
		assert.Equal(t, int32(5), drained.Load())
		// 幂等二次 Close
		require.NoError(t, recDrain.Close(context.Background()))

		// 2. 超时返回：Close(shortCtx) 在阻塞超过预算时取消在途发布并返回 ctx.Err()
		inFlightCanceled := make(chan struct{})
		recTimeout := NewAsyncMQRecorder(&mockAsyncBroker{
			publishFn: func(ctx context.Context, _ string, _ any, _ ...mq.PublishOption) error {
				<-ctx.Done()
				close(inFlightCanceled)
				return ctx.Err()
			},
		}, "blade.audit.api", nil, AsyncMQOptions[sampleEntry]{
			BufferSize:     4,
			Workers:        1,
			PublishTimeout: 5 * time.Second,
			Fallback:       &capturedFallback{},
		})
		require.NoError(t, recTimeout.Record(context.Background(), sampleEntry{Value: "stuck"}))
		shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err := recTimeout.Close(shortCtx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		select {
		case <-inFlightCanceled:
		case <-time.After(time.Second):
			t.Fatal("Close 超时后应取消在途 Publish 上下文")
		}
	})
}

func TestLogRecorder_UsesPkgLoggerStructuredOutput(t *testing.T) {
	t.Run("JSONFormatInfoAndError", func(t *testing.T) {
		capture := logger.CaptureForTest(t)
		ctx := trace.WithTraceID(tenant.WithTenant(context.Background(), "100001"), "trace-lp-json")

		infoRec := NewLogRecorder("api audit", "audit", func(e *sampleEntry) {
			if e.Value == "secret" {
				e.Value = "******"
			}
		})
		require.NoError(t, infoRec.Record(ctx, sampleEntry{TenantID: "100001", Value: "secret"}))

		errRec := NewErrorLogRecorder[sampleEntry]("system error", "error_log", nil)
		require.NoError(t, errRec.Record(ctx, sampleEntry{TenantID: "100001", Value: "boom"}))

		entries := capture.Entries()
		require.Len(t, entries, 2)

		assert.Equal(t, "INFO", entries[0][logger.FieldLevel])
		assert.Equal(t, "logpipeline", entries[0][logger.FieldComponent])
		assert.Equal(t, "logpipeline.audit", entries[0][logger.FieldEvent])
		assert.Equal(t, "api audit", entries[0][logger.FieldMessage])
		assert.Equal(t, "100001", entries[0][logger.FieldTenantID])
		assert.Equal(t, "trace-lp-json", entries[0][logger.FieldTraceID])
		auditObj, ok := entries[0]["audit"].(map[string]any)
		require.True(t, ok, "JSON 模式下条目应以结构化嵌套对象输出")
		assert.Equal(t, "******", auditObj["value"])
		assert.NotContains(t, capture.Raw(), "secret")

		assert.Equal(t, "ERROR", entries[1][logger.FieldLevel])
		assert.Equal(t, "logpipeline", entries[1][logger.FieldComponent])
		assert.Equal(t, "logpipeline.error_log", entries[1][logger.FieldEvent])
		assert.Equal(t, "system error", entries[1][logger.FieldMessage])
		errObj, ok := entries[1]["error_log"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "boom", errObj["value"])
	})

	t.Run("TextFormatReadable", func(t *testing.T) {
		capture := logger.CaptureForTest(t, logger.WithCaptureFormat(logger.FormatText))
		infoRec := NewLogRecorder[sampleEntry]("api audit", "audit", nil)
		require.NoError(t, infoRec.Record(context.Background(), sampleEntry{TenantID: "100001", Value: "ok"}))
		raw := capture.Raw()
		assert.Contains(t, raw, "api audit")
		assert.Contains(t, raw, "100001")
		assert.Contains(t, raw, `\"value\":\"ok\"`)
		assert.NotContains(t, raw, "[123 34")
	})
}

func TestTruncateRunes(t *testing.T) {
	assert.Equal(t, "", TruncateRunes("hello", 0))
	assert.Equal(t, "", TruncateRunes("hello", -5))
	assert.Equal(t, "", TruncateRunes("", 10))
	assert.Equal(t, "hello", TruncateRunes("hello", 5))
	assert.Equal(t, "hello", TruncateRunes("hello", 10))
	assert.Equal(t, "hel", TruncateRunes("hello", 3))

	// 多字节中文与 Emoji UTF-8 安全截断
	mixed := "你好🌍世界测试"
	assert.Equal(t, mixed, TruncateRunes(mixed, 7))
	assert.Equal(t, "你好🌍", TruncateRunes(mixed, 3))
	assert.True(t, utf8.ValidString(TruncateRunes(mixed, 3)))
	assert.Equal(t, "你", TruncateRunes(mixed, 1))
	assert.True(t, utf8.ValidString(TruncateRunes(mixed, 1)))
}
