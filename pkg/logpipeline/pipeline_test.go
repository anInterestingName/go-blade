package logpipeline

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	assert.Equal(t, float64(1), testutil.ToFloat64(collector.MQPublishTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.MQPublishResultOK)))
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
	assert.Equal(t, float64(1), testutil.ToFloat64(collector.MQPublishTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.MQPublishResultDropped)))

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
	dropped := int64(testutil.ToFloat64(collector2.MQPublishTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.MQPublishResultDropped)))
	okMetric := int64(testutil.ToFloat64(collector2.MQPublishTotal.WithLabelValues("service-gateway", "blade.log.error", metrics.MQPublishResultOK)))
	assert.Equal(t, total, okMetric+dropped)
	assert.Equal(t, okMetric, ok2.Load())
	assert.Equal(t, dropped, int64(len(fb2.snapshot())))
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
		assert.Equal(t, float64(2), testutil.ToFloat64(collector.MQPublishTotal.WithLabelValues("service-gateway", "blade.audit.api", metrics.MQPublishResultFallback)))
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
