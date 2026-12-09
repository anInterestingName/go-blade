// Package logpipeline 提供审计日志与系统异常日志共用的泛型内存、消息队列、结构化日志与多路复合记录管线。
package logpipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	oteltrace "go.opentelemetry.io/otel/trace"
)

const (
	defaultCapacityFallback    = 500
	defaultAsyncBufferSize     = 1024
	defaultAsyncWorkers        = 2
	defaultAsyncPublishTimeout = 2 * time.Second
)

var (
	errAsyncRecorderClosed    = errors.New("async mq recorder is closed")
	errAsyncRecorderQueueFull = errors.New("async mq recorder buffer is full")
	pipelineLogger            = logger.Component("logpipeline")
)

// TruncateRunes 按 Unicode rune（字符）数量安全截断字符串，避免切断多字节 UTF-8 字符。
// maxRunes <= 0 时返回空串；当字符串 rune 数不超过 maxRunes 时原样返回。
func TruncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || s == "" {
		return ""
	}
	if len(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

// Recorder 定义泛型日志记录器契约接口。
type Recorder[T any] interface {
	// Record 写入单条日志记录。
	Record(ctx context.Context, entry T) error
}

// MemoryRecorder 并发安全的泛型内存环形缓冲记录器。
type MemoryRecorder[T any] struct {
	mu         sync.RWMutex
	maxEntries int
	entries    []T
	head       int
	prepare    func(*T)
}

// NewMemoryRecorder 创建指定容量上限的泛型内存记录器。
func NewMemoryRecorder[T any](defaultMax int, prepare func(*T), maxEntries ...int) *MemoryRecorder[T] {
	limit := defaultMax
	if limit <= 0 {
		limit = defaultCapacityFallback
	}
	if len(maxEntries) > 0 && maxEntries[0] > 0 {
		limit = maxEntries[0]
	}
	initCap := limit
	if initCap > 32 {
		initCap = 32
	}
	return &MemoryRecorder[T]{
		maxEntries: limit,
		entries:    make([]T, 0, initCap),
		prepare:    prepare,
	}
}

// Record 将条目写入并发安全的 O(1) 环形缓冲（超出上限时覆盖最旧记录）。
func (m *MemoryRecorder[T]) Record(_ context.Context, entry T) error {
	if m == nil {
		return nil
	}
	if m.prepare != nil {
		m.prepare(&entry)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.entries) >= m.maxEntries {
		m.entries[m.head] = entry
		m.head = (m.head + 1) % m.maxEntries
		return nil
	}
	m.entries = append(m.entries, entry)
	return nil
}

// Entries 按从最旧到最新的时间顺序返回当前已记录条目的副本切片（并发安全）。
func (m *MemoryRecorder[T]) Entries() []T {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := len(m.entries)
	out := make([]T, n)
	if n == 0 {
		return out
	}
	if m.head == 0 {
		copy(out, m.entries)
		return out
	}
	tail := copy(out, m.entries[m.head:])
	copy(out[tail:], m.entries[:m.head])
	return out
}

// MQRecorder 将日志条目通过 pkg/mq 异步投递至消息队列的泛型记录器。
type MQRecorder[T any] struct {
	broker  mq.Broker
	topic   string
	prepare func(*T) string
}

// NewMQRecorder 构造基于 pkg/mq.Broker 的泛型异步队列记录器。
func NewMQRecorder[T any](broker mq.Broker, defaultTopic string, prepare func(*T) string, topic ...string) *MQRecorder[T] {
	if broker == nil {
		broker = mq.DefaultBroker()
	}
	t := strings.TrimSpace(defaultTopic)
	if len(topic) > 0 && strings.TrimSpace(topic[0]) != "" {
		t = strings.TrimSpace(topic[0])
	}
	return &MQRecorder[T]{
		broker:  broker,
		topic:   t,
		prepare: prepare,
	}
}

// Record 执行可选预处理并将条目投递至配置的 MQ 主题。
func (r *MQRecorder[T]) Record(ctx context.Context, entry T) error {
	if r == nil || r.broker == nil {
		return nil
	}
	var partitionKey string
	if r.prepare != nil {
		partitionKey = r.prepare(&entry)
	}
	return r.broker.Publish(ctx, r.topic, entry, mq.WithKey(partitionKey))
}

// AsyncMQOptions 定义有界异步消息队列日志记录器的运行配置参数。
type AsyncMQOptions[T any] struct {
	// BufferSize 有界异步缓冲通道容量（默认 1024）。
	BufferSize int
	// Workers 后台异步消费并投递至消息队列的并发协程数（默认 2）。
	Workers int
	// PublishTimeout 单次向消息队列 Broker 发布消息的超时预算（默认 2 秒）。
	PublishTimeout time.Duration
	// Fallback 队列满、记录器已关闭或后台发布超时/失败时的降级记录器（如脱敏本地 LogRecorder）。
	Fallback Recorder[T]
	// ServiceName 用于上报 blade_logpipeline_events_total 指标的低基数服务名标签。
	ServiceName string
	// Metrics 可选 Prometheus 指标收集器（默认使用 metrics.DefaultCollector()）。
	Metrics *metrics.Collector
}

type asyncContextSnapshot struct {
	tenantID    string
	hasTenant   bool
	traceID     string
	spanContext oteltrace.SpanContext
}

func captureAsyncContext(ctx context.Context) asyncContextSnapshot {
	if ctx == nil {
		return asyncContextSnapshot{}
	}
	tenantID, hasTenant := tenant.ExplicitFromTenant(ctx)
	return asyncContextSnapshot{
		tenantID:    tenantID,
		hasTenant:   hasTenant,
		traceID:     trace.TraceIDFromContext(ctx),
		spanContext: oteltrace.SpanContextFromContext(ctx),
	}
}

func (s asyncContextSnapshot) detach(base context.Context) context.Context {
	if base == nil {
		base = context.Background()
	}
	detached := base
	if s.hasTenant {
		detached = tenant.WithTenant(detached, s.tenantID)
	}
	if s.traceID != "" {
		detached = trace.WithTraceID(detached, s.traceID)
	}
	if s.spanContext.IsValid() {
		detached = oteltrace.ContextWithSpanContext(detached, s.spanContext)
	}
	return detached
}

type asyncMQItem[T any] struct {
	entry        T
	partitionKey string
	ctxSnap      asyncContextSnapshot
}

// AsyncMQRecorder 基于有界通道与后台协程池将日志条目异步投递至 pkg/mq 的泛型记录器。
// 入队操作非阻塞，当缓冲满、记录器已关闭或后台投递失败时自动降级到 Fallback 并上报 blade_logpipeline_events_total 指标。
type AsyncMQRecorder[T any] struct {
	broker         mq.Broker
	topic          string
	prepare        func(*T) string
	fallback       Recorder[T]
	publishTimeout time.Duration
	serviceName    string
	metrics        *metrics.Collector

	mu     sync.RWMutex
	closed bool
	ch     chan asyncMQItem[T]
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
}

// NewAsyncMQRecorder 构造基于有界异步缓冲与 pkg/mq.Broker 的泛型日志记录器。
// 若传入的 broker 为 nil，则默认使用 mq.DefaultBroker()；支持通过 opts 配置缓冲容量、协程数、发布超时、降级记录器与监控指标。
func NewAsyncMQRecorder[T any](broker mq.Broker, defaultTopic string, prepare func(*T) string, opts ...AsyncMQOptions[T]) *AsyncMQRecorder[T] {
	if broker == nil {
		broker = mq.DefaultBroker()
	}
	var cfg AsyncMQOptions[T]
	for _, opt := range opts {
		if opt.BufferSize > 0 {
			cfg.BufferSize = opt.BufferSize
		}
		if opt.Workers > 0 {
			cfg.Workers = opt.Workers
		}
		if opt.PublishTimeout > 0 {
			cfg.PublishTimeout = opt.PublishTimeout
		}
		if opt.Fallback != nil {
			cfg.Fallback = opt.Fallback
		}
		if strings.TrimSpace(opt.ServiceName) != "" {
			cfg.ServiceName = strings.TrimSpace(opt.ServiceName)
		}
		if opt.Metrics != nil {
			cfg.Metrics = opt.Metrics
		}
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = defaultAsyncBufferSize
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaultAsyncWorkers
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = defaultAsyncPublishTimeout
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.DefaultCollector()
	}

	baseCtx, cancel := context.WithCancel(context.Background())
	r := &AsyncMQRecorder[T]{
		broker:         broker,
		topic:          strings.TrimSpace(defaultTopic),
		prepare:        prepare,
		fallback:       cfg.Fallback,
		publishTimeout: cfg.PublishTimeout,
		serviceName:    cfg.ServiceName,
		metrics:        cfg.Metrics,
		ch:             make(chan asyncMQItem[T], cfg.BufferSize),
		done:           make(chan struct{}),
		ctx:            baseCtx,
		cancel:         cancel,
	}

	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go r.worker(&wg)
	}
	go func() {
		wg.Wait()
		close(r.done)
	}()
	return r
}

// Record 提取脱离请求取消生命周期的租户与链路快照并执行非阻塞入队。
// 当队列已满或记录器已关闭时，立即触发 Fallback 降级记录并上报 dropped 指标。
func (r *AsyncMQRecorder[T]) Record(ctx context.Context, entry T) error {
	if r == nil {
		return nil
	}
	var partitionKey string
	if r.prepare != nil {
		partitionKey = r.prepare(&entry)
	}
	snap := captureAsyncContext(ctx)

	r.mu.RLock()
	if r.closed || r.broker == nil {
		r.mu.RUnlock()
		r.recordMetric(metrics.LogPipelineResultDropped)
		return r.runFallback(snap.detach(context.Background()), entry, errAsyncRecorderClosed)
	}
	select {
	case r.ch <- asyncMQItem[T]{entry: entry, partitionKey: partitionKey, ctxSnap: snap}:
		r.mu.RUnlock()
		r.recordMetric(metrics.LogPipelineResultQueued)
		return nil
	default:
		r.mu.RUnlock()
		r.recordMetric(metrics.LogPipelineResultDropped)
		return r.runFallback(snap.detach(context.Background()), entry, errAsyncRecorderQueueFull)
	}
}

// Close 幂等关闭入队通道并在 ctx 超时预算内排空已缓冲条目；超时后取消在途发布并返回 ctx.Err()。
func (r *AsyncMQRecorder[T]) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.Lock()
	if !r.closed {
		r.closed = true
		close(r.ch)
	}
	r.mu.Unlock()

	select {
	case <-r.done:
		r.cancel()
		return nil
	default:
	}

	select {
	case <-r.done:
		r.cancel()
		return nil
	case <-ctx.Done():
		r.cancel()
		return ctx.Err()
	}
}

func (r *AsyncMQRecorder[T]) worker(wg *sync.WaitGroup) {
	defer wg.Done()
	for item := range r.ch {
		itemCtx := item.ctxSnap.detach(r.ctx)
		pubCtx, cancel := context.WithTimeout(itemCtx, r.publishTimeout)
		err := r.broker.Publish(pubCtx, r.topic, item.entry, mq.WithKey(item.partitionKey))
		cancel()
		if err == nil {
			r.recordMetric(metrics.LogPipelineResultOK)
			continue
		}

		fallbackCtx := item.ctxSnap.detach(context.Background())
		pipelineLogger.Error(fallbackCtx, "async mq publish failed",
			logger.Event("logpipeline.publish.failed"),
			logger.String("topic", r.topic),
			logger.String("pipeline_service", r.serviceName),
			logger.Err(err),
		)
		if r.fallback != nil {
			r.recordMetric(metrics.LogPipelineResultFallback)
			if fbErr := r.fallback.Record(fallbackCtx, item.entry); fbErr != nil {
				pipelineLogger.Error(fallbackCtx, "async mq fallback record failed",
					logger.Event("logpipeline.fallback.failed"),
					logger.String("topic", r.topic),
					logger.String("pipeline_service", r.serviceName),
					logger.Err(fbErr),
				)
			}
			continue
		}
		r.recordMetric(metrics.LogPipelineResultError)
	}
}

func (r *AsyncMQRecorder[T]) runFallback(ctx context.Context, entry T, cause error) error {
	if r.fallback != nil {
		return r.fallback.Record(ctx, entry)
	}
	return cause
}

func (r *AsyncMQRecorder[T]) recordMetric(result string) {
	if r.metrics != nil {
		r.metrics.RecordLogPipelineEvent(r.serviceName, r.topic, result)
	}
}

type jsonRawLogValue json.RawMessage

func (v jsonRawLogValue) MarshalJSON() ([]byte, error) {
	return json.RawMessage(v), nil
}

func (v jsonRawLogValue) String() string {
	return string(v)
}

// LogRecorder 将日志条目序列化后直接写入结构化 pkg/logger 的泛型本地记录器。
type LogRecorder[T any] struct {
	message    string
	fieldKey   string
	errorLevel bool
	sanitize   func(*T)
}

// NewLogRecorder 创建无需消息队列的泛型本地结构化信息日志记录器。
func NewLogRecorder[T any](message, fieldKey string, sanitize func(*T)) *LogRecorder[T] {
	return newLogRecorder(message, fieldKey, false, sanitize)
}

// NewErrorLogRecorder 创建无需消息队列的泛型本地结构化异常日志记录器（使用 ERROR 级别输出）。
func NewErrorLogRecorder[T any](message, fieldKey string, sanitize func(*T)) *LogRecorder[T] {
	return newLogRecorder(message, fieldKey, true, sanitize)
}

func newLogRecorder[T any](message, fieldKey string, errorLevel bool, sanitize func(*T)) *LogRecorder[T] {
	if strings.TrimSpace(message) == "" {
		message = "structured log"
	}
	if strings.TrimSpace(fieldKey) == "" {
		fieldKey = "entry"
	}
	return &LogRecorder[T]{
		message:    message,
		fieldKey:   fieldKey,
		errorLevel: errorLevel,
		sanitize:   sanitize,
	}
}

// Record 执行可选脱敏并将条目同步输出到 pkg/logger。
func (r *LogRecorder[T]) Record(ctx context.Context, entry T) error {
	if r == nil {
		return nil
	}
	if r.sanitize != nil {
		r.sanitize(&entry)
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	eventName := "logpipeline." + strings.TrimSpace(r.fieldKey)
	attr := logger.Any(r.fieldKey, jsonRawLogValue(raw))
	if r.errorLevel {
		pipelineLogger.Error(ctx, r.message, logger.Event(eventName), attr)
		return nil
	}
	pipelineLogger.Info(ctx, r.message, logger.Event(eventName), attr)
	return nil
}

// MultiRecorder 组合多个泛型 Recorder 并依次写入。
type MultiRecorder[T any] struct {
	recorders []Recorder[T]
}

// NewMultiRecorder 构造多路复合日志记录器（自动过滤 nil）。
func NewMultiRecorder[T any](recorders ...Recorder[T]) *MultiRecorder[T] {
	valid := make([]Recorder[T], 0, len(recorders))
	for _, rec := range recorders {
		if rec != nil {
			valid = append(valid, rec)
		}
	}
	return &MultiRecorder[T]{recorders: valid}
}

// Record 依次向内部所有 Recorder 写入条目，并保留首个非空错误。
func (m *MultiRecorder[T]) Record(ctx context.Context, entry T) error {
	if m == nil {
		return nil
	}
	var firstErr error
	for _, rec := range m.recorders {
		if err := rec.Record(ctx, entry); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
