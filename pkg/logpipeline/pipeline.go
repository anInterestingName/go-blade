// Package logpipeline 提供审计日志与系统异常日志共用的泛型内存、消息队列、结构化日志与多路复合记录管线。
package logpipeline

import (
	"context"
	"encoding/json"
	"strings"
	"sync"

	"github.com/go-blade/pkg/mq"
	"github.com/zeromicro/go-zero/core/logx"
)

const defaultCapacityFallback = 500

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
	return &MemoryRecorder[T]{
		maxEntries: limit,
		entries:    make([]T, 0, 32),
		prepare:    prepare,
	}
}

// Record 将条目追加至并发安全的内存切片（超出上限时淘汰最旧记录）。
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
		copy(m.entries, m.entries[1:])
		m.entries[len(m.entries)-1] = entry
		return nil
	}
	m.entries = append(m.entries, entry)
	return nil
}

// Entries 返回当前已记录的所有条目副本切片（并发安全）。
func (m *MemoryRecorder[T]) Entries() []T {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]T, len(m.entries))
	copy(out, m.entries)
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

// LogRecorder 将日志条目序列化后直接写入结构化 logx 的泛型本地记录器。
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

// NewErrorLogRecorder 创建无需消息队列的泛型本地结构化异常日志记录器（使用 Errorw 输出）。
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

// Record 执行可选脱敏并将条目同步输出到 logx。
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
	field := logx.Field(r.fieldKey, json.RawMessage(raw))
	if r.errorLevel {
		logx.WithContext(ctx).Errorw(r.message, field)
		return nil
	}
	logx.WithContext(ctx).Infow(r.message, field)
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
