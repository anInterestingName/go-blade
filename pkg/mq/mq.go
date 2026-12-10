// Package mq 提供可插拔、多驱动自适应（内置 Redis Streams + Memory 双模，支持通过 RegisterDriver 扩展外部驱动）的分布式消息队列底座。
// 原生支持多租户上下文 (TenantID) 与 OpenTelemetry W3C TraceContext (traceparent) 自动注入与跨进程还原、
// 集群竞争消费 (Queue/Group) 与全实例广播消费 (Broadcast)、消费端 Panic 隔离恢复、指数退避重试与死信队列 (<topic>.dlq) 转发、
// 分布式延迟消息投递 (WithDelay) 以及 GORM 本地事务发件箱 (Transactional Outbox)。
package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	oteltrace "go.opentelemetry.io/otel/trace"
)

const (
	// DriverAuto 双模自适应驱动：当全局或配置的 Redis 可用时使用 Redis Streams，否则自动回退至进程内 Memory 驱动。
	DriverAuto = "auto"
	// DriverMemory 进程内内存队列驱动（适用于单机开发与无外部依赖单元测试）。
	DriverMemory = "memory"
	// DriverRedis 基于 Redis Streams (XADD / XREADGROUP / XACK) 的持久化流消息队列驱动。
	DriverRedis = "redis"
	// DriverKafka Apache Kafka 驱动标识（需通过 RegisterDriver 显式注册真实驱动后方可使用）。
	DriverKafka = "kafka"

	// DefaultGroup 未显式指定消费组名称时的默认集群消费组标识。
	DefaultGroup = "blade-default-group"
	// DLQTopicSuffix 消费重试耗尽后自动转发的死信队列主题后缀。
	DLQTopicSuffix = ".dlq"

	// HeaderMessageID 消息头中存储全局唯一雪花 ID 的键名。
	HeaderMessageID = "x-blade-msg-id"
	// HeaderTenantID 消息头中存储多租户编号的键名。
	HeaderTenantID = "x-blade-tenant-id"
	// HeaderTraceID 消息头中存储链路追踪 TraceID 的键名。
	HeaderTraceID = "x-blade-trace-id"
	// HeaderOccurredAt 消息头中存储消息产生时间戳 (RFC3339Nano) 的键名。
	HeaderOccurredAt = "x-blade-occurred-at"
	// HeaderOriginalTopic 死信消息头中记录原始主题名称的键名。
	HeaderOriginalTopic = "x-blade-original-topic"
	// HeaderDeadReason 死信消息头中记录最终消费失败原因的键名。
	HeaderDeadReason = "x-blade-dead-reason"
	// HeaderRetryCount 死信消息头中记录已执行的重试次数的键名。
	HeaderRetryCount = "x-blade-retry-count"
)

var (
	// ErrDisabled 表示消息队列已被配置显式关闭。
	ErrDisabled = errors.New("mq is disabled")
	// ErrBrokerClosed 表示消息队列 Broker 已关闭，拒绝继续发布或订阅。
	ErrBrokerClosed = errors.New("mq broker is closed")
	// ErrEmptyTopic 表示消息主题名称不能为空。
	ErrEmptyTopic = errors.New("mq topic must not be empty")
	// ErrNilHandler 表示消息订阅处理函数不能为空。
	ErrNilHandler = errors.New("mq subscription handler must not be nil")
	// ErrUnsupportedDriver 表示请求的消息队列驱动类型尚未注册。
	ErrUnsupportedDriver = errors.New("unsupported mq driver")
)

// Message 定义在消息队列中传输的标准消息载体（Envelope）。
type Message struct {
	// ID 消息全局唯一标识（默认使用雪花算法生成）
	ID string `json:"id"`
	// Topic 目标消息主题名称（如 "blade.audit.api"）
	Topic string `json:"topic"`
	// Key 业务路由/分区键（用于 Kafka 等按 Key 哈希保证同分区顺序消费）
	Key string `json:"key,omitempty"`
	// Payload 消息载荷原始字节流（JSON 或 Protobuf 编码字节）
	Payload []byte `json:"payload"`
	// Headers 跨进程传递的扩展元数据键值对
	Headers map[string]string `json:"headers,omitempty"`
	// TenantID 消息发布时的租户编号
	TenantID string `json:"tenant_id"`
	// TraceID 消息发布时的分布式链路追踪 ID
	TraceID string `json:"trace_id"`
	// OccurredAt 消息产生时间
	OccurredAt time.Time `json:"occurred_at"`
}

// DecodeJSON 将 Message.Payload 反序列化到目标结构体指针 target 中。
func (m Message) DecodeJSON(target any) error {
	if len(m.Payload) == 0 {
		return errors.New("mq message payload is empty")
	}
	return json.Unmarshal(m.Payload, target)
}

// HandlerFunc 定义消息队列消费者的业务处理函数签名。
// 当返回 nil 时表示消费成功并自动提交 ACK/Offset；当返回非 nil 错误或发生 Panic 时触发重试或死信转发。
type HandlerFunc func(ctx context.Context, msg Message) error

// BatchHandlerFunc 定义批量消息消费者的处理函数签名。
// 返回切片长度应与 msgs 对齐：errs[i] == nil 表示第 i 条消息消费成功并允许 ACK，非 nil 表示失败需重试或转发死信。
type BatchHandlerFunc func(ctx context.Context, msgs []Message) []error

// PublishOptions 定义发布单条消息时的可选策略参数。
type PublishOptions struct {
	// Key 消息分区路由键
	Key string
	// Headers 附加的自定义消息头
	Headers map[string]string
	// Delay 延迟投递时长（大于 0 时通过延迟调度器到期后投递至目标 Topic）
	Delay time.Duration

	messageID  string
	occurredAt time.Time
}

// PublishOption 定义发布消息的函数式配置项。
type PublishOption func(*PublishOptions)

// WithKey 设置消息的分区路由 Key（确保相同 Key 的消息路由至同一分区）。
func WithKey(key string) PublishOption {
	return func(o *PublishOptions) {
		o.Key = strings.TrimSpace(key)
	}
}

// WithHeaders 为发布的消息附加自定义键值对 Headers。
func WithHeaders(headers map[string]string) PublishOption {
	return func(o *PublishOptions) {
		if len(headers) == 0 {
			return
		}
		if o.Headers == nil {
			o.Headers = make(map[string]string, len(headers))
		}
		for k, v := range headers {
			o.Headers[k] = v
		}
	}
}

// WithDelay 设置消息的延迟投递时间（如 30*time.Second）。
// 当 duration > 0 时，消息将先进入分布式延迟队列，到期后自动投递至目标 Topic。
func WithDelay(duration time.Duration) PublishOption {
	return func(o *PublishOptions) {
		if duration > 0 {
			o.Delay = duration
		}
	}
}

// SubscribeOptions 定义订阅主题时的消费者组、广播模式与重试死信策略。
type SubscribeOptions struct {
	// Group 消费者组名称（默认 "blade-default-group"）
	Group string
	// Broadcast 是否启用全实例广播模式（启用后每个运行实例都会接收全量消息副本；
	// Memory 驱动通过独立消费组扇出，Redis Streams 驱动通过无消费组 XREAD 游标读取）。
	Broadcast bool
	// MaxRetries 消费返回错误或 Panic 时的最大重试次数（默认 3 次，0 表示不重试）
	MaxRetries int
	// RetryBackoff 首次重试的基础退避等待时间（默认 50ms，按指数退避递增）
	RetryBackoff time.Duration
	// DisableDLQ 消费重试耗尽后是否禁用死信队列 (<topic>.dlq) 自动转发
	DisableDLQ bool
	// BatchSize 批量消费每次拉取的最大消息条数（仅 BatchBroker.SubscribeBatch 生效，<=0 默认 100，上限 500）
	BatchSize int

	serviceName string
	consumeMode string
	collector   *metrics.Collector
}

// SubscribeOption 定义订阅消息的函数式配置项。
type SubscribeOption func(*SubscribeOptions)

// WithGroup 指定集群竞争消费的消费者组名称（同一消费组内的多个实例负载均衡分担消费）。
func WithGroup(group string) SubscribeOption {
	return func(o *SubscribeOptions) {
		if g := strings.TrimSpace(group); g != "" {
			o.Group = g
		}
	}
}

// WithBroadcast 启用全实例广播消费模式。
// 适用于多副本网关权限缓存失效等需要将同一事件通知到每一个运行实例的场景。
func WithBroadcast() SubscribeOption {
	return func(o *SubscribeOptions) {
		o.Broadcast = true
	}
}

// WithMaxRetries 设置单条消息消费失败时的最大重试次数（超过后若未禁用 DLQ 则自动转入 <topic>.dlq）。
func WithMaxRetries(maxRetries int) SubscribeOption {
	return func(o *SubscribeOptions) {
		if maxRetries >= 0 {
			o.MaxRetries = maxRetries
		}
	}
}

// WithRetryBackoff 设置消费失败重试的基础退避间隔。
func WithRetryBackoff(backoff time.Duration) SubscribeOption {
	return func(o *SubscribeOptions) {
		if backoff > 0 {
			o.RetryBackoff = backoff
		}
	}
}

// WithDisableDLQ 设置重试耗尽后是否禁用自动转发至死信队列 (<topic>.dlq)。
func WithDisableDLQ(disable bool) SubscribeOption {
	return func(o *SubscribeOptions) {
		o.DisableDLQ = disable
	}
}

// WithBatchSize 设置 BatchBroker.SubscribeBatch 单次拉取并交付处理的最大消息条数（上限 500）。
func WithBatchSize(batchSize int) SubscribeOption {
	return func(o *SubscribeOptions) {
		if batchSize > 0 {
			o.BatchSize = batchSize
		}
	}
}

// BatchBroker 是可选的批量消费扩展接口，支持一次拉取并提交整批消息处理与批量 ACK。
type BatchBroker interface {
	Broker
	// SubscribeBatch 注册集群竞争批量消费者（不支持 WithBroadcast）。
	SubscribeBatch(topic string, handler BatchHandlerFunc, opts ...SubscribeOption) error
}

// Broker 定义统一的可插拔消息队列核心接口契约。
type Broker interface {
	// Publish 向指定主题发布一条消息（payload 支持 []byte、string 或任意可 JSON 序列化的结构体）。
	Publish(ctx context.Context, topic string, payload any, opts ...PublishOption) error
	// Subscribe 订阅指定主题的消息，支持集群消费组模式与全实例广播模式。
	Subscribe(topic string, handler HandlerFunc, opts ...SubscribeOption) error
	// Close 优雅关闭消息队列 Broker，停止接收新消息并排空在途消费任务。
	Close(ctx context.Context) error
}

// Config 定义多驱动消息队列的统一配置结构体（兼容 YAML/JSON 反序列化）。
type Config struct {
	// Enabled 是否启用消息队列；未指定时保持旧配置的驱动行为，false 时不创建任何 Broker 或后台任务。
	Enabled *bool `json:"enabled,optional"`
	// Driver 驱动类型：内置 "auto"（默认，Redis Streams + Memory 双模）、"memory"、"redis"；其他驱动（如 "kafka"）需先通过 RegisterDriver 注册。
	Driver string `json:"driver,optional"`
	// ServiceName 当前服务名称，用于生成默认消费组与广播实例标识
	ServiceName string `json:"serviceName,optional"`
	// Workers 内存或流消费并发 Worker 数量（默认 4）
	Workers int `json:"workers,optional"`
	// BufferSize 内存缓冲队列容量（默认 1024）
	BufferSize int `json:"bufferSize,optional"`
	// StreamMaxLen Redis Streams 单个流的最大近似保留长度（默认 50000）
	StreamMaxLen int64 `json:"streamMaxLen,optional"`
	// BlockTimeout 流拉取单次阻塞轮询时间（默认 1s）
	BlockTimeout time.Duration `json:"blockTimeout,optional"`
	// DelayPollInterval 分布式延迟队列到期扫描周期（默认 500ms）
	DelayPollInterval time.Duration `json:"delayPollInterval,optional"`
	// PendingIdleTimeout Queue 模式下 PEL 消息空闲多久后允许被其他健康消费者认领（默认 30s）
	PendingIdleTimeout time.Duration `json:"pendingIdleTimeout,optional"`
	// ReclaimInterval Queue 模式下周期扫描回收超时 PEL 消息的间隔（默认 5s）
	ReclaimInterval time.Duration `json:"reclaimInterval,optional"`
	// ReclaimBatchSize Queue 模式下单次 XAutoClaim 认领的最大消息条数（默认 16）
	ReclaimBatchSize int `json:"reclaimBatchSize,optional"`
	// MaxDeliveries 单条消息在 PEL 中的最大投递次数上限（<= 0 时按 MaxRetries+3 自动推导，防止毒丸消息无限重领）
	MaxDeliveries int `json:"maxDeliveries,optional"`
	// Kafka 外部 Kafka 驱动配置（保留用于配置解析与扩展驱动读取）
	Kafka KafkaConfig `json:"kafka,optional"`
	// Metrics 可选的 Prometheus 指标采集器；为 nil 时默认使用 metrics.DefaultCollector()
	Metrics *metrics.Collector `json:"-"`
}

// KafkaConfig 定义外部 Kafka 消息队列驱动的连接与策略配置边界。
type KafkaConfig struct {
	// Brokers Kafka 集群 Broker 地址列表（默认 ["127.0.0.1:9092"]）
	Brokers []string `json:"brokers,optional"`
	// ClientID 客户端应用标识（默认沿用 ServiceName）
	ClientID string `json:"clientId,optional"`
	// Partitions 默认逻辑分区数（默认 3）
	Partitions int `json:"partitions,optional"`
	// AutoCreateTopic 是否允许发布/订阅时自动初始化主题（默认 true）
	AutoCreateTopic *bool `json:"autoCreateTopic,optional"`
	// BatchTimeout 批量写入刷盘超时时间（默认 10ms）
	BatchTimeout time.Duration `json:"batchTimeout,optional"`
}

func (kc *KafkaConfig) applyDefaults(serviceName string) {
	if len(kc.Brokers) == 0 {
		kc.Brokers = []string{"127.0.0.1:9092"}
	}
	if strings.TrimSpace(kc.ClientID) == "" {
		if strings.TrimSpace(serviceName) != "" {
			kc.ClientID = serviceName
		} else {
			kc.ClientID = "go-blade-kafka"
		}
	}
	if kc.Partitions <= 0 {
		kc.Partitions = 3
	}
	if kc.AutoCreateTopic == nil {
		autoCreate := true
		kc.AutoCreateTopic = &autoCreate
	}
	if kc.BatchTimeout <= 0 {
		kc.BatchTimeout = 10 * time.Millisecond
	}
}

// IsEnabled 返回是否启用消息队列，未指定开关时兼容已有配置。
func (c Config) IsEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// applyDefaults 补全 Config 的零值默认参数。
func (c *Config) applyDefaults() {
	c.Driver = strings.ToLower(strings.TrimSpace(c.Driver))
	if c.Driver == "" {
		c.Driver = DriverAuto
	}
	if strings.TrimSpace(c.ServiceName) == "" {
		c.ServiceName = "go-blade"
	}
	if c.Workers <= 0 {
		c.Workers = 4
	}
	if c.BufferSize <= 0 {
		c.BufferSize = 1024
	}
	if c.StreamMaxLen <= 0 {
		c.StreamMaxLen = 50000
	}
	if c.BlockTimeout <= 0 {
		c.BlockTimeout = time.Second
	}
	if c.DelayPollInterval <= 0 {
		c.DelayPollInterval = 500 * time.Millisecond
	}
	if c.PendingIdleTimeout <= 0 {
		c.PendingIdleTimeout = 30 * time.Second
	}
	if c.ReclaimInterval <= 0 {
		c.ReclaimInterval = 5 * time.Second
	}
	if c.ReclaimBatchSize <= 0 {
		c.ReclaimBatchSize = 16
	}
	c.Kafka.applyDefaults(c.ServiceName)
}

// DriverFactory 定义创建具体消息队列 Broker 驱动实例的工厂函数签名。
type DriverFactory func(cfg Config) (Broker, error)

var (
	driverMu        sync.RWMutex
	driverFactories = make(map[string]DriverFactory)

	defaultBrokerMu sync.Mutex
	defaultBroker   Broker
)

// RegisterDriver 注册一个自定义消息队列驱动工厂（用于扩展如 kafka、rocketmq、nats 等驱动）。
func RegisterDriver(name string, factory DriverFactory) {
	clean := strings.ToLower(strings.TrimSpace(name))
	if clean == "" || factory == nil {
		return
	}
	driverMu.Lock()
	defer driverMu.Unlock()
	driverFactories[clean] = factory
}

// NewBroker 根据给定的 Config 创建并初始化对应的消息队列 Broker 实例。
// 默认内置 "auto"（Redis Streams + Memory 双模）、"memory" 与 "redis"；未注册驱动返回 ErrUnsupportedDriver。
func NewBroker(cfg Config) (Broker, error) {
	if !cfg.IsEnabled() {
		return nil, ErrDisabled
	}
	cfg.applyDefaults()

	driverMu.RLock()
	factory, exists := driverFactories[cfg.Driver]
	driverMu.RUnlock()
	if !exists {
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedDriver, cfg.Driver)
	}
	return factory(cfg)
}

// NewOptionalBroker 按配置装配可选消息队列；关闭时返回 nil 且不调用驱动工厂，启用时优先使用注入的 Broker。
// 初始化错误直接返回，由启动入口决定如何处理，不隐式切换驱动。
func NewOptionalBroker(cfg Config, customBroker ...Broker) (Broker, error) {
	if !cfg.IsEnabled() {
		return nil, nil
	}
	if len(customBroker) > 0 && customBroker[0] != nil {
		return customBroker[0], nil
	}
	return NewBroker(cfg)
}

// DefaultBroker 获取全局默认的双模自适应消息队列 Broker 单例。
func DefaultBroker() Broker {
	defaultBrokerMu.Lock()
	defer defaultBrokerMu.Unlock()
	if defaultBroker == nil {
		b, err := NewBroker(Config{Driver: DriverAuto})
		if err != nil {
			b = NewMemoryBroker(Config{Driver: DriverMemory})
		}
		defaultBroker = b
	}
	return defaultBroker
}

// SetDefaultBroker 替换全局默认的 Broker 实例（便于在服务启动或单元测试中注入特定 Broker）。
func SetDefaultBroker(b Broker) {
	defaultBrokerMu.Lock()
	defer defaultBrokerMu.Unlock()
	defaultBroker = b
}

// EncodePayload 将任意业务载荷编码为字节切片：
// - []byte 原样返回副本；
// - string 转为 []byte；
// - Message 提取其 Payload；
// - 其他类型统一执行 JSON 序列化。
func EncodePayload(payload any) ([]byte, error) {
	if payload == nil {
		return []byte("null"), nil
	}
	switch v := payload.(type) {
	case []byte:
		out := make([]byte, len(v))
		copy(out, v)
		return out, nil
	case string:
		return []byte(v), nil
	case Message:
		return v.Payload, nil
	case *Message:
		if v == nil {
			return nil, nil
		}
		return v.Payload, nil
	default:
		return json.Marshal(v)
	}
}

// BuildMessage 从上下文与发布选项构造标准 Message 信封，自动注入雪花 ID、TenantID、TraceID 与 W3C traceparent。
func BuildMessage(ctx context.Context, topic string, payload any, opts ...PublishOption) (Message, PublishOptions, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanTopic := strings.TrimSpace(topic)
	if cleanTopic == "" {
		return Message{}, PublishOptions{}, ErrEmptyTopic
	}

	var pubOpts PublishOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&pubOpts)
		}
	}

	rawBytes, err := EncodePayload(payload)
	if err != nil {
		return Message{}, pubOpts, fmt.Errorf("encode mq payload failed: %w", err)
	}

	headers := make(map[string]string, len(pubOpts.Headers)+6)
	for k, v := range pubOpts.Headers {
		headers[k] = v
	}

	// 注入 OpenTelemetry W3C TraceContext (traceparent, baggage)
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))

	tenantID := tenant.FromTenant(ctx)
	traceID := trace.TraceIDFromContext(ctx)
	msgID := pubOpts.messageID
	if msgID == "" {
		msgID = snowflake.GenIDString()
	}
	occurredAt := pubOpts.occurredAt
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}

	headers[HeaderMessageID] = msgID
	if tenantID != "" {
		headers[HeaderTenantID] = tenantID
	}
	if traceID != "" {
		headers[HeaderTraceID] = traceID
	}
	headers[HeaderOccurredAt] = occurredAt.Format(time.RFC3339Nano)

	msg := Message{
		ID:         msgID,
		Topic:      cleanTopic,
		Key:        pubOpts.Key,
		Payload:    rawBytes,
		Headers:    headers,
		TenantID:   tenantID,
		TraceID:    traceID,
		OccurredAt: occurredAt,
	}
	return msg, pubOpts, nil
}

// ExtractMessageContext 从收到的 Message 中提取并还原包含 TenantID、TraceID 与 OpenTelemetry SpanContext 的衍生 Context。
func ExtractMessageContext(baseCtx context.Context, msg Message) (context.Context, oteltrace.Span) {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx := baseCtx
	if len(msg.Headers) > 0 {
		ctx = otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(msg.Headers))
	}

	tenantID := strings.TrimSpace(msg.TenantID)
	if tenantID == "" && len(msg.Headers) > 0 {
		tenantID = strings.TrimSpace(msg.Headers[HeaderTenantID])
	}
	if tenantID != "" {
		ctx = tenant.WithTenant(ctx, tenantID)
	}

	traceID := strings.TrimSpace(msg.TraceID)
	if traceID == "" && len(msg.Headers) > 0 {
		traceID = strings.TrimSpace(msg.Headers[HeaderTraceID])
	}
	if traceID != "" {
		ctx = trace.WithTraceID(ctx, traceID)
		// 若 Header 未携带完整 traceparent 但存在 32 位合法 Hex TraceID，则构造远程 SpanContext
		if span := oteltrace.SpanFromContext(ctx); span == nil || !span.SpanContext().IsValid() {
			if len(traceID) == 32 {
				if tid, err := oteltrace.TraceIDFromHex(traceID); err == nil {
					sc := oteltrace.NewSpanContext(oteltrace.SpanContextConfig{
						TraceID:    tid,
						SpanID:     oteltrace.SpanID{1},
						TraceFlags: oteltrace.FlagsSampled,
						Remote:     true,
					})
					ctx = oteltrace.ContextWithSpanContext(ctx, sc)
				}
			}
		}
	}

	spanName := "mq.consume/" + msg.Topic
	ctx, span := otel.Tracer("go-blade-mq").Start(ctx, spanName, oteltrace.WithSpanKind(oteltrace.SpanKindConsumer))
	return ctx, span
}

// BuildSubscribeOptions 解析并补全 SubscribeOptions 的默认值。
// 当启用 Broadcast 模式时，自动在消费组名后追加唯一实例标识以确保每个订阅者拥有独立消费流。
func BuildSubscribeOptions(serviceName string, opts ...SubscribeOption) SubscribeOptions {
	cleanSvc := strings.TrimSpace(serviceName)
	subOpts := SubscribeOptions{
		Group:        DefaultGroup,
		MaxRetries:   3,
		RetryBackoff: 20 * time.Millisecond,
		serviceName:  cleanSvc,
	}
	if cleanSvc != "" && cleanSvc != "go-blade" {
		subOpts.Group = cleanSvc + "-group"
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&subOpts)
		}
	}
	if strings.TrimSpace(subOpts.Group) == "" {
		subOpts.Group = DefaultGroup
	}
	if subOpts.Broadcast {
		subOpts.Group = fmt.Sprintf("%s-broadcast-%s", subOpts.Group, snowflake.GenIDString())
	}
	return subOpts
}

type consumeOutcome uint8

const (
	// consumeOutcomeSuccess Handler 执行成功，允许安全 ACK。
	consumeOutcomeSuccess consumeOutcome = iota
	// consumeOutcomeDeadLettered 重试耗尽且已禁用 DLQ 或已成功转发至死信队列，允许安全 ACK。
	consumeOutcomeDeadLettered
	// consumeOutcomeAborted 因停机或上下文取消中断，严禁 ACK。
	consumeOutcomeAborted
	// consumeOutcomeDLQFailed 重试耗尽但死信转发失败，严禁 ACK。
	consumeOutcomeDLQFailed
)

func (o consumeOutcome) shouldAck() bool {
	return o == consumeOutcomeSuccess || o == consumeOutcomeDeadLettered
}

// ExecuteHandlerWithRetry 执行消费者 Handler，内置 Panic 捕获恢复、指数退避重试与死信队列 (<topic>.dlq) 自动转发。
func ExecuteHandlerWithRetry(ctx context.Context, broker Broker, msg Message, subOpts SubscribeOptions, handler HandlerFunc) error {
	_, err := executeHandlerWithOutcome(ctx, broker, msg, subOpts, handler)
	return err
}

func resolveCollector(c *metrics.Collector) *metrics.Collector {
	if c != nil {
		return c
	}
	return metrics.DefaultCollector()
}

func resolveConsumeMode(broker Broker, subOpts SubscribeOptions) string {
	if subOpts.consumeMode != "" {
		return subOpts.consumeMode
	}
	if subOpts.Broadcast {
		return metrics.MQConsumeModeBroadcast
	}
	if _, ok := broker.(*MemoryBroker); ok {
		return metrics.MQConsumeModeMemory
	}
	return metrics.MQConsumeModeQueue
}

func executeHandlerWithOutcome(ctx context.Context, broker Broker, msg Message, subOpts SubscribeOptions, handler HandlerFunc) (consumeOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	consumeStart := time.Now()
	collector := resolveCollector(subOpts.collector)
	serviceName := subOpts.serviceName
	mode := resolveConsumeMode(broker, subOpts)

	msgCtx, span := ExtractMessageContext(ctx, msg)
	defer span.End()

	if msg.TenantID == "" {
		msg.TenantID = tenant.FromTenant(msgCtx)
	}
	if msg.TraceID == "" {
		msg.TraceID = trace.TraceIDFromContext(msgCtx)
	}

	maxAttempts := subOpts.MaxRetries + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	backoff := subOpts.RetryBackoff
	if backoff <= 0 {
		backoff = 10 * time.Millisecond
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return consumeOutcomeAborted, ctx.Err()
		}
		if attempt > 0 {
			wait := backoff * time.Duration(1<<(attempt-1))
			if wait > time.Second {
				wait = time.Second
			}
			select {
			case <-time.After(wait):
			case <-msgCtx.Done():
				return consumeOutcomeAborted, msgCtx.Err()
			}
		}

		attemptStart := time.Now()
		var panicked bool
		lastErr, panicked = invokeConsumerSafely(msgCtx, msg, handler)
		if lastErr == nil {
			collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultOK, time.Since(attemptStart))
			return consumeOutcomeSuccess, nil
		}
		if ctx.Err() != nil {
			return consumeOutcomeAborted, lastErr
		}
		if panicked {
			collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultPanic, time.Since(attemptStart))
		} else if attempt < maxAttempts-1 {
			collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultRetry, time.Since(attemptStart))
		}
		logger.Component("mq.consumer").Error(msgCtx, "consume message failed",
			logger.Event("mq.consume.failed"),
			logger.String("topic", msg.Topic),
			logger.String("msg_id", msg.ID),
			logger.Int("attempt", attempt+1),
			logger.Int("max_attempts", maxAttempts),
			logger.Err(lastErr),
		)
	}

	// 若重试耗尽且未禁用 DLQ，且当前 Topic 本身不是死信队列，则自动转发至 <topic>.dlq
	if !subOpts.DisableDLQ && broker != nil && !strings.HasSuffix(msg.Topic, DLQTopicSuffix) {
		if pubErr := publishToDLQ(msgCtx, broker, msg, subOpts.MaxRetries, lastErr.Error()); pubErr != nil {
			if ctx.Err() != nil {
				return consumeOutcomeAborted, lastErr
			}
			return consumeOutcomeDLQFailed, lastErr
		}
		collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultDLQ, time.Since(consumeStart))
	}

	return consumeOutcomeDeadLettered, lastErr
}

func publishToDLQ(msgCtx context.Context, broker Broker, msg Message, retryCount int, reason string) error {
	if broker == nil || strings.HasSuffix(msg.Topic, DLQTopicSuffix) {
		return nil
	}
	dlqTopic := msg.Topic + DLQTopicSuffix
	dlqHeaders := make(map[string]string, len(msg.Headers)+3)
	for k, v := range msg.Headers {
		dlqHeaders[k] = v
	}
	dlqHeaders[HeaderOriginalTopic] = msg.Topic
	dlqHeaders[HeaderDeadReason] = reason
	dlqHeaders[HeaderRetryCount] = fmt.Sprintf("%d", retryCount)

	if pubErr := broker.Publish(msgCtx, dlqTopic, msg.Payload, WithKey(msg.Key), WithHeaders(dlqHeaders)); pubErr != nil {
		logger.Component("mq.dlq").Error(msgCtx, "forward message to DLQ failed",
			logger.Event("mq.dlq.publish.failed"),
			logger.String("msg_id", msg.ID),
			logger.String("dlq_topic", dlqTopic),
			logger.Err(pubErr),
		)
		return pubErr
	}
	return nil
}

func invokeConsumerSafely(ctx context.Context, msg Message, handler HandlerFunc) (err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			err = fmt.Errorf("consumer panic: %v", r)
		}
	}()
	return handler(ctx, msg), false
}

func resolveBatchSize(subOpts SubscribeOptions) int {
	if subOpts.BatchSize <= 0 {
		return 100
	}
	if subOpts.BatchSize > 500 {
		return 500
	}
	return subOpts.BatchSize
}

func invokeBatchConsumerSafely(ctx context.Context, msgs []Message, handler BatchHandlerFunc) (errs []error, panicked bool) {
	errs = make([]error, len(msgs))
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			pErr := fmt.Errorf("batch consumer panic: %v", r)
			for i := range errs {
				errs[i] = pErr
			}
		}
	}()
	got := handler(ctx, msgs)
	for i := range msgs {
		if i < len(got) {
			errs[i] = got[i]
		} else {
			errs[i] = errors.New("mq batch handler returned truncated errors")
		}
	}
	return errs, false
}

func executeBatchWithOutcome(ctx context.Context, broker Broker, msgs []Message, subOpts SubscribeOptions, handler BatchHandlerFunc) []consumeOutcome {
	outcomes := make([]consumeOutcome, len(msgs))
	if len(msgs) == 0 {
		return outcomes
	}
	if ctx == nil {
		ctx = context.Background()
	}

	collector := resolveCollector(subOpts.collector)
	serviceName := subOpts.serviceName
	mode := resolveConsumeMode(broker, subOpts)

	maxAttempts := subOpts.MaxRetries + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	backoff := subOpts.RetryBackoff
	if backoff <= 0 {
		backoff = 10 * time.Millisecond
	}

	pending := make([]int, len(msgs))
	for i := range msgs {
		pending[i] = i
		outcomes[i] = consumeOutcomeAborted
	}
	lastErrs := make([]error, len(msgs))
	consumeStart := time.Now()

	for attempt := 0; attempt < maxAttempts && len(pending) > 0; attempt++ {
		if ctx.Err() != nil {
			return outcomes
		}
		if attempt > 0 {
			wait := backoff * time.Duration(1<<(attempt-1))
			if wait > time.Second {
				wait = time.Second
			}
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return outcomes
			}
		}

		subset := make([]Message, len(pending))
		for k, origIdx := range pending {
			subset[k] = msgs[origIdx]
		}
		attemptStart := time.Now()
		errs, panicked := invokeBatchConsumerSafely(ctx, subset, handler)
		attemptDur := time.Since(attemptStart)

		canceled := ctx.Err() != nil
		nextPending := pending[:0]
		for k, origIdx := range pending {
			err := errs[k]
			msg := msgs[origIdx]
			if err == nil {
				outcomes[origIdx] = consumeOutcomeSuccess
				collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultOK, attemptDur)
				continue
			}
			if canceled {
				// 上下文已取消时保留 consumeOutcomeAborted，不记失败日志、不重试且不转入 DLQ
				continue
			}
			lastErrs[origIdx] = err
			if panicked {
				collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultPanic, attemptDur)
			} else if attempt < maxAttempts-1 {
				collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultRetry, attemptDur)
			}
			logger.Component("mq.consumer").Error(ctx, "consume batch message failed",
				logger.Event("mq.consume.failed"),
				logger.String("topic", msg.Topic),
				logger.String("msg_id", msg.ID),
				logger.Int("attempt", attempt+1),
				logger.Int("max_attempts", maxAttempts),
				logger.Err(err),
			)
			nextPending = append(nextPending, origIdx)
		}
		if canceled {
			return outcomes
		}
		pending = nextPending
	}

	for _, origIdx := range pending {
		msg := msgs[origIdx]
		lastErr := lastErrs[origIdx]
		msgCtx, span := ExtractMessageContext(ctx, msg)
		if !subOpts.DisableDLQ && broker != nil && !strings.HasSuffix(msg.Topic, DLQTopicSuffix) {
			reason := "batch consume failed"
			if lastErr != nil {
				reason = lastErr.Error()
			}
			if pubErr := publishToDLQ(msgCtx, broker, msg, subOpts.MaxRetries, reason); pubErr != nil {
				span.End()
				if ctx.Err() != nil {
					outcomes[origIdx] = consumeOutcomeAborted
				} else {
					outcomes[origIdx] = consumeOutcomeDLQFailed
				}
				continue
			}
			collector.RecordMQConsume(serviceName, msg.Topic, mode, metrics.MQConsumeResultDLQ, time.Since(consumeStart))
		}
		span.End()
		outcomes[origIdx] = consumeOutcomeDeadLettered
	}
	return outcomes
}
