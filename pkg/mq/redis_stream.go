// Package mq 提供基于 Redis ZSet 与进程内内存最小堆双模自适应的分布式延迟消息调度支持。
package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/lock"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/redis/go-redis/v9"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const (
	// RedisDelayedZSetKey Redis 存储延迟到期消息的有序集合键名（Score 为到期毫秒时间戳）。
	RedisDelayedZSetKey = "blade:mq:delayed:zset"
	// RedisDelayedLockKey 多实例抢占扫描 Redis 延迟消息队列的分布式锁键名。
	RedisDelayedLockKey = "blade:mq:delayed:lock"

	defaultDelayedMaxRetries     = 5
	defaultCapacityAlertInterval = time.Minute
)

// delayedEnvelope 序列化存储于延迟队列中的完整消息载体。
type delayedEnvelope struct {
	Message    Message   `json:"message"`
	DeliverAt  time.Time `json:"deliver_at"`
	RetryCount int       `json:"retry_count,omitempty"`
}

// delayScheduler 负责管理进程内与 Redis ZSet 延迟消息的到期投递。
type delayScheduler struct {
	broker       Broker
	pollInterval time.Duration
	useRedis     bool

	mu      sync.Mutex
	items   []delayedEnvelope
	stopCh  chan struct{}
	stopped bool
	wg      sync.WaitGroup
}

func newDelayScheduler(broker Broker, pollInterval time.Duration, useRedis bool) *delayScheduler {
	if pollInterval <= 0 {
		pollInterval = 25 * time.Millisecond
	}
	ds := &delayScheduler{
		broker:       broker,
		pollInterval: pollInterval,
		useRedis:     useRedis,
		stopCh:       make(chan struct{}),
	}
	ds.wg.Add(1)
	go ds.loop()
	return ds
}

// Schedule 将一条消息加入延迟队列，启用 Redis 时优先写入 ZSet，否则写入进程内队列。
func (ds *delayScheduler) Schedule(ctx context.Context, msg Message, delay time.Duration) error {
	deliverAt := time.Now().UTC().Add(delay)
	env := delayedEnvelope{
		Message:   msg,
		DeliverAt: deliverAt,
	}

	if rds, err := pkgredis.GetRedis(); ds.useRedis && err == nil && rds != nil {
		raw, mErr := json.Marshal(env)
		if mErr == nil {
			score := deliverAt.UnixMilli()
			if _, zErr := rds.ZaddCtx(ctx, RedisDelayedZSetKey, score, string(raw)); zErr == nil {
				return nil
			}
		}
	}

	ds.mu.Lock()
	defer ds.mu.Unlock()
	if ds.stopped {
		return ErrBrokerClosed
	}
	ds.items = append(ds.items, env)
	return nil
}

func (ds *delayScheduler) Stop() {
	ds.mu.Lock()
	if ds.stopped {
		ds.mu.Unlock()
		return
	}
	ds.stopped = true
	close(ds.stopCh)
	ds.mu.Unlock()
	ds.wg.Wait()
}

func (ds *delayScheduler) loop() {
	defer ds.wg.Done()
	ticker := time.NewTicker(ds.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ds.stopCh:
			safeTick(context.Background(), "delay_scheduler", func() {
				ds.drainMemoryDue(time.Now().UTC())
			})
			return
		case <-ticker.C:
			safeTick(context.Background(), "delay_scheduler", func() {
				now := time.Now().UTC()
				ds.drainMemoryDue(now)
				ds.drainRedisDue(now)
			})
		}
	}
}

func (ds *delayScheduler) drainMemoryDue(now time.Time) {
	ds.mu.Lock()
	if len(ds.items) == 0 {
		ds.mu.Unlock()
		return
	}

	var due []delayedEnvelope
	remaining := ds.items[:0]
	for _, item := range ds.items {
		if !now.Before(item.DeliverAt) {
			due = append(due, item)
		} else {
			remaining = append(remaining, item)
		}
	}
	ds.items = remaining
	ds.mu.Unlock()

	for _, env := range due {
		_ = ds.deliverMessage(context.Background(), env.Message)
	}
}

func (ds *delayScheduler) drainRedisDue(now time.Time) {
	if ds == nil || !ds.useRedis {
		return
	}
	rds, err := pkgredis.GetRedis()
	if err != nil || rds == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// 先快速探查是否存在到期条目，空闲期零锁竞争。
	probe, err := rds.ZrangebyscoreWithScoresAndLimitCtx(ctx, RedisDelayedZSetKey, 0, now.UnixMilli(), 0, 1)
	if err != nil || len(probe) == 0 {
		return
	}

	// 确认存在到期条目后再竞争分布式锁，并在持锁后重新查询到期集合。
	acquired, lockErr := lock.Acquire(ctx, RedisDelayedLockKey, 2*time.Second)
	if lockErr != nil {
		return
	}
	defer func() {
		_ = acquired.Unlock(context.Background())
	}()

	members, err := rds.ZrangebyscoreWithScoresAndLimitCtx(ctx, RedisDelayedZSetKey, 0, now.UnixMilli(), 0, 100)
	if err != nil || len(members) == 0 {
		return
	}

	for _, pair := range members {
		var env delayedEnvelope
		if uErr := json.Unmarshal([]byte(pair.Key), &env); uErr != nil {
			logger.Component("mq.delay").Error(ctx, "unmarshal delayed message failed",
				logger.Event("mq.delay.unmarshal.failed"),
				logger.Err(uErr),
			)
			_, _ = rds.ZremCtx(ctx, RedisDelayedZSetKey, pair.Key)
			continue
		}

		pubErr := ds.deliverMessage(ctx, env.Message)
		if pubErr == nil {
			_, _ = rds.ZremCtx(ctx, RedisDelayedZSetKey, pair.Key)
			continue
		}

		env.RetryCount++
		if env.RetryCount <= defaultDelayedMaxRetries {
			ds.rescheduleDelayedEntry(ctx, rds, pair.Key, env, now)
			continue
		}

		pubCtx := buildDelayedPublishContext(ctx, env.Message)
		if dlqErr := publishToDLQ(pubCtx, ds.broker, env.Message, env.RetryCount, pubErr.Error()); dlqErr == nil {
			_, _ = rds.ZremCtx(ctx, RedisDelayedZSetKey, pair.Key)
		} else {
			ds.rescheduleDelayedEntry(ctx, rds, pair.Key, env, now)
		}
	}
}

func (ds *delayScheduler) rescheduleDelayedEntry(
	ctx context.Context,
	rds *zeroredis.Redis,
	oldMember string,
	env delayedEnvelope,
	now time.Time,
) {
	backoff := delayedRetryBackoff(env.RetryCount)
	env.DeliverAt = now.Add(backoff)
	raw, err := json.Marshal(env)
	if err != nil {
		return
	}
	// 先 ZADD 新分数/新成员，再 ZREM 旧成员，避免先删后加在崩溃窗口丢消息。
	if _, zaddErr := rds.ZaddCtx(ctx, RedisDelayedZSetKey, env.DeliverAt.UnixMilli(), string(raw)); zaddErr == nil {
		_, _ = rds.ZremCtx(ctx, RedisDelayedZSetKey, oldMember)
	}
}

func delayedRetryBackoff(retryCount int) time.Duration {
	if retryCount < 1 {
		retryCount = 1
	}
	shift := retryCount - 1
	if shift > 6 {
		shift = 6
	}
	backoff := 50 * time.Millisecond * time.Duration(1<<shift)
	if backoff > 5*time.Second {
		return 5 * time.Second
	}
	return backoff
}

func buildDelayedPublishContext(baseCtx context.Context, msg Message) context.Context {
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
	}
	return ctx
}

func (ds *delayScheduler) deliverMessage(ctx context.Context, msg Message) error {
	if ds.broker == nil {
		return nil
	}
	var pubErr error
	panicked := true
	safeTick(ctx, "delay_scheduler", func() {
		pubCtx := buildDelayedPublishContext(ctx, msg)
		opts := []PublishOption{
			WithKey(msg.Key),
			WithHeaders(msg.Headers),
		}
		if msg.ID != "" || !msg.OccurredAt.IsZero() {
			msgID := msg.ID
			occurredAt := msg.OccurredAt
			opts = append(opts, func(o *PublishOptions) {
				if msgID != "" {
					o.messageID = msgID
				}
				if !occurredAt.IsZero() {
					o.occurredAt = occurredAt
				}
			})
		}
		pubErr = ds.broker.Publish(pubCtx, msg.Topic, msg.Payload, opts...)
		if pubErr != nil {
			logger.Component("mq.delay").Error(pubCtx, "deliver delayed message failed",
				logger.Event("mq.delay.deliver.failed"),
				logger.String("msg_id", msg.ID),
				logger.String("topic", msg.Topic),
				logger.Err(pubErr),
			)
		}
		panicked = false
	})
	if panicked && pubErr == nil {
		return errors.New("delayed message delivery panicked")
	}
	return pubErr
}

// MemoryBroker 基于进程内并发安全通道实现的内存消息队列驱动。
// 原生支持同组竞争消费 (Queue/Group) 与跨组广播消费 (Broadcast)。
type MemoryBroker struct {
	cfg Config

	mu     sync.RWMutex
	groups map[string]map[string]*memoryGroupConsumer
	closed bool
	stopCh chan struct{}

	useRedisDelay bool
	delayOnce     sync.Once
	delaySched    *delayScheduler
	pubWG         sync.WaitGroup
	wg            sync.WaitGroup
}

type memoryGroupConsumer struct {
	topic    string
	group    string
	subOpts  SubscribeOptions
	queue    chan Message
	mu       sync.RWMutex
	handlers []HandlerFunc
}

// NewMemoryBroker 创建并启动一个进程内内存消息队列 Broker 实例。
func NewMemoryBroker(cfg Config) *MemoryBroker {
	return newMemoryBroker(cfg, true, false)
}

func newMemoryBroker(cfg Config, useRedisDelay, lazyDelay bool) *MemoryBroker {
	cfg.applyDefaults()
	b := &MemoryBroker{
		cfg:           cfg,
		groups:        make(map[string]map[string]*memoryGroupConsumer),
		stopCh:        make(chan struct{}),
		useRedisDelay: useRedisDelay,
	}
	if !lazyDelay {
		b.delayOnce.Do(func() {
			b.delaySched = newDelayScheduler(b, cfg.DelayPollInterval, useRedisDelay)
		})
	}
	return b
}

func (b *MemoryBroker) ensureDelayScheduler() *delayScheduler {
	b.delayOnce.Do(func() {
		b.mu.Lock()
		if !b.closed && b.delaySched == nil {
			b.delaySched = newDelayScheduler(b, b.cfg.DelayPollInterval, b.useRedisDelay)
		}
		b.mu.Unlock()
	})
	b.mu.RLock()
	ds := b.delaySched
	b.mu.RUnlock()
	return ds
}

// Publish 向指定主题发布消息（若设置了 WithDelay 则进入延迟调度器，否则立即分发至该主题下的各个消费组）。
func (b *MemoryBroker) Publish(ctx context.Context, topic string, payload any, opts ...PublishOption) error {
	collector := resolveCollector(b.cfg.Metrics)
	msg, pubOpts, err := BuildMessage(ctx, topic, payload, opts...)
	if err != nil {
		collector.RecordMQPublish(b.cfg.ServiceName, strings.TrimSpace(topic), metrics.MQPublishResultError)
		return err
	}

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
		return ErrBrokerClosed
	}
	if pubOpts.Delay > 0 {
		b.mu.RUnlock()
		ds := b.ensureDelayScheduler()
		if ds == nil {
			collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
			return ErrBrokerClosed
		}
		if schedErr := ds.Schedule(ctx, msg, pubOpts.Delay); schedErr != nil {
			collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
			return schedErr
		}
		collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultOK)
		return nil
	}

	topicGroups := b.groups[msg.Topic]
	if len(topicGroups) == 0 {
		b.mu.RUnlock()
		collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultOK)
		return nil
	}
	consumers := make([]*memoryGroupConsumer, 0, len(topicGroups))
	for _, gc := range topicGroups {
		consumers = append(consumers, gc)
	}
	b.pubWG.Add(1)
	b.mu.RUnlock()
	defer b.pubWG.Done()

	for _, gc := range consumers {
		select {
		case gc.queue <- cloneMessage(msg):
		case <-b.stopCh:
			collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
			return ErrBrokerClosed
		case <-ctx.Done():
			collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
			return ctx.Err()
		}
	}
	collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultOK)
	return nil
}

// Subscribe 在指定主题上注册消费者。
// - 相同 Group 名称的多个消费者共享同一个通道，实现集群竞争消费（每条消息仅由组内一个消费者处理）；
// - 不同 Group 名称（或开启 WithBroadcast）拥有独立通道，实现广播消费（每个消费组均收到完整消息副本）。
func (b *MemoryBroker) Subscribe(topic string, handler HandlerFunc, opts ...SubscribeOption) error {
	cleanTopic := strings.TrimSpace(topic)
	if cleanTopic == "" {
		return ErrEmptyTopic
	}
	if handler == nil {
		return ErrNilHandler
	}
	subOpts := BuildSubscribeOptions(b.cfg.ServiceName, opts...)
	subOpts.consumeMode = metrics.MQConsumeModeMemory
	subOpts.collector = b.cfg.Metrics

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrBrokerClosed
	}

	topicGroups, ok := b.groups[cleanTopic]
	if !ok {
		topicGroups = make(map[string]*memoryGroupConsumer)
		b.groups[cleanTopic] = topicGroups
	}

	gc, exists := topicGroups[subOpts.Group]
	if !exists {
		gc = &memoryGroupConsumer{
			topic:   cleanTopic,
			group:   subOpts.Group,
			subOpts: subOpts,
			queue:   make(chan Message, b.cfg.BufferSize),
		}
		topicGroups[subOpts.Group] = gc
	}

	gc.mu.Lock()
	gc.handlers = append(gc.handlers, handler)
	handlerIdx := len(gc.handlers) - 1
	gc.mu.Unlock()

	// 每个订阅注册开启一个消费协程从该 Group 共享队列中竞争拉取
	b.wg.Add(1)
	go func(consumer *memoryGroupConsumer, h HandlerFunc, _ int) {
		defer b.wg.Done()
		for msg := range consumer.queue {
			_ = ExecuteHandlerWithRetry(context.Background(), b, msg, consumer.subOpts, h)
		}
	}(gc, handler, handlerIdx)

	return nil
}

// SubscribeBatch 注册集群竞争批量消费者；支持 MemoryBroker 本地批聚合处理。
func (b *MemoryBroker) SubscribeBatch(topic string, handler BatchHandlerFunc, opts ...SubscribeOption) error {
	cleanTopic := strings.TrimSpace(topic)
	if cleanTopic == "" {
		return ErrEmptyTopic
	}
	if handler == nil {
		return ErrNilHandler
	}
	subOpts := BuildSubscribeOptions(b.cfg.ServiceName, opts...)
	if subOpts.Broadcast {
		return errors.New("mq batch subscribe does not support broadcast mode")
	}
	subOpts.consumeMode = metrics.MQConsumeModeMemory
	subOpts.collector = b.cfg.Metrics
	batchSize := resolveBatchSize(subOpts)

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrBrokerClosed
	}
	topicGroups, ok := b.groups[cleanTopic]
	if !ok {
		topicGroups = make(map[string]*memoryGroupConsumer)
		b.groups[cleanTopic] = topicGroups
	}
	gc, exists := topicGroups[subOpts.Group]
	if !exists {
		gc = &memoryGroupConsumer{
			topic:   cleanTopic,
			group:   subOpts.Group,
			subOpts: subOpts,
			queue:   make(chan Message, b.cfg.BufferSize),
		}
		topicGroups[subOpts.Group] = gc
	}

	b.wg.Add(1)
	go func(consumer *memoryGroupConsumer, h BatchHandlerFunc, maxBatch int, sOpts SubscribeOptions) {
		defer b.wg.Done()
		batch := make([]Message, 0, maxBatch)
		for first := range consumer.queue {
			batch = append(batch[:0], first)
			for len(batch) < maxBatch {
				select {
				case next, ok := <-consumer.queue:
					if !ok {
						goto flush
					}
					batch = append(batch, next)
				default:
					goto flush
				}
			}
		flush:
			_ = executeBatchWithOutcome(context.Background(), b, batch, sOpts, h)
		}
	}(gc, handler, batchSize, subOpts)
	return nil
}

// Close 优雅停止内存消息队列并等待所有在途消费任务处理完成。
func (b *MemoryBroker) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.RLock()
	ds := b.delaySched
	b.mu.RUnlock()
	if ds != nil {
		ds.Stop()
	}

	b.mu.Lock()
	dsAfter := b.delaySched
	if b.closed {
		b.mu.Unlock()
	} else {
		b.closed = true
		if b.stopCh != nil {
			close(b.stopCh)
		}
		groupsToClose := make([]*memoryGroupConsumer, 0)
		for _, topicGroups := range b.groups {
			for _, gc := range topicGroups {
				groupsToClose = append(groupsToClose, gc)
			}
		}
		b.mu.Unlock()

		// 等待所有已进入发送阶段的 Publish 退出后再关闭消费通道，杜绝 send on closed channel panic。
		b.pubWG.Wait()
		for _, gc := range groupsToClose {
			close(gc.queue)
		}
	}
	if dsAfter != nil && dsAfter != ds {
		dsAfter.Stop()
	}

	done := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func cloneMessage(msg Message) Message {
	copied := msg
	if len(msg.Payload) > 0 {
		copied.Payload = make([]byte, len(msg.Payload))
		copy(copied.Payload, msg.Payload)
	}
	if len(msg.Headers) > 0 {
		copied.Headers = make(map[string]string, len(msg.Headers))
		for k, v := range msg.Headers {
			copied.Headers[k] = v
		}
	}
	return copied
}

const (
	// RedisStreamKeyPrefix Redis Streams 主题流在 Redis 中的统一键名前缀。
	RedisStreamKeyPrefix = "blade:mq:stream:"
)

// RedisStreamBroker 基于 Redis Streams (XADD / XREADGROUP / XACK) 与 Memory 自动回退实现的双模消息队列驱动。
type RedisStreamBroker struct {
	cfg      Config
	fallback *MemoryBroker

	mu            sync.RWMutex
	client        redis.UniversalClient
	fetchClient   redis.UniversalClient
	ownClient     bool
	clientSource  *zeroredis.Redis
	clientAddr    string
	closed        bool
	stopFetchCh   chan struct{}
	consumeCtx    context.Context
	consumeCancel context.CancelFunc
	wg            sync.WaitGroup

	delaySched  *delayScheduler
	consumerSeq int64

	alertMu               sync.Mutex
	lastCapacityAlert     map[string]time.Time
	capacityAlertInterval time.Duration
}

// NewRedisStreamBroker 创建基于 Redis Streams（并在无 Redis 时自动回退 Memory）的双模消息队列 Broker。
func NewRedisStreamBroker(cfg Config) (*RedisStreamBroker, error) {
	cfg.applyDefaults()
	if cfg.Driver == DriverRedis {
		if _, err := pkgredis.GetRedis(); err != nil {
			return nil, fmt.Errorf("redis mq requires an enabled Redis connection: %w", err)
		}
	}
	// Redis 延迟队列由外层 Broker 扫描和投递，回退队列延迟调度器推迟至首次真正降级时惰性启动。
	fb := newMemoryBroker(cfg, false, true)
	consumeCtx, consumeCancel := context.WithCancel(context.Background())
	b := &RedisStreamBroker{
		cfg:                   cfg,
		fallback:              fb,
		stopFetchCh:           make(chan struct{}),
		consumeCtx:            consumeCtx,
		consumeCancel:         consumeCancel,
		lastCapacityAlert:     make(map[string]time.Time),
		capacityAlertInterval: defaultCapacityAlertInterval,
	}
	b.delaySched = newDelayScheduler(b, cfg.DelayPollInterval, true)
	return b, nil
}

// resolveRedisClient 动态解析可用的 go-redis 通用客户端。
// 支持在 Broker 创建后初始化 Redis，以及在单测或运行时通过 pkgredis.SetRedis / pkgredis.InitRedis
// 切换全局 Redis 实例时安全关闭旧的自管客户端并重建连接。
func (b *RedisStreamBroker) resolveRedisClient() redis.UniversalClient {
	cli, _ := b.resolveRedisClients()
	return cli
}

func (b *RedisStreamBroker) resolveRedisClients() (redis.UniversalClient, redis.UniversalClient) {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return nil, nil
	}
	if b.client != nil && !b.ownClient {
		c := b.client
		fc := b.fetchClient
		if fc == nil {
			fc = c
		}
		b.mu.RUnlock()
		return c, fc
	}
	cachedClient := b.client
	cachedFetch := b.fetchClient
	cachedSource := b.clientSource
	cachedAddr := b.clientAddr
	b.mu.RUnlock()

	rds, err := pkgredis.GetRedis()
	if err == nil && rds != nil && cachedClient != nil && cachedFetch != nil && cachedSource == rds && cachedAddr == rds.Addr {
		return cachedClient, cachedFetch
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, nil
	}
	if b.client != nil && !b.ownClient {
		c := b.client
		fc := b.fetchClient
		if fc == nil {
			fc = c
		}
		b.mu.Unlock()
		return c, fc
	}

	rds, err = pkgredis.GetRedis()
	if err != nil || rds == nil {
		var oldCli, oldFetch redis.UniversalClient
		if b.ownClient {
			oldCli = b.client
			oldFetch = b.fetchClient
			b.client = nil
			b.fetchClient = nil
			b.ownClient = false
			b.clientSource = nil
			b.clientAddr = ""
		}
		b.mu.Unlock()
		if oldFetch != nil {
			_ = oldFetch.Close()
		}
		if oldCli != nil {
			_ = oldCli.Close()
		}
		return nil, nil
	}

	if b.client != nil && b.fetchClient != nil && b.ownClient && b.clientSource == rds && b.clientAddr == rds.Addr {
		c := b.client
		fc := b.fetchClient
		b.mu.Unlock()
		return c, fc
	}

	newCli, buildErr := pkgredis.NewUniversalClient()
	var newFetch redis.UniversalClient
	if buildErr == nil && newCli != nil {
		newFetch, buildErr = pkgredis.NewUniversalClient()
		if buildErr != nil || newFetch == nil {
			_ = newCli.Close()
			newCli = nil
		}
	}
	var oldCli, oldFetch redis.UniversalClient
	if b.ownClient {
		oldCli = b.client
		oldFetch = b.fetchClient
	}
	if buildErr != nil || newCli == nil || newFetch == nil {
		b.client = nil
		b.fetchClient = nil
		b.ownClient = false
		b.clientSource = nil
		b.clientAddr = ""
		b.mu.Unlock()
		if oldFetch != nil {
			_ = oldFetch.Close()
		}
		if oldCli != nil {
			_ = oldCli.Close()
		}
		if buildErr != nil {
			logger.Component("mq.redis").Error(context.Background(), "create universal redis client failed",
				logger.Event("mq.redis.client.failed"),
				logger.Err(buildErr),
			)
		}
		return nil, nil
	}

	b.client = newCli
	b.fetchClient = newFetch
	b.ownClient = true
	b.clientSource = rds
	b.clientAddr = rds.Addr
	b.mu.Unlock()

	if oldFetch != nil {
		_ = oldFetch.Close()
	}
	if oldCli != nil {
		_ = oldCli.Close()
	}
	return newCli, newFetch
}

// Publish 向 Redis Streams 投递消息（XADD）；若全局 Redis 未初始化，则无缝回退至内存队列投递。
func (b *RedisStreamBroker) Publish(ctx context.Context, topic string, payload any, opts ...PublishOption) error {
	collector := resolveCollector(b.cfg.Metrics)
	msg, pubOpts, err := BuildMessage(ctx, topic, payload, opts...)
	if err != nil {
		collector.RecordMQPublish(b.cfg.ServiceName, strings.TrimSpace(topic), metrics.MQPublishResultError)
		return err
	}

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
		return ErrBrokerClosed
	}
	b.mu.RUnlock()

	if pubOpts.Delay > 0 {
		if schedErr := b.delaySched.Schedule(ctx, msg, pubOpts.Delay); schedErr != nil {
			collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
			return schedErr
		}
		collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultOK)
		return nil
	}

	cli := b.resolveRedisClient()
	if cli == nil {
		return b.fallback.Publish(ctx, topic, payload, opts...)
	}

	headersJSON, _ := json.Marshal(msg.Headers)
	values := map[string]any{
		"id":          msg.ID,
		"topic":       msg.Topic,
		"key":         msg.Key,
		"payload":     string(msg.Payload),
		"headers":     string(headersJSON),
		"tenant_id":   msg.TenantID,
		"trace_id":    msg.TraceID,
		"occurred_at": strconv.FormatInt(msg.OccurredAt.UnixNano(), 10),
	}

	streamKey := RedisStreamKeyPrefix + msg.Topic
	xArgs := &redis.XAddArgs{
		Stream: streamKey,
		MaxLen: b.cfg.StreamMaxLen,
		Approx: true,
		Values: values,
	}
	if err := cli.XAdd(ctx, xArgs).Err(); err != nil {
		collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultError)
		return fmt.Errorf("redis stream xadd failed on %s: %w", streamKey, err)
	}
	collector.RecordMQPublish(b.cfg.ServiceName, msg.Topic, metrics.MQPublishResultOK)
	return nil
}

// Subscribe 注册 Redis Streams 消费者，同时挂载内存回退订阅。
// 队列模式使用消费组 (XGROUP CREATE ... MKSTREAM + XREADGROUP + XACK) 实现组内竞争消费；
// 广播模式 (WithBroadcast) 使用无消费组 XREAD + XRevRangeN 定锚游标，避免服务端消费组泄漏与历史消息重放。
func (b *RedisStreamBroker) Subscribe(topic string, handler HandlerFunc, opts ...SubscribeOption) error {
	cleanTopic := strings.TrimSpace(topic)
	if cleanTopic == "" {
		return ErrEmptyTopic
	}
	if handler == nil {
		return ErrNilHandler
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrBrokerClosed
	}
	b.consumerSeq++
	seq := b.consumerSeq
	stopFetchCh := b.stopFetchCh
	consumeCtx := b.consumeCtx
	b.mu.Unlock()

	// 同步注册到 fallback 内存 Broker，确保无 Redis 降级时同样正常工作
	if err := b.fallback.Subscribe(cleanTopic, handler, opts...); err != nil {
		return err
	}

	subOpts := BuildSubscribeOptions(b.cfg.ServiceName, opts...)
	subOpts.collector = b.cfg.Metrics
	if subOpts.Broadcast {
		subOpts.consumeMode = metrics.MQConsumeModeBroadcast
		streamKey := RedisStreamKeyPrefix + cleanTopic
		var anchoredCli redis.UniversalClient
		var initialLastID string
		var anchored bool

		if cli := b.resolveRedisClient(); cli != nil {
			anchoredCli = cli
			initialLastID, anchored = anchorBroadcastStreamID(context.Background(), cli, streamKey)
		}

		b.mu.RLock()
		if b.closed {
			b.mu.RUnlock()
			return ErrBrokerClosed
		}
		b.wg.Add(1)
		b.mu.RUnlock()

		go b.consumeBroadcastLoop(stopFetchCh, consumeCtx, cleanTopic, subOpts, anchoredCli, initialLastID, anchored, handler)
		return nil
	}

	subOpts.consumeMode = metrics.MQConsumeModeQueue
	consumerName := fmt.Sprintf("%s-consumer-%d-%s", b.cfg.ServiceName, seq, snowflake.GenIDString())

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrBrokerClosed
	}
	b.wg.Add(1)
	b.mu.RUnlock()

	go b.consumeStreamLoop(stopFetchCh, consumeCtx, cleanTopic, subOpts, consumerName, handler)
	return nil
}

// SubscribeBatch 注册 Redis Streams 批量消费者，每次 XReadGroup 拉取整批消息一次性交付 handler 处理并批量 XAck。
func (b *RedisStreamBroker) SubscribeBatch(topic string, handler BatchHandlerFunc, opts ...SubscribeOption) error {
	cleanTopic := strings.TrimSpace(topic)
	if cleanTopic == "" {
		return ErrEmptyTopic
	}
	if handler == nil {
		return ErrNilHandler
	}

	subOpts := BuildSubscribeOptions(b.cfg.ServiceName, opts...)
	if subOpts.Broadcast {
		return errors.New("mq batch subscribe does not support broadcast mode")
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrBrokerClosed
	}
	b.consumerSeq++
	seq := b.consumerSeq
	stopFetchCh := b.stopFetchCh
	consumeCtx := b.consumeCtx
	b.mu.Unlock()

	if err := b.fallback.SubscribeBatch(cleanTopic, handler, opts...); err != nil {
		return err
	}

	subOpts.collector = b.cfg.Metrics
	subOpts.consumeMode = metrics.MQConsumeModeQueue
	consumerName := fmt.Sprintf("%s-consumer-%d-%s", b.cfg.ServiceName, seq, snowflake.GenIDString())

	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return ErrBrokerClosed
	}
	b.wg.Add(1)
	b.mu.RUnlock()

	go b.consumeStreamBatchLoop(stopFetchCh, consumeCtx, cleanTopic, subOpts, consumerName, handler)
	return nil
}

func (b *RedisStreamBroker) effectivePollInterval() time.Duration {
	pollInterval := b.cfg.BlockTimeout
	if pollInterval <= 0 {
		return time.Second
	}
	return pollInterval
}

func waitPollInterval(stopFetchCh <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-stopFetchCh:
		return false
	case <-timer.C:
		return true
	}
}

func anchorBroadcastStreamID(ctx context.Context, cli redis.UniversalClient, streamKey string) (string, bool) {
	anchorCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	entries, err := cli.XRevRangeN(anchorCtx, streamKey, "+", "-", 1).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "0-0", true
		}
		return "", false
	}
	if len(entries) > 0 {
		return entries[0].ID, true
	}
	return "0-0", true
}

func (b *RedisStreamBroker) consumeBroadcastLoop(
	stopFetchCh <-chan struct{},
	consumeCtx context.Context,
	topic string,
	subOpts SubscribeOptions,
	anchoredCli redis.UniversalClient,
	initialLastID string,
	anchored bool,
	handler HandlerFunc,
) {
	defer b.wg.Done()

	streamKey := RedisStreamKeyPrefix + topic
	pollInterval := b.effectivePollInterval()
	inspectInterval := b.cfg.ReclaimInterval
	if inspectInterval <= 0 {
		inspectInterval = 5 * time.Second
	}
	var lastInspectAt time.Time
	lastID := initialLastID
	lastCli := anchoredCli

	fetchCtx, cancelFetch := context.WithCancel(context.Background())
	defer cancelFetch()
	go func() {
		select {
		case <-stopFetchCh:
			cancelFetch()
		case <-fetchCtx.Done():
		}
	}()

	for {
		select {
		case <-stopFetchCh:
			return
		default:
		}

		cli, fetchCli := b.resolveRedisClients()
		if cli == nil || fetchCli == nil {
			lastCli = nil
			anchored = false
			lastID = ""
			if !waitPollInterval(stopFetchCh, pollInterval) {
				return
			}
			continue
		}

		if lastCli != nil && cli != lastCli {
			anchored = false
			lastID = ""
		}
		lastCli = cli

		if !anchored {
			id, ok := anchorBroadcastStreamID(fetchCtx, cli, streamKey)
			if !ok {
				if fetchCtx.Err() != nil {
					return
				}
				if !waitPollInterval(stopFetchCh, pollInterval) {
					return
				}
				continue
			}
			lastID = id
			anchored = true
		}

		if lastInspectAt.IsZero() || time.Since(lastInspectAt) >= inspectInterval {
			lastInspectAt = time.Now()
			b.inspectStreamBacklog(fetchCtx, cli, streamKey, topic, "", true)
		}

		streams, err := fetchCli.XRead(fetchCtx, &redis.XReadArgs{
			Streams: []string{streamKey, lastID},
			Count:   16,
			Block:   pollInterval,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			if errors.Is(err, context.Canceled) || fetchCtx.Err() != nil {
				return
			}
			select {
			case <-stopFetchCh:
				return
			default:
			}
			if !waitPollInterval(stopFetchCh, pollInterval) {
				return
			}
			continue
		}

		for _, s := range streams {
			for _, xmsg := range s.Messages {
				lastID = xmsg.ID
				msg := decodeRedisStreamMessage(topic, xmsg)
				_, _ = executeHandlerWithOutcome(consumeCtx, b, msg, subOpts, handler)
				if consumeCtx.Err() != nil {
					return
				}
			}
		}
	}
}

func (b *RedisStreamBroker) consumeStreamLoop(
	stopFetchCh <-chan struct{},
	consumeCtx context.Context,
	topic string,
	subOpts SubscribeOptions,
	consumerName string,
	handler HandlerFunc,
) {
	defer b.wg.Done()
	streamKey := RedisStreamKeyPrefix + topic
	groupCreated := false
	var lastCli redis.UniversalClient

	pollInterval := b.effectivePollInterval()
	reclaimInterval := b.cfg.ReclaimInterval
	if reclaimInterval <= 0 {
		reclaimInterval = 5 * time.Second
	}
	var lastReclaimAt time.Time

	fetchCtx, cancelFetch := context.WithCancel(context.Background())
	defer cancelFetch()
	go func() {
		select {
		case <-stopFetchCh:
			cancelFetch()
		case <-fetchCtx.Done():
		}
	}()

	defer func() {
		if lastCli != nil && groupCreated {
			cleanupConsumerIfNoPending(lastCli, streamKey, subOpts.Group, consumerName)
		}
	}()

	for {
		select {
		case <-stopFetchCh:
			return
		default:
		}

		cli, fetchCli := b.resolveRedisClients()
		if cli == nil || fetchCli == nil {
			lastCli = nil
			groupCreated = false
			if !waitPollInterval(stopFetchCh, pollInterval) {
				return
			}
			continue
		}
		if cli != lastCli {
			groupCreated = false
			lastCli = cli
			lastReclaimAt = time.Time{}
		}

		if !groupCreated {
			// 使用 "0" 作为起始游标创建消费者组，确保已发布的消息不会因异步建组延迟而漏消费
			err := cli.XGroupCreateMkStream(fetchCtx, streamKey, subOpts.Group, "0").Err()
			if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
				if errors.Is(err, context.Canceled) || fetchCtx.Err() != nil {
					return
				}
				if !waitPollInterval(stopFetchCh, pollInterval) {
					return
				}
				continue
			}
			groupCreated = true
		}

		if lastReclaimAt.IsZero() || time.Since(lastReclaimAt) >= reclaimInterval {
			lastReclaimAt = time.Now()
			b.inspectStreamBacklog(fetchCtx, cli, streamKey, topic, subOpts.Group, false)
			if noGroup := b.reclaimPending(fetchCtx, consumeCtx, cli, streamKey, topic, subOpts, consumerName, handler); noGroup {
				groupCreated = false
				continue
			}
			if fetchCtx.Err() != nil || consumeCtx.Err() != nil {
				return
			}
		}

		streams, err := fetchCli.XReadGroup(fetchCtx, &redis.XReadGroupArgs{
			Group:    subOpts.Group,
			Consumer: consumerName,
			Streams:  []string{streamKey, ">"},
			Count:    16,
			Block:    pollInterval,
		}).Result()

		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			if errors.Is(err, context.Canceled) || fetchCtx.Err() != nil {
				return
			}
			select {
			case <-stopFetchCh:
				return
			default:
			}
			if strings.Contains(err.Error(), "NOGROUP") {
				groupCreated = false
			}
			if !waitPollInterval(stopFetchCh, pollInterval) {
				return
			}
			continue
		}

		var ackIDs []string
		flushAck := func() {
			if len(ackIDs) > 0 {
				ackQueueMessages(cli, streamKey, subOpts.Group, ackIDs...)
				ackIDs = nil
			}
		}
		func() {
			defer flushAck()
			for _, s := range streams {
				for _, xmsg := range s.Messages {
					if consumeCtx.Err() != nil {
						return
					}
					if b.processQueueMessage(consumeCtx, cli, streamKey, topic, subOpts, xmsg, handler) {
						ackIDs = append(ackIDs, xmsg.ID)
					}
				}
			}
		}()
		if consumeCtx.Err() != nil {
			return
		}
	}
}

func (b *RedisStreamBroker) consumeStreamBatchLoop(
	stopFetchCh <-chan struct{},
	consumeCtx context.Context,
	topic string,
	subOpts SubscribeOptions,
	consumerName string,
	handler BatchHandlerFunc,
) {
	defer b.wg.Done()
	streamKey := RedisStreamKeyPrefix + topic
	groupCreated := false
	var lastCli redis.UniversalClient

	batchSize := int64(resolveBatchSize(subOpts))
	pollInterval := b.effectivePollInterval()
	reclaimInterval := b.cfg.ReclaimInterval
	if reclaimInterval <= 0 {
		reclaimInterval = 5 * time.Second
	}
	var lastReclaimAt time.Time

	fetchCtx, cancelFetch := context.WithCancel(context.Background())
	defer cancelFetch()
	go func() {
		select {
		case <-stopFetchCh:
			cancelFetch()
		case <-fetchCtx.Done():
		}
	}()

	defer func() {
		if lastCli != nil && groupCreated {
			cleanupConsumerIfNoPending(lastCli, streamKey, subOpts.Group, consumerName)
		}
	}()

	for {
		select {
		case <-stopFetchCh:
			return
		default:
		}

		cli, fetchCli := b.resolveRedisClients()
		if cli == nil || fetchCli == nil {
			lastCli = nil
			groupCreated = false
			if !waitPollInterval(stopFetchCh, pollInterval) {
				return
			}
			continue
		}
		if cli != lastCli {
			groupCreated = false
			lastCli = cli
			lastReclaimAt = time.Time{}
		}

		if !groupCreated {
			err := cli.XGroupCreateMkStream(fetchCtx, streamKey, subOpts.Group, "0").Err()
			if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
				if errors.Is(err, context.Canceled) || fetchCtx.Err() != nil {
					return
				}
				if !waitPollInterval(stopFetchCh, pollInterval) {
					return
				}
				continue
			}
			groupCreated = true
		}

		if lastReclaimAt.IsZero() || time.Since(lastReclaimAt) >= reclaimInterval {
			lastReclaimAt = time.Now()
			b.inspectStreamBacklog(fetchCtx, cli, streamKey, topic, subOpts.Group, false)
			if noGroup := b.reclaimPendingBatch(fetchCtx, consumeCtx, cli, streamKey, topic, subOpts, consumerName, handler); noGroup {
				groupCreated = false
				continue
			}
			if fetchCtx.Err() != nil || consumeCtx.Err() != nil {
				return
			}
		}

		streams, err := fetchCli.XReadGroup(fetchCtx, &redis.XReadGroupArgs{
			Group:    subOpts.Group,
			Consumer: consumerName,
			Streams:  []string{streamKey, ">"},
			Count:    batchSize,
			Block:    pollInterval,
		}).Result()

		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
			}
			if errors.Is(err, context.Canceled) || fetchCtx.Err() != nil {
				return
			}
			select {
			case <-stopFetchCh:
				return
			default:
			}
			if strings.Contains(err.Error(), "NOGROUP") {
				groupCreated = false
			}
			if !waitPollInterval(stopFetchCh, pollInterval) {
				return
			}
			continue
		}

		var batchXMsgs []redis.XMessage
		for _, s := range streams {
			batchXMsgs = append(batchXMsgs, s.Messages...)
		}
		if len(batchXMsgs) == 0 {
			continue
		}
		msgs := make([]Message, len(batchXMsgs))
		for i, xmsg := range batchXMsgs {
			msgs[i] = decodeRedisStreamMessage(topic, xmsg)
		}
		outcomes := executeBatchWithOutcome(consumeCtx, b, msgs, subOpts, handler)
		ackIDs := make([]string, 0, len(batchXMsgs))
		for i, outcome := range outcomes {
			if outcome.shouldAck() {
				ackIDs = append(ackIDs, batchXMsgs[i].ID)
			}
		}
		if len(ackIDs) > 0 {
			ackQueueMessages(cli, streamKey, subOpts.Group, ackIDs...)
		}
		if consumeCtx.Err() != nil {
			return
		}
	}
}

func (b *RedisStreamBroker) reclaimPendingBatch(
	fetchCtx context.Context,
	consumeCtx context.Context,
	cli redis.UniversalClient,
	streamKey string,
	topic string,
	subOpts SubscribeOptions,
	consumerName string,
	handler BatchHandlerFunc,
) bool {
	if fetchCtx.Err() != nil || consumeCtx.Err() != nil {
		return false
	}
	batchSize := b.cfg.ReclaimBatchSize
	if batchSize <= 0 {
		batchSize = resolveBatchSize(subOpts)
	}
	minIdle := b.cfg.PendingIdleTimeout
	if minIdle <= 0 {
		minIdle = 30 * time.Second
	}

	msgs, _, err := cli.XAutoClaim(fetchCtx, &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    subOpts.Group,
		Consumer: consumerName,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    int64(batchSize),
	}).Result()
	if err != nil {
		return strings.Contains(err.Error(), "NOGROUP")
	}
	if len(msgs) == 0 {
		return false
	}

	maxDeliveries := int64(b.resolveMaxDeliveries(subOpts))
	collector := resolveCollector(b.cfg.Metrics)
	var ackIDs []string
	var eligibleXMsgs []redis.XMessage
	var eligibleMsgs []Message

	for _, xmsg := range msgs {
		if consumeCtx.Err() != nil {
			break
		}
		deliveryCount, pErr := getMessageDeliveryCount(consumeCtx, cli, streamKey, subOpts.Group, xmsg.ID)
		if pErr == nil && deliveryCount == 0 {
			continue
		}
		collector.RecordMQConsume(b.cfg.ServiceName, topic, metrics.MQConsumeModeQueue, metrics.MQConsumeResultReclaimed, -1)
		if pErr == nil && deliveryCount > maxDeliveries {
			if b.handlePoisonPillMessage(consumeCtx, cli, streamKey, topic, subOpts, xmsg, deliveryCount, maxDeliveries) {
				ackIDs = append(ackIDs, xmsg.ID)
			}
			continue
		}
		eligibleXMsgs = append(eligibleXMsgs, xmsg)
		eligibleMsgs = append(eligibleMsgs, decodeRedisStreamMessage(topic, xmsg))
	}

	if len(eligibleMsgs) > 0 && consumeCtx.Err() == nil {
		outcomes := executeBatchWithOutcome(consumeCtx, b, eligibleMsgs, subOpts, handler)
		for i, outcome := range outcomes {
			if outcome.shouldAck() {
				ackIDs = append(ackIDs, eligibleXMsgs[i].ID)
			}
		}
	}
	if len(ackIDs) > 0 {
		ackQueueMessages(cli, streamKey, subOpts.Group, ackIDs...)
	}
	return false
}

func (b *RedisStreamBroker) resolveMaxDeliveries(subOpts SubscribeOptions) int {
	if b.cfg.MaxDeliveries > 0 {
		return b.cfg.MaxDeliveries
	}
	maxDeliveries := subOpts.MaxRetries + 3
	if maxDeliveries < 1 {
		return 1
	}
	return maxDeliveries
}

// reclaimPending 周期扫描并认领超过 PendingIdleTimeout 未 ACK 的崩溃消费者 PEL 消息。
// 返回 true 表示消费组不存在 (NOGROUP)，需重新建组。
func (b *RedisStreamBroker) reclaimPending(
	fetchCtx context.Context,
	consumeCtx context.Context,
	cli redis.UniversalClient,
	streamKey string,
	topic string,
	subOpts SubscribeOptions,
	consumerName string,
	handler HandlerFunc,
) bool {
	if fetchCtx.Err() != nil || consumeCtx.Err() != nil {
		return false
	}
	batchSize := b.cfg.ReclaimBatchSize
	if batchSize <= 0 {
		batchSize = 16
	}
	minIdle := b.cfg.PendingIdleTimeout
	if minIdle <= 0 {
		minIdle = 30 * time.Second
	}

	msgs, _, err := cli.XAutoClaim(fetchCtx, &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    subOpts.Group,
		Consumer: consumerName,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    int64(batchSize),
	}).Result()
	if err != nil {
		return strings.Contains(err.Error(), "NOGROUP")
	}
	if len(msgs) == 0 {
		return false
	}

	maxDeliveries := int64(b.resolveMaxDeliveries(subOpts))
	collector := resolveCollector(b.cfg.Metrics)
	var ackIDs []string
	defer func() {
		if len(ackIDs) > 0 {
			ackQueueMessages(cli, streamKey, subOpts.Group, ackIDs...)
		}
	}()
	for _, xmsg := range msgs {
		if consumeCtx.Err() != nil {
			return false
		}
		deliveryCount, pErr := getMessageDeliveryCount(consumeCtx, cli, streamKey, subOpts.Group, xmsg.ID)
		if pErr == nil && deliveryCount == 0 {
			continue
		}
		collector.RecordMQConsume(b.cfg.ServiceName, topic, metrics.MQConsumeModeQueue, metrics.MQConsumeResultReclaimed, -1)
		if pErr == nil && deliveryCount > maxDeliveries {
			if b.handlePoisonPillMessage(consumeCtx, cli, streamKey, topic, subOpts, xmsg, deliveryCount, maxDeliveries) {
				ackIDs = append(ackIDs, xmsg.ID)
			}
			continue
		}
		if b.processQueueMessage(consumeCtx, cli, streamKey, topic, subOpts, xmsg, handler) {
			ackIDs = append(ackIDs, xmsg.ID)
		}
	}
	return false
}

func (b *RedisStreamBroker) processQueueMessage(
	consumeCtx context.Context,
	cli redis.UniversalClient,
	streamKey string,
	topic string,
	subOpts SubscribeOptions,
	xmsg redis.XMessage,
	handler HandlerFunc,
) bool {
	msg := decodeRedisStreamMessage(topic, xmsg)
	outcome, _ := executeHandlerWithOutcome(consumeCtx, b, msg, subOpts, handler)
	return outcome.shouldAck()
}

func (b *RedisStreamBroker) handlePoisonPillMessage(
	consumeCtx context.Context,
	cli redis.UniversalClient,
	streamKey string,
	topic string,
	subOpts SubscribeOptions,
	xmsg redis.XMessage,
	deliveryCount int64,
	maxDeliveries int64,
) bool {
	msg := decodeRedisStreamMessage(topic, xmsg)
	collector := resolveCollector(b.cfg.Metrics)
	if subOpts.DisableDLQ || strings.HasSuffix(msg.Topic, DLQTopicSuffix) {
		collector.RecordMQConsume(b.cfg.ServiceName, msg.Topic, metrics.MQConsumeModeQueue, metrics.MQConsumeResultDLQ, 0)
		return true
	}
	if consumeCtx.Err() != nil {
		return false
	}
	msgCtx, span := ExtractMessageContext(consumeCtx, msg)
	reason := fmt.Sprintf("max deliveries exceeded (%d > %d)", deliveryCount, maxDeliveries)
	pubErr := publishToDLQ(msgCtx, b, msg, int(deliveryCount), reason)
	span.End()
	if pubErr != nil || consumeCtx.Err() != nil {
		return false
	}
	collector.RecordMQConsume(b.cfg.ServiceName, msg.Topic, metrics.MQConsumeModeQueue, metrics.MQConsumeResultDLQ, 0)
	return true
}

func (b *RedisStreamBroker) inspectStreamBacklog(
	ctx context.Context,
	cli redis.UniversalClient,
	streamKey string,
	topic string,
	group string,
	isBroadcast bool,
) {
	if cli == nil || ctx.Err() != nil {
		return
	}
	inspectCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	collector := resolveCollector(b.cfg.Metrics)
	if xlen, err := cli.XLen(inspectCtx, streamKey).Result(); err == nil {
		collector.SetMQStreamBacklog(b.cfg.ServiceName, topic, metrics.MQStreamStateLength, float64(xlen))
		b.maybeWarnStreamCapacity(streamKey, topic, xlen)
	}

	if !isBroadcast && group != "" {
		if pend, err := cli.XPending(inspectCtx, streamKey, group).Result(); err == nil && pend != nil {
			collector.SetMQStreamBacklog(b.cfg.ServiceName, topic, metrics.MQStreamStatePending, float64(pend.Count))
		}
	}
}

func (b *RedisStreamBroker) maybeWarnStreamCapacity(streamKey, topic string, xlen int64) {
	if b.cfg.StreamMaxLen <= 0 || xlen <= 0 {
		return
	}
	threshold := (b.cfg.StreamMaxLen * 80) / 100
	if threshold <= 0 {
		threshold = 1
	}
	if xlen < threshold {
		return
	}

	interval := b.capacityAlertInterval
	if interval <= 0 {
		interval = defaultCapacityAlertInterval
	}

	now := time.Now()
	b.alertMu.Lock()
	if b.lastCapacityAlert == nil {
		b.lastCapacityAlert = make(map[string]time.Time)
	}
	if last, ok := b.lastCapacityAlert[streamKey]; ok && now.Sub(last) < interval {
		b.alertMu.Unlock()
		return
	}
	b.lastCapacityAlert[streamKey] = now
	b.alertMu.Unlock()

	logger.Component("mq.redis").Warn(context.Background(), "redis stream length approaching StreamMaxLen threshold",
		logger.Event("mq.redis.capacity.alert"),
		logger.Bool("alert", true),
		logger.String("topic", topic),
		logger.String("stream", streamKey),
		logger.Int64("xlen", xlen),
		logger.Int64("threshold", threshold),
		logger.Int64("max_len", b.cfg.StreamMaxLen),
	)
}

func getMessageDeliveryCount(ctx context.Context, cli redis.UniversalClient, streamKey, group, msgID string) (int64, error) {
	pending, err := cli.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: streamKey,
		Group:  group,
		Start:  msgID,
		End:    msgID,
		Count:  1,
	}).Result()
	if err != nil {
		return 0, err
	}
	if len(pending) == 0 {
		return 0, nil
	}
	return pending[0].RetryCount, nil
}

func ackQueueMessages(cli redis.UniversalClient, streamKey, group string, msgIDs ...string) {
	if len(msgIDs) == 0 {
		return
	}
	ackCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = cli.XAck(ackCtx, streamKey, group, msgIDs...).Err()
}

func cleanupConsumerIfNoPending(cli redis.UniversalClient, streamKey, group, consumerName string) {
	if cli == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	pending, err := cli.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream:   streamKey,
		Group:    group,
		Start:    "-",
		End:      "+",
		Count:    1,
		Consumer: consumerName,
	}).Result()
	if err != nil || len(pending) > 0 {
		// 查询失败或存在未 ACK 的 PEL 消息时严禁删除消费者，防止连带清除 PEL 条目。
		return
	}
	_ = cli.XGroupDelConsumer(ctx, streamKey, group, consumerName).Err()
}

func decodeRedisStreamMessage(defaultTopic string, xmsg redis.XMessage) Message {
	getString := func(k string) string {
		if v, ok := xmsg.Values[k]; ok && v != nil {
			switch s := v.(type) {
			case string:
				return s
			case []byte:
				return string(s)
			default:
				return fmt.Sprintf("%v", v)
			}
		}
		return ""
	}

	msgID := getString("id")
	if msgID == "" {
		msgID = xmsg.ID
	}
	topic := getString("topic")
	if topic == "" {
		topic = defaultTopic
	}
	var headers map[string]string
	if rawHeaders := getString("headers"); rawHeaders != "" {
		_ = json.Unmarshal([]byte(rawHeaders), &headers)
	}
	var occurredAt time.Time
	if nanoStr := getString("occurred_at"); nanoStr != "" {
		if ns, err := strconv.ParseInt(nanoStr, 10, 64); err == nil && ns > 0 {
			occurredAt = time.Unix(0, ns).UTC()
		}
	}
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}

	return Message{
		ID:         msgID,
		Topic:      topic,
		Key:        getString("key"),
		Payload:    []byte(getString("payload")),
		Headers:    headers,
		TenantID:   getString("tenant_id"),
		TraceID:    getString("trace_id"),
		OccurredAt: occurredAt,
	}
}

// Close 优雅关闭 RedisStreamBroker 及内部回退队列。
// 先停止拉取新消息，在 ctx 预算内等待在途消费与 XAck 完成；若超时仍未退出再取消 consumeCtx。
func (b *RedisStreamBroker) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.delaySched != nil {
		b.delaySched.Stop()
	}

	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.stopFetchCh)
	}
	ownClient := b.ownClient
	cli := b.client
	fetchCli := b.fetchClient
	b.client = nil
	b.fetchClient = nil
	b.ownClient = false
	b.clientSource = nil
	b.clientAddr = ""
	b.mu.Unlock()

	// 先关闭专用于阻塞拉取的 fetchCli，立即打断正在阻塞的 XRead / XReadGroup 网络读；
	// 主 cli 保留至在途消费、DLQ 转发与 XAck 排空完毕后再关闭。
	if ownClient && fetchCli != nil {
		_ = fetchCli.Close()
	}

	done := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(done)
	}()

	var closeErr error
	select {
	case <-done:
		b.consumeCancel()
	case <-ctx.Done():
		closeErr = ctx.Err()
		b.consumeCancel()
		graceTimer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-done:
		case <-graceTimer.C:
		}
		graceTimer.Stop()
	}

	if ownClient && cli != nil {
		_ = cli.Close()
	}
	fbCtx, fbCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer fbCancel()
	if fbErr := b.fallback.Close(fbCtx); fbErr != nil && closeErr == nil {
		closeErr = fbErr
	}
	return closeErr
}

func init() {
	RegisterDriver(DriverMemory, func(cfg Config) (Broker, error) {
		return NewMemoryBroker(cfg), nil
	})
	RegisterDriver(DriverRedis, func(cfg Config) (Broker, error) {
		return NewRedisStreamBroker(cfg)
	})
	RegisterDriver(DriverAuto, func(cfg Config) (Broker, error) {
		return NewRedisStreamBroker(cfg)
	})
}
