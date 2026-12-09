// Package mq 验证消息队列后台轮询的 Redis 请求行为。
package mq

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/logger"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

const systemRelayLockKey = "blade:mq:outbox:relay:system:lock"

type slowMQLockHook struct{}

func (slowMQLockHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (slowMQLockHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (slowMQLockHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "set" && (cmd.Args()[1] == RedisDelayedLockKey || cmd.Args()[1] == systemRelayLockKey) {
			time.Sleep(120 * time.Millisecond)
		}
		return next(ctx, cmd)
	}
}

// TestMQIdlePollDoesNotAcquireRedisLocks 验证没有到期消息时轮询不会触发 Redis 加锁慢日志。
func TestMQIdlePollDoesNotAcquireRedisLocks(t *testing.T) {
	mr := miniredis.RunT(t)
	rds, err := zeroredis.NewRedis(zeroredis.RedisConf{
		Host: mr.Addr(), Type: zeroredis.NodeType,
	}, zeroredis.WithHook(slowMQLockHook{}))
	require.NoError(t, err)
	pkgredis.SetRedis(rds)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	broker, err := NewRedisStreamBroker(Config{Driver: DriverRedis, DelayPollInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close(context.Background())) })
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.AutoMigrate(&OutboxRecord{}))
	require.NoError(t, ExecuteInTx(t.Context(), db, "test.outbox", "later", nil))
	require.NoError(t, db.Model(&OutboxRecord{}).Where("topic = ?", "test.outbox").
		Update("next_retry_at", time.Now().UTC().Add(time.Hour)).Error)
	_, err = mr.ZAdd(RedisDelayedZSetKey, float64(time.Now().Add(time.Hour).UnixMilli()), "future-message")
	require.NoError(t, err)

	capture := logger.CaptureForTest(t)
	relay := NewOutboxRelay(db, broker, OutboxRelayOptions{LockKey: systemRelayLockKey, BatchSize: 2})

	t.Run("delayed queue", func(t *testing.T) {
		broker.delaySched.drainRedisDue(time.Now().UTC())
		if strings.Contains(capture.Raw(), "slowcall on executing: set "+RedisDelayedLockKey) {
			t.Error("延迟队列没有到期消息，仍然产生了 Redis 加锁慢日志")
		}
	})
	t.Run("outbox relay", func(t *testing.T) {
		sent, err := relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, sent)
		if strings.Contains(capture.Raw(), "slowcall on executing: set "+systemRelayLockKey) {
			t.Error("事务发件箱没有到期消息，仍然产生了 Redis 加锁慢日志")
		}
	})
	t.Run("due outbox batch uses the lock", func(t *testing.T) {
		require.NoError(t, db.Model(&OutboxRecord{}).Where("topic = ?", "test.outbox").
			Update("next_retry_at", time.Now().UTC().Add(-time.Second)).Error)
		otherTenant := tenant.WithTenant(t.Context(), "100001")
		require.NoError(t, ExecuteInTx(otherTenant, db, "test.outbox", "now", nil))
		require.NoError(t, mr.Set(systemRelayLockKey, "other-relay"))
		sent, err := relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, sent)
		mr.Del(systemRelayLockKey)

		sent, err = relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Equal(t, 2, sent)
		sent, err = relay.ProcessPendingOnce(t.Context())
		require.NoError(t, err)
		require.Zero(t, sent)
	})
}

// TestRedisStreamBrokerFallbackDoesNotPollRedis 验证内存回退队列不扫描同一个 Redis 延迟队列。
func TestRedisStreamBrokerFallbackDoesNotPollRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr()})
	require.NoError(t, err)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	broker, err := NewRedisStreamBroker(Config{Driver: DriverRedis, DelayPollInterval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close(context.Background())) })
	require.Nil(t, broker.fallback.delaySched, "RedisStreamBroker 默认不应启动 fallback 延迟轮询")
	before := mr.CommandCount()
	broker.fallback.delaySched.drainRedisDue(time.Now().UTC())
	broker.fallback.ensureDelayScheduler().drainRedisDue(time.Now().UTC())
	require.Equal(t, before, mr.CommandCount(), "内存回退队列应由外层 Broker 负责 Redis 扫描")
}

func TestRedisStreamBroker_CloseInterruptsBlockingReadImmediately(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "close-interrupt-worker",
		BlockTimeout:      5 * time.Second,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	require.Nil(t, broker.fallback.delaySched, "默认不得启动 fallback 延迟调度协程")

	require.NoError(t, broker.Subscribe("blade.close.interrupt", func(ctx context.Context, msg Message) error {
		return nil
	}, WithGroup("close-interrupt-group")))

	// 等待消费协程进入 XReadGroup 阻塞期
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	require.NoError(t, broker.Close(context.Background()))
	require.Less(t, time.Since(start), 500*time.Millisecond, "Close 应通过 fetchCtx 立即中断 5s 阻塞读取")
}

type flakyDelayBroker struct {
	failRemaining atomic.Int32
	mu            sync.Mutex
	delivered     []Message
}

func (b *flakyDelayBroker) Publish(ctx context.Context, topic string, payload any, opts ...PublishOption) error {
	if !strings.HasSuffix(topic, DLQTopicSuffix) && b.failRemaining.Add(-1) >= 0 {
		return errors.New("simulated transient publish error")
	}
	msg, _, err := BuildMessage(ctx, topic, payload, opts...)
	if err != nil {
		return err
	}
	b.mu.Lock()
	b.delivered = append(b.delivered, msg)
	b.mu.Unlock()
	return nil
}

func (b *flakyDelayBroker) Subscribe(string, HandlerFunc, ...SubscribeOption) error { return nil }
func (b *flakyDelayBroker) Close(context.Context) error                             { return nil }

func (b *flakyDelayBroker) snapshot() []Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Message, len(b.delivered))
	copy(out, b.delivered)
	return out
}

func TestDelayScheduler_PublishFailureRetriesAndPreservesMetadata(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	broker := &flakyDelayBroker{}
	broker.failRemaining.Store(2)

	ds := newDelayScheduler(broker, time.Hour, true)
	defer ds.Stop()

	origTime := time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)
	pubCtx := tenant.WithTenant(context.Background(), "900001")
	pubCtx = trace.WithTraceID(pubCtx, "0123456789abcdef0123456789abcdef")
	origMsg, _, err := BuildMessage(pubCtx, "blade.delay.retry", "payload-1",
		WithKey("key-1"),
		WithHeaders(map[string]string{"x-custom": "v1"}),
		func(o *PublishOptions) {
			o.messageID = "delay-msg-orig-1"
			o.occurredAt = origTime
		},
	)
	require.NoError(t, err)

	require.NoError(t, ds.Schedule(pubCtx, origMsg, 0))

	// 第 1 次到期扫描：Publish 失败，消息绝不能丢失且 RetryCount 递增为 1
	ds.drainRedisDue(time.Now().UTC().Add(time.Millisecond))
	require.Empty(t, broker.snapshot())

	zCount, err := cli.ZCard(context.Background(), RedisDelayedZSetKey).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), zCount, "Publish 失败时延迟消息必须保留在 ZSet 中")

	rawMembers, err := cli.ZRange(context.Background(), RedisDelayedZSetKey, 0, -1).Result()
	require.NoError(t, err)
	require.Len(t, rawMembers, 1)
	var env delayedEnvelope
	require.NoError(t, json.Unmarshal([]byte(rawMembers[0]), &env))
	assert.Equal(t, 1, env.RetryCount)

	// 第 2 次失败
	ds.drainRedisDue(env.DeliverAt.Add(time.Millisecond))
	require.Empty(t, broker.snapshot())
	rawMembers, err = cli.ZRange(context.Background(), RedisDelayedZSetKey, 0, -1).Result()
	require.NoError(t, err)
	require.Len(t, rawMembers, 1)
	require.NoError(t, json.Unmarshal([]byte(rawMembers[0]), &env))
	assert.Equal(t, 2, env.RetryCount)

	// 第 3 次成功投递并从 ZSet 删除，且保留原 ID、OccurredAt、TenantID、TraceID 与 Headers
	ds.drainRedisDue(env.DeliverAt.Add(time.Millisecond))
	delivered := broker.snapshot()
	require.Len(t, delivered, 1)
	assert.Equal(t, "delay-msg-orig-1", delivered[0].ID)
	assert.True(t, origTime.Equal(delivered[0].OccurredAt))
	assert.Equal(t, "900001", delivered[0].TenantID)
	assert.Equal(t, "0123456789abcdef0123456789abcdef", delivered[0].TraceID)
	assert.Equal(t, "v1", delivered[0].Headers["x-custom"])

	zCount, err = cli.ZCard(context.Background(), RedisDelayedZSetKey).Result()
	require.NoError(t, err)
	assert.Zero(t, zCount, "Publish 成功后应从 ZSet 移除条目")
}

func TestDelayScheduler_ExceedsMaxRetriesMovesToDLQAndRemovesCorruptEntry(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	// 注入一条已达重试上限与一条损坏 JSON
	_, err = mr.ZAdd(RedisDelayedZSetKey, 1, "{broken-json-entry")
	require.NoError(t, err)

	broker := &flakyDelayBroker{}
	broker.failRemaining.Store(10)
	ds := newDelayScheduler(broker, time.Hour, true)
	defer ds.Stop()

	msg, _, err := BuildMessage(context.Background(), "blade.delay.dead", "dead-delay")
	require.NoError(t, err)
	rawEnv, err := json.Marshal(delayedEnvelope{
		Message:    msg,
		DeliverAt:  time.Now().UTC().Add(-time.Second),
		RetryCount: defaultDelayedMaxRetries,
	})
	require.NoError(t, err)
	_, err = mr.ZAdd(RedisDelayedZSetKey, 2, string(rawEnv))
	require.NoError(t, err)

	ds.drainRedisDue(time.Now().UTC())

	zCount, err := cli.ZCard(context.Background(), RedisDelayedZSetKey).Result()
	require.NoError(t, err)
	assert.Zero(t, zCount, "损坏成员与已转 DLQ 成员均应从 ZSet 清理")

	delivered := broker.snapshot()
	require.Len(t, delivered, 1)
	assert.Equal(t, "blade.delay.dead"+DLQTopicSuffix, delivered[0].Topic)
	assert.Equal(t, "blade.delay.dead", delivered[0].Headers[HeaderOriginalTopic])
	assert.Equal(t, "6", delivered[0].Headers[HeaderRetryCount])
}
