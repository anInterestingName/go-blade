package mq

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/metrics"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func requireRealRedis7(t *testing.T) redis.UniversalClient {
	t.Helper()
	addr := strings.TrimSpace(os.Getenv("BLADE_TEST_REDIS_ADDR"))
	if addr == "" {
		t.Skip("BLADE_TEST_REDIS_ADDR is not set; skipping real Redis 7 integration test")
	}

	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	_, err := pkgredis.InitRedis(pkgredis.Config{
		Host:        addr,
		Type:        zeroredis.NodeType,
		Pass:        os.Getenv("BLADE_TEST_REDIS_PASS"),
		PingTimeout: 2 * time.Second,
	})
	require.NoError(t, err)

	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, cli.Ping(ctx).Err())
	return cli
}

func TestRealRedis7_BroadcastNoReplayFanoutAndZeroGroups(t *testing.T) {
	cli := requireRealRedis7(t)

	tp, err := trace.InitTracer(trace.Config{ServiceName: "test-real-redis7-broadcast"})
	require.NoError(t, err)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	topic := fmt.Sprintf("blade.it.broadcast.%d", time.Now().UnixNano())
	streamKey := RedisStreamKeyPrefix + topic
	t.Cleanup(func() {
		_ = cli.Del(context.Background(), streamKey, streamKey+DLQTopicSuffix).Err()
	})

	pub, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-system",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = pub.Close(context.Background()) }()

	// 预先写入历史消息，验证后续广播订阅者零历史重放
	for i := 0; i < 3; i++ {
		require.NoError(t, pub.Publish(context.Background(), topic, fmt.Sprintf("history-%d", i)))
	}

	gw1, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-gateway",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = gw1.Close(context.Background()) }()

	gw2, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-gateway",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = gw2.Close(context.Background()) }()

	type gotMsg struct {
		ID       string
		Payload  string
		TenantID string
		TraceID  string
	}
	ch1 := make(chan gotMsg, 4)
	ch2 := make(chan gotMsg, 4)

	require.NoError(t, gw1.Subscribe(topic, func(ctx context.Context, msg Message) error {
		ch1 <- gotMsg{
			ID:       msg.ID,
			Payload:  string(msg.Payload),
			TenantID: tenant.FromTenant(ctx),
			TraceID:  trace.TraceIDFromContext(ctx),
		}
		return nil
	}, WithBroadcast()))

	require.NoError(t, gw2.Subscribe(topic, func(ctx context.Context, msg Message) error {
		ch2 <- gotMsg{
			ID:       msg.ID,
			Payload:  string(msg.Payload),
			TenantID: tenant.FromTenant(ctx),
			TraceID:  trace.TraceIDFromContext(ctx),
		}
		return nil
	}, WithBroadcast()))

	time.Sleep(100 * time.Millisecond)
	require.Empty(t, ch1, "真实 Redis 7 广播订阅者不应重放历史消息")
	require.Empty(t, ch2, "真实 Redis 7 广播订阅者不应重放历史消息")

	pubCtx := tenant.WithTenant(context.Background(), "777888")
	pubCtx, span := trace.StartSpan(pubCtx, "real-redis7-broadcast")
	expectedTraceID := trace.TraceIDFromContext(pubCtx)
	require.NoError(t, pub.Publish(pubCtx, topic, "rbac-refresh-now"))
	span.End()

	var m1, m2 gotMsg
	select {
	case m1 = <-ch1:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for replica 1 on real Redis 7")
	}
	select {
	case m2 = <-ch2:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for replica 2 on real Redis 7")
	}

	assert.Equal(t, "rbac-refresh-now", m1.Payload)
	assert.Equal(t, "777888", m1.TenantID)
	assert.Equal(t, expectedTraceID, m1.TraceID)
	assert.Equal(t, m1, m2)

	require.NoError(t, gw1.Close(context.Background()))
	require.NoError(t, gw2.Close(context.Background()))

	groups, err := cli.XInfoGroups(context.Background(), streamKey).Result()
	require.NoError(t, err)
	assert.Empty(t, groups, "真实 Redis 7 广播流 XINFO GROUPS 必须为 0")
}

func TestRealRedis7_QueuePELReclaimPoisonPillAndSafeClose(t *testing.T) {
	cli := requireRealRedis7(t)

	topic := fmt.Sprintf("blade.it.queue.%d", time.Now().UnixNano())
	group := "it-workers"
	streamKey := RedisStreamKeyPrefix + topic
	dlqKey := streamKey + DLQTopicSuffix
	t.Cleanup(func() {
		_ = cli.Del(context.Background(), streamKey, dlqKey).Err()
	})

	// 1. 消费者 1 领取消息后因停机超时取消退出（未 ACK）
	b1, err := NewRedisStreamBroker(Config{
		Driver:             DriverRedis,
		ServiceName:        "it-worker-1",
		BlockTimeout:       20 * time.Millisecond,
		DelayPollInterval:  time.Hour,
		PendingIdleTimeout: 80 * time.Millisecond,
		ReclaimInterval:    time.Hour,
	})
	require.NoError(t, err)

	picked := make(chan struct{}, 1)
	require.NoError(t, b1.Subscribe(topic, func(ctx context.Context, msg Message) error {
		select {
		case picked <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}, WithGroup(group), WithMaxRetries(0)))

	require.NoError(t, b1.Publish(context.Background(), topic, "reclaim-payload"))
	select {
	case <-picked:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for worker 1 pickup")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_ = b1.Close(closeCtx)

	pend, err := cli.XPending(context.Background(), streamKey, group).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), pend.Count)

	consumersBefore, err := cli.XInfoConsumers(context.Background(), streamKey, group).Result()
	require.NoError(t, err)
	require.Len(t, consumersBefore, 1, "存在未 ACK Pending 退出时应保留消费者")

	// 2. 等待超过真实 PendingIdleTimeout，消费者 2 通过 XAUTOCLAIM 回收并安全 ACK
	time.Sleep(120 * time.Millisecond)

	b2, err := NewRedisStreamBroker(Config{
		Driver:             DriverRedis,
		ServiceName:        "it-worker-2",
		BlockTimeout:       20 * time.Millisecond,
		DelayPollInterval:  time.Hour,
		PendingIdleTimeout: 80 * time.Millisecond,
		ReclaimInterval:    30 * time.Millisecond,
		ReclaimBatchSize:   16,
	})
	require.NoError(t, err)

	recovered := make(chan string, 1)
	require.NoError(t, b2.Subscribe(topic, func(ctx context.Context, msg Message) error {
		recovered <- string(msg.Payload)
		return nil
	}, WithGroup(group), WithMaxRetries(0)))

	select {
	case got := <-recovered:
		assert.Equal(t, "reclaim-payload", got)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for worker 2 XAUTOCLAIM")
	}

	require.Eventually(t, func() bool {
		p, pErr := cli.XPending(context.Background(), streamKey, group).Result()
		return pErr == nil && p.Count == 0
	}, 3*time.Second, 20*time.Millisecond)

	require.NoError(t, b2.Close(context.Background()))

	consumersAfter, err := cli.XInfoConsumers(context.Background(), streamKey, group).Result()
	require.NoError(t, err)
	// b1 仍因历史未 ACK 时保留，b2 在零 Pending 正常退出后必须已被 DELCONSUMER 清理
	assert.Len(t, consumersAfter, 1)
	assert.Equal(t, consumersBefore[0].Name, consumersAfter[0].Name)
}

func TestRealRedis7_DelayedDeliveryAndMetrics(t *testing.T) {
	cli := requireRealRedis7(t)

	topic := fmt.Sprintf("blade.it.delay.%d", time.Now().UnixNano())
	streamKey := RedisStreamKeyPrefix + topic
	t.Cleanup(func() {
		_ = cli.Del(context.Background(), streamKey, RedisDelayedZSetKey, RedisDelayedLockKey).Err()
	})

	collector := metrics.NewCollector()
	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-it-delay",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: 20 * time.Millisecond,
		ReclaimInterval:   30 * time.Millisecond,
		Metrics:           collector,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	received := make(chan Message, 1)
	require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
		received <- msg
		return nil
	}, WithGroup("it-delay-group")))

	pubCtx := tenant.WithTenant(context.Background(), "888999")
	start := time.Now()
	require.NoError(t, broker.Publish(pubCtx, topic, "delayed-hello", WithDelay(80*time.Millisecond)))

	select {
	case msg := <-received:
		assert.Equal(t, "delayed-hello", string(msg.Payload))
		assert.Equal(t, "888999", msg.TenantID)
		assert.GreaterOrEqual(t, time.Since(start), 60*time.Millisecond)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for real Redis 7 delayed message")
	}

	require.Eventually(t, func() bool {
		zcard, zErr := cli.ZCard(context.Background(), RedisDelayedZSetKey).Result()
		return zErr == nil && zcard == 0
	}, 2*time.Second, 20*time.Millisecond)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	collector.Handler()(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()
	assert.Contains(t, body, `blade_mq_publish_total{result="ok",service="service-it-delay",topic="`+topic+`"}`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="ok",service="service-it-delay",topic="`+topic+`"}`)
}
