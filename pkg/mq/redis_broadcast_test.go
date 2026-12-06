package mq

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func TestRedisStreamBroker_Broadcast_NoHistoryReplay(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.broadcast.no-replay"

	// 预先向流中写入历史消息
	publisher, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-publisher",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = publisher.Close(context.Background()) }()

	for i := 0; i < 5; i++ {
		require.NoError(t, publisher.Publish(context.Background(), topic, fmt.Sprintf("history-%d", i)))
	}

	// 启动新实例订阅广播，不应收到任何历史消息
	subscriber, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-gateway",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = subscriber.Close(context.Background()) }()

	received := make(chan string, 10)
	require.NoError(t, subscriber.Subscribe(topic, func(ctx context.Context, msg Message) error {
		received <- string(msg.Payload)
		return nil
	}, WithBroadcast()))

	// 等待几个轮询周期确认无历史重放
	time.Sleep(80 * time.Millisecond)
	require.Empty(t, received, "新广播订阅者不应重放订阅前已存在的历史消息")

	// 发布一条新消息，应准确收到
	require.NoError(t, publisher.Publish(context.Background(), topic, "live-msg-1"))
	select {
	case got := <-received:
		assert.Equal(t, "live-msg-1", got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for new broadcast message")
	}
	assert.Empty(t, received)
}

func TestRedisStreamBroker_Broadcast_MultiInstanceFanoutAndContextPropagation(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	tp, err := trace.InitTracer(trace.Config{ServiceName: "test-mq-broadcast"})
	require.NoError(t, err)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	mr := miniredis.RunT(t)
	_, err = pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.broadcast.fanout"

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

	type observedMsg struct {
		ID       string
		Payload  string
		TenantID string
		TraceID  string
	}
	ch1 := make(chan observedMsg, 4)
	ch2 := make(chan observedMsg, 4)

	require.NoError(t, gw1.Subscribe(topic, func(ctx context.Context, msg Message) error {
		ch1 <- observedMsg{
			ID:       msg.ID,
			Payload:  string(msg.Payload),
			TenantID: tenant.FromTenant(ctx),
			TraceID:  trace.TraceIDFromContext(ctx),
		}
		return nil
	}, WithBroadcast()))

	require.NoError(t, gw2.Subscribe(topic, func(ctx context.Context, msg Message) error {
		ch2 <- observedMsg{
			ID:       msg.ID,
			Payload:  string(msg.Payload),
			TenantID: tenant.FromTenant(ctx),
			TraceID:  trace.TraceIDFromContext(ctx),
		}
		return nil
	}, WithBroadcast()))

	pubCtx := tenant.WithTenant(context.Background(), "666888")
	pubCtx, span := trace.StartSpan(pubCtx, "broadcast-rbac-invalidate")
	expectedTraceID := trace.TraceIDFromContext(pubCtx)
	require.NotEmpty(t, expectedTraceID)

	require.NoError(t, gw1.Publish(pubCtx, topic, "invalidate-rbac"))
	span.End()

	var m1, m2 observedMsg
	select {
	case m1 = <-ch1:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gateway-1 broadcast message")
	}
	select {
	case m2 = <-ch2:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gateway-2 broadcast message")
	}

	assert.Equal(t, "invalidate-rbac", m1.Payload)
	assert.Equal(t, "666888", m1.TenantID)
	assert.Equal(t, expectedTraceID, m1.TraceID)
	assert.NotEmpty(t, m1.ID)
	assert.Equal(t, m1, m2, "多实例广播收到的消息 ID、载荷、租户与 TraceID 应完全一致")
}

func TestRedisStreamBroker_Broadcast_ZeroConsumerGroupLeak(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.broadcast.zero-groups"
	streamKey := RedisStreamKeyPrefix + topic

	// 模拟多次网关实例滚动重启与广播订阅/关闭
	for i := 0; i < 4; i++ {
		broker, bErr := NewRedisStreamBroker(Config{
			Driver:            DriverRedis,
			ServiceName:       "service-gateway",
			BlockTimeout:      20 * time.Millisecond,
			DelayPollInterval: time.Hour,
		})
		require.NoError(t, bErr)

		got := make(chan struct{}, 1)
		require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
			select {
			case got <- struct{}{}:
			default:
			}
			return nil
		}, WithBroadcast()))

		require.NoError(t, broker.Publish(context.Background(), topic, fmt.Sprintf("ping-%d", i)))
		select {
		case <-got:
		case <-time.After(2 * time.Second):
			t.Fatalf("iteration %d timed out waiting for broadcast message", i)
		}
		require.NoError(t, broker.Close(context.Background()))
	}

	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	groups, err := cli.XInfoGroups(context.Background(), streamKey).Result()
	require.NoError(t, err)
	assert.Empty(t, groups, "广播模式不应在 Redis Stream 创建任何消费组")
}

func TestRedisStreamBroker_Broadcast_NoRaceOnImmediatePublishAfterSubscribe(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	// 重复多轮验证空流与非空流在 Subscribe 返回后立即 Publish 首条消息绝不丢失
	for round := 0; round < 5; round++ {
		topic := fmt.Sprintf("blade.broadcast.immediate.%d", round)
		if round%2 == 1 {
			seedBroker, sErr := NewRedisStreamBroker(Config{
				Driver:            DriverRedis,
				ServiceName:       "service-seed",
				BlockTimeout:      20 * time.Millisecond,
				DelayPollInterval: time.Hour,
			})
			require.NoError(t, sErr)
			require.NoError(t, seedBroker.Publish(context.Background(), topic, "old-history"))
			require.NoError(t, seedBroker.Close(context.Background()))
		}

		broker, bErr := NewRedisStreamBroker(Config{
			Driver:            DriverRedis,
			ServiceName:       "service-gateway",
			BlockTimeout:      20 * time.Millisecond,
			DelayPollInterval: time.Hour,
		})
		require.NoError(t, bErr)

		const total = 5
		var count int32
		firstCh := make(chan string, total)
		require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
			atomic.AddInt32(&count, 1)
			firstCh <- string(msg.Payload)
			return nil
		}, WithBroadcast()))

		// Subscribe 返回后立刻连续 Publish
		for i := 0; i < total; i++ {
			require.NoError(t, broker.Publish(context.Background(), topic, fmt.Sprintf("msg-%d", i)))
		}

		require.Eventually(t, func() bool {
			return atomic.LoadInt32(&count) == total
		}, 2*time.Second, 10*time.Millisecond, "round %d 应完整收到 Subscribe 后立即发布的全部 %d 条消息", round, total)

		assert.Equal(t, "msg-0", <-firstCh)
		require.NoError(t, broker.Close(context.Background()))
	}
}

func TestRedisStreamBroker_Broadcast_LazyInitAndPanicIsolation(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	const topic = "blade.broadcast.lazy-panic"

	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverAuto,
		ServiceName:       "service-gateway",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	var attempts int32
	done := make(chan string, 1)
	require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
		cur := atomic.AddInt32(&attempts, 1)
		if cur == 1 {
			panic("simulated broadcast handler panic")
		}
		done <- string(msg.Payload)
		return nil
	}, WithBroadcast(), WithMaxRetries(1), WithRetryBackoff(5*time.Millisecond)))

	// 延迟初始化 Redis
	mr := miniredis.RunT(t)
	_, err = pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	// 等待协程完成延迟定锚并发送消息
	require.Eventually(t, func() bool {
		return broker.resolveRedisClient() != nil
	}, time.Second, 10*time.Millisecond)
	time.Sleep(60 * time.Millisecond)

	require.NoError(t, broker.Publish(context.Background(), topic, "recovered-after-panic"))
	select {
	case got := <-done:
		assert.Equal(t, "recovered-after-panic", got)
		assert.Equal(t, int32(2), atomic.LoadInt32(&attempts))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for lazy-init broadcast message after panic recovery")
	}
}
