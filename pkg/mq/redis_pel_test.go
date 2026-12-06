package mq

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

type dlqFailHook struct {
	fail atomic.Bool
}

func (h *dlqFailHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *dlqFailHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *dlqFailHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.fail.Load() && cmd.Name() == "xadd" {
			args := cmd.Args()
			if len(args) > 1 {
				if key, ok := args[1].(string); ok && len(key) > 4 && key[len(key)-4:] == DLQTopicSuffix {
					return errors.New("simulated dlq xadd failure")
				}
			}
		}
		return next(ctx, cmd)
	}
}

func TestConfig_PELDefaults(t *testing.T) {
	cfg := Config{}
	cfg.applyDefaults()

	assert.Equal(t, 30*time.Second, cfg.PendingIdleTimeout)
	assert.Equal(t, 5*time.Second, cfg.ReclaimInterval)
	assert.Equal(t, 16, cfg.ReclaimBatchSize)
	assert.Equal(t, 0, cfg.MaxDeliveries)
}

func TestRedisStreamBroker_Queue_PELReclaimOnConsumerCrash(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	now := time.Now().UTC()
	mr.SetTime(now)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.pel.reclaim"
	const group = "order-workers"
	streamKey := RedisStreamKeyPrefix + topic

	// 消费者 1 消费时模拟慢处理并在停机取消后崩溃退出（不 ACK）
	b1, err := NewRedisStreamBroker(Config{
		Driver:             DriverRedis,
		ServiceName:        "worker-1",
		BlockTimeout:       20 * time.Millisecond,
		DelayPollInterval:  time.Hour,
		PendingIdleTimeout: 30 * time.Millisecond,
		ReclaimInterval:    time.Hour,
	})
	require.NoError(t, err)

	started := make(chan struct{}, 1)
	require.NoError(t, b1.Subscribe(topic, func(ctx context.Context, msg Message) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}, WithGroup(group), WithMaxRetries(0)))

	require.NoError(t, b1.Publish(context.Background(), topic, "crash-payload-1"))

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for consumer 1 to pick up message")
	}

	// 短超时关闭 b1，强制取消 consumeCtx，使消息保留在 PEL 中
	closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	closeErr := b1.Close(closeCtx)
	if closeErr != nil {
		require.ErrorIs(t, closeErr, context.DeadlineExceeded)
	}

	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	pendBefore, err := cli.XPending(context.Background(), streamKey, group).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), pendBefore.Count, "消费者崩溃未 ACK 时消息应保留在 PEL")

	// 推进时间超过 PendingIdleTimeout，启动同组消费者 2 通过 XAUTOCLAIM 接管
	now = now.Add(100 * time.Millisecond)
	mr.SetTime(now)

	b2, err := NewRedisStreamBroker(Config{
		Driver:             DriverRedis,
		ServiceName:        "worker-2",
		BlockTimeout:       20 * time.Millisecond,
		DelayPollInterval:  time.Hour,
		PendingIdleTimeout: 30 * time.Millisecond,
		ReclaimInterval:    20 * time.Millisecond,
		ReclaimBatchSize:   8,
	})
	require.NoError(t, err)
	defer func() { _ = b2.Close(context.Background()) }()

	recovered := make(chan string, 1)
	require.NoError(t, b2.Subscribe(topic, func(ctx context.Context, msg Message) error {
		recovered <- string(msg.Payload)
		return nil
	}, WithGroup(group), WithMaxRetries(0)))

	select {
	case got := <-recovered:
		assert.Equal(t, "crash-payload-1", got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for consumer 2 to reclaim PEL message")
	}

	require.Eventually(t, func() bool {
		p, pErr := cli.XPending(context.Background(), streamKey, group).Result()
		return pErr == nil && p.Count == 0
	}, 2*time.Second, 10*time.Millisecond, "消费者 2 接管处理成功后应完成 XACK")
}

func TestRedisStreamBroker_Queue_SafeConditionalAck_DLQFailure(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	now := time.Now().UTC()
	mr.SetTime(now)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.pel.dlq-fail"
	const group = "dlq-fail-group"
	streamKey := RedisStreamKeyPrefix + topic

	broker, err := NewRedisStreamBroker(Config{
		Driver:             DriverRedis,
		ServiceName:        "dlq-worker",
		BlockTimeout:       20 * time.Millisecond,
		DelayPollInterval:  time.Hour,
		PendingIdleTimeout: 30 * time.Millisecond,
		ReclaimInterval:    25 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	// 先解析自管客户端并挂载模拟 DLQ 写入失败的 Hook
	cli := broker.resolveRedisClient()
	require.NotNil(t, cli)
	hook := &dlqFailHook{}
	hook.fail.Store(true)
	cli.(*redis.Client).AddHook(hook)

	var attempts atomic.Int32
	require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
		attempts.Add(1)
		return errors.New("downstream error")
	}, WithGroup(group), WithMaxRetries(0)))

	require.NoError(t, broker.Publish(context.Background(), topic, "dlq-retry-msg"))

	require.Eventually(t, func() bool {
		return attempts.Load() >= 1
	}, 2*time.Second, 10*time.Millisecond)
	time.Sleep(50 * time.Millisecond)

	// DLQ 转发失败时严禁 XACK，消息必须仍留在 PEL 中
	inspectCli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = inspectCli.Close() }()

	pend, err := inspectCli.XPending(context.Background(), streamKey, group).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), pend.Count, "DLQ 转发失败时严禁调用 XACK")

	// 恢复 DLQ 写入并推进时间触发 XAUTOCLAIM 回收，此时 DLQ 成功后应 XACK
	hook.fail.Store(false)
	now = now.Add(100 * time.Millisecond)
	mr.SetTime(now)

	require.Eventually(t, func() bool {
		p, pErr := inspectCli.XPending(context.Background(), streamKey, group).Result()
		return pErr == nil && p.Count == 0
	}, 2*time.Second, 10*time.Millisecond, "DLQ 恢复转发成功后应执行 XACK 清空 PEL")
}

func TestRedisStreamBroker_Queue_PoisonPillExceedsMaxDeliveries(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	now := time.Now().UTC()
	mr.SetTime(now)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.pel.poison"
	const group = "poison-group"
	streamKey := RedisStreamKeyPrefix + topic

	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	// 预先制造一条累计投递次数已达到 2 次（即将超 MaxDeliveries=2）的 PEL 消息
	pubBroker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "poison-pub",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = pubBroker.Close(context.Background()) }()

	require.NoError(t, cli.XGroupCreateMkStream(context.Background(), streamKey, group, "0").Err())
	require.NoError(t, pubBroker.Publish(context.Background(), topic, "toxic-payload", WithKey("poison-key")))

	// 第 1 次投递给已挂掉的消费者 dead-1
	res, err := cli.XReadGroup(context.Background(), &redis.XReadGroupArgs{
		Group:    group,
		Consumer: "dead-1",
		Streams:  []string{streamKey, ">"},
		Count:    1,
	}).Result()
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.Len(t, res[0].Messages, 1)

	// 第 2 次重领给 dead-2，同样未 ACK
	now = now.Add(100 * time.Millisecond)
	mr.SetTime(now)
	claimed, _, err := cli.XAutoClaim(context.Background(), &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    group,
		Consumer: "dead-2",
		MinIdle:  10 * time.Millisecond,
		Start:    "0-0",
		Count:    1,
	}).Result()
	require.NoError(t, err)
	require.Len(t, claimed, 1)

	// 再推进空闲时间，健康消费者 (MaxDeliveries=2) 通过 XAUTOCLAIM 认领时 deliveryCount=3 > 2
	now = now.Add(100 * time.Millisecond)
	mr.SetTime(now)

	dlqCh := make(chan Message, 1)
	require.NoError(t, pubBroker.Subscribe(topic+DLQTopicSuffix, func(ctx context.Context, msg Message) error {
		dlqCh <- msg
		return nil
	}, WithGroup("poison-dlq-watcher")))

	healthyBroker, err := NewRedisStreamBroker(Config{
		Driver:             DriverRedis,
		ServiceName:        "healthy-worker",
		BlockTimeout:       20 * time.Millisecond,
		DelayPollInterval:  time.Hour,
		PendingIdleTimeout: 30 * time.Millisecond,
		ReclaimInterval:    20 * time.Millisecond,
		MaxDeliveries:      2,
	})
	require.NoError(t, err)
	defer func() { _ = healthyBroker.Close(context.Background()) }()

	var businessCalls atomic.Int32
	require.NoError(t, healthyBroker.Subscribe(topic, func(ctx context.Context, msg Message) error {
		businessCalls.Add(1)
		return nil
	}, WithGroup(group), WithMaxRetries(0)))

	select {
	case dlqMsg := <-dlqCh:
		assert.Equal(t, int32(0), businessCalls.Load(), "超 MaxDeliveries 的毒丸消息应跳过业务 Handler 直接进 DLQ")
		assert.Equal(t, "toxic-payload", string(dlqMsg.Payload))
		assert.Equal(t, topic, dlqMsg.Headers[HeaderOriginalTopic])
		assert.Contains(t, dlqMsg.Headers[HeaderDeadReason], "max deliveries exceeded")
		assert.Equal(t, "3", dlqMsg.Headers[HeaderRetryCount])
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for poison pill message in DLQ")
	}

	require.Eventually(t, func() bool {
		p, pErr := cli.XPending(context.Background(), streamKey, group).Result()
		return pErr == nil && p.Count == 0
	}, 2*time.Second, 10*time.Millisecond, "毒丸转发 DLQ 成功后应执行 XACK")
}

func TestRedisStreamBroker_Queue_ConditionalDelConsumer(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	now := time.Now().UTC()
	mr.SetTime(now)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	// 场景 1：正常排空（Pending == 0），退出前应删除消费者防止孤儿消费者名堆积
	t.Run("zero pending deletes consumer", func(t *testing.T) {
		const topic = "blade.pel.delconsumer.zero"
		const group = "clean-exit-group"
		streamKey := RedisStreamKeyPrefix + topic

		broker, bErr := NewRedisStreamBroker(Config{
			Driver:            DriverRedis,
			ServiceName:       "clean-worker",
			BlockTimeout:      20 * time.Millisecond,
			DelayPollInterval: time.Hour,
		})
		require.NoError(t, bErr)

		done := make(chan struct{}, 1)
		require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
			time.Sleep(40 * time.Millisecond)
			select {
			case done <- struct{}{}:
			default:
			}
			return nil
		}, WithGroup(group)))

		require.NoError(t, broker.Publish(context.Background(), topic, "drain-me"))
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for message")
		}

		// Close 给足预算，等待在途与 XACK 完成后退组
		require.NoError(t, broker.Close(context.Background()))

		consumers, cErr := cli.XInfoConsumers(context.Background(), streamKey, group).Result()
		require.NoError(t, cErr)
		assert.Empty(t, consumers, "零 Pending 正常退出后应清理自身消费者名")
	})

	// 场景 2：存在未 ACK Pending 时强制退出，严禁调用 XGROUP DELCONSUMER
	t.Run("non-zero pending preserves consumer and PEL", func(t *testing.T) {
		const topic = "blade.pel.delconsumer.nonzero"
		const group = "dirty-exit-group"
		streamKey := RedisStreamKeyPrefix + topic

		broker, bErr := NewRedisStreamBroker(Config{
			Driver:            DriverRedis,
			ServiceName:       "dirty-worker",
			BlockTimeout:      20 * time.Millisecond,
			DelayPollInterval: time.Hour,
		})
		require.NoError(t, bErr)

		started := make(chan struct{}, 1)
		require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		}, WithGroup(group), WithMaxRetries(0)))

		require.NoError(t, broker.Publish(context.Background(), topic, fmt.Sprintf("stuck-%d", 1)))
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for slow handler to start")
		}

		closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()
		closeErr := broker.Close(closeCtx)
		if closeErr != nil {
			require.ErrorIs(t, closeErr, context.DeadlineExceeded)
		}

		pend, pErr := cli.XPending(context.Background(), streamKey, group).Result()
		require.NoError(t, pErr)
		assert.Equal(t, int64(1), pend.Count, "存在未 ACK 消息退出时绝不能通过 DELCONSUMER 抹除 PEL")

		consumers, cErr := cli.XInfoConsumers(context.Background(), streamKey, group).Result()
		require.NoError(t, cErr)
		require.Len(t, consumers, 1, "存在未 ACK 消息时应保留消费者及其 PEL 条目")
		assert.Equal(t, int64(1), consumers[0].Pending)
	})
}
