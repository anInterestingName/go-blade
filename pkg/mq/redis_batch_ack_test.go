package mq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/pkg/logger"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

type xackRecorderHook struct {
	mu      sync.Mutex
	calls   [][]string
	failDLQ atomic.Bool
}

func (h *xackRecorderHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *xackRecorderHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *xackRecorderHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.failDLQ.Load() && cmd.Name() == "xadd" {
			args := cmd.Args()
			if len(args) > 1 {
				if key, ok := args[1].(string); ok && strings.HasSuffix(key, DLQTopicSuffix) {
					return errors.New("simulated dlq xadd failure")
				}
			}
		}
		if cmd.Name() == "xack" {
			args := cmd.Args()
			// XACK key group id [id ...]
			if len(args) > 3 {
				ids := make([]string, 0, len(args)-3)
				for _, arg := range args[3:] {
					ids = append(ids, fmt.Sprint(arg))
				}
				h.mu.Lock()
				h.calls = append(h.calls, ids)
				h.mu.Unlock()
			}
		}
		return next(ctx, cmd)
	}
}

func (h *xackRecorderHook) snapshot() [][]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([][]string, len(h.calls))
	for i, c := range h.calls {
		cp := make([]string, len(c))
		copy(cp, c)
		out[i] = cp
	}
	return out
}

func TestRedisStreamBroker_Queue_BatchXAckMergesMultipleMessages(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.batch.ack.merge"
	const group = "batch-ack-group"
	streamKey := RedisStreamKeyPrefix + topic

	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "batch-ack-worker",
		BlockTimeout:      50 * time.Millisecond,
		DelayPollInterval: time.Hour,
		ReclaimInterval:   time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	cli := broker.resolveRedisClient()
	require.NotNil(t, cli)
	hook := &xackRecorderHook{}
	cli.(*redis.Client).AddHook(hook)

	const total = 5
	for i := 0; i < total; i++ {
		require.NoError(t, broker.Publish(context.Background(), topic, fmt.Sprintf("msg-%d", i)))
	}

	var handled atomic.Int32
	require.NoError(t, broker.Subscribe(topic, func(_ context.Context, _ Message) error {
		handled.Add(1)
		return nil
	}, WithGroup(group)))

	require.Eventually(t, func() bool {
		return handled.Load() == total && len(hook.snapshot()) == 1
	}, 2*time.Second, 10*time.Millisecond)

	calls := hook.snapshot()
	require.Len(t, calls, 1, "单批 5 条消息应合并为 1 次 XAck 调用")
	assert.Len(t, calls[0], total, "单次 XAck 应携带全部 5 条消息 ID")

	inspectCli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = inspectCli.Close() }()

	pend, err := inspectCli.XPending(context.Background(), streamKey, group).Result()
	require.NoError(t, err)
	assert.Zero(t, pend.Count)
}

func TestRedisStreamBroker_Queue_BatchXAckOnPartialFailureAndCancel(t *testing.T) {
	t.Run("partial_failure_still_batch_acks_succeeded_ids", func(t *testing.T) {
		pkgredis.SetRedis(nil)
		t.Cleanup(func() { pkgredis.SetRedis(nil) })

		mr := miniredis.RunT(t)
		_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
		require.NoError(t, err)

		const topic = "blade.batch.ack.partial"
		const group = "batch-partial-group"
		streamKey := RedisStreamKeyPrefix + topic

		broker, err := NewRedisStreamBroker(Config{
			Driver:            DriverRedis,
			ServiceName:       "batch-partial-worker",
			BlockTimeout:      50 * time.Millisecond,
			DelayPollInterval: time.Hour,
			ReclaimInterval:   time.Hour,
		})
		require.NoError(t, err)
		defer func() { _ = broker.Close(context.Background()) }()

		cli := broker.resolveRedisClient()
		require.NotNil(t, cli)
		hook := &xackRecorderHook{}
		hook.failDLQ.Store(true)
		cli.(*redis.Client).AddHook(hook)

		const total = 5
		for i := 0; i < total; i++ {
			require.NoError(t, broker.Publish(context.Background(), topic, fmt.Sprintf("item-%d", i)))
		}

		var processed atomic.Int32
		require.NoError(t, broker.Subscribe(topic, func(_ context.Context, msg Message) error {
			defer processed.Add(1)
			if string(msg.Payload) == "item-2" {
				return errors.New("simulated mid-batch consume failure")
			}
			return nil
		}, WithGroup(group), WithMaxRetries(0)))

		require.Eventually(t, func() bool {
			return processed.Load() == total && len(hook.snapshot()) == 1
		}, 2*time.Second, 10*time.Millisecond)

		calls := hook.snapshot()
		require.Len(t, calls, 1, "部分失败批次应通过单次 XAck 确认其余成功消息")
		assert.Len(t, calls[0], total-1, "失败消息不得加入 XAck，仅确认其余 4 条成功消息")

		inspectCli, err := pkgredis.NewUniversalClient()
		require.NoError(t, err)
		defer func() { _ = inspectCli.Close() }()

		pend, err := inspectCli.XPending(context.Background(), streamKey, group).Result()
		require.NoError(t, err)
		assert.Equal(t, int64(1), pend.Count, "未 ACK 的失败消息应保留在 PEL")
	})

	t.Run("context_cancel_mid_batch_flushes_ack_via_defer", func(t *testing.T) {
		pkgredis.SetRedis(nil)
		t.Cleanup(func() { pkgredis.SetRedis(nil) })

		mr := miniredis.RunT(t)
		_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
		require.NoError(t, err)

		const topic = "blade.batch.ack.cancel"
		const group = "batch-cancel-group"
		streamKey := RedisStreamKeyPrefix + topic

		broker, err := NewRedisStreamBroker(Config{
			Driver:            DriverRedis,
			ServiceName:       "batch-cancel-worker",
			BlockTimeout:      50 * time.Millisecond,
			DelayPollInterval: time.Hour,
			ReclaimInterval:   time.Hour,
		})
		require.NoError(t, err)

		cli := broker.resolveRedisClient()
		require.NotNil(t, cli)
		hook := &xackRecorderHook{}
		cli.(*redis.Client).AddHook(hook)

		const total = 5
		for i := 0; i < total; i++ {
			require.NoError(t, broker.Publish(context.Background(), topic, fmt.Sprintf("cancel-%d", i)))
		}

		thirdStarted := make(chan struct{}, 1)
		var handledCount atomic.Int32
		require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, _ Message) error {
			n := handledCount.Add(1)
			if n <= 2 {
				return nil
			}
			select {
			case thirdStarted <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		}, WithGroup(group), WithMaxRetries(0)))

		select {
		case <-thirdStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for 3rd message in batch")
		}

		// 短超时触发 consumeCancel()，验证 defer flushAck() 仍在宽限期关闭主 cli 前批量确认前 2 条成功消息。
		closeCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		closeErr := broker.Close(closeCtx)
		if closeErr != nil {
			require.ErrorIs(t, closeErr, context.DeadlineExceeded)
		}

		calls := hook.snapshot()
		require.Len(t, calls, 1, "上下文取消退出批次时 defer flushAck 应执行 1 次批量 XAck")
		assert.Len(t, calls[0], 2, "已成功处理的 2 条消息 ID 应被批量 XAck")

		inspectCli, err := pkgredis.NewUniversalClient()
		require.NoError(t, err)
		defer func() { _ = inspectCli.Close() }()

		pend, err := inspectCli.XPending(context.Background(), streamKey, group).Result()
		require.NoError(t, err)
		assert.Equal(t, int64(3), pend.Count, "未完成及跳过的 3 条消息应保留在 PEL")
	})
}

func TestRedisStreamBroker_SubscribeBatch_PartialFailureAndDLQ(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.batch.subscribe.test"
	const group = "batch-sub-group"
	streamKey := RedisStreamKeyPrefix + topic
	dlqStreamKey := RedisStreamKeyPrefix + topic + DLQTopicSuffix

	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "batch-sub-worker",
		BlockTimeout:      30 * time.Millisecond,
		DelayPollInterval: time.Hour,
		ReclaimInterval:   time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	const total = 12
	for i := 0; i < total; i++ {
		require.NoError(t, broker.Publish(context.Background(), topic, fmt.Sprintf("rec-%02d", i)))
	}

	var batchCalls atomic.Int32
	var okCount atomic.Int32
	var poisonAttempts atomic.Int32
	require.NoError(t, broker.SubscribeBatch(topic, func(_ context.Context, msgs []Message) []error {
		batchCalls.Add(1)
		errs := make([]error, len(msgs))
		for i, msg := range msgs {
			if string(msg.Payload) == "rec-05" {
				poisonAttempts.Add(1)
				errs[i] = errors.New("poison pill record")
				continue
			}
			okCount.Add(1)
		}
		return errs
	}, WithGroup(group), WithBatchSize(100), WithMaxRetries(1), WithRetryBackoff(5*time.Millisecond)))

	inspectCli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = inspectCli.Close() }()

	require.Eventually(t, func() bool {
		pend, pErr := inspectCli.XPending(context.Background(), streamKey, group).Result()
		dlqLen, dErr := inspectCli.XLen(context.Background(), dlqStreamKey).Result()
		return pErr == nil && dErr == nil && okCount.Load() == total-1 && pend.Count == 0 && dlqLen == 1
	}, 3*time.Second, 15*time.Millisecond)

	// rec-05 重试 1 次（共 2 次），其余 11 条仅首轮成功并一次性批量 ACK
	assert.EqualValues(t, 2, poisonAttempts.Load())
	assert.LessOrEqual(t, batchCalls.Load(), int32(4))
}

func TestExecuteBatchWithOutcome_CanceledStillMarksSucceededForAck(t *testing.T) {
	capture := logger.CaptureForTest(t, logger.WithCaptureLevel("error"))

	broker := NewMemoryBroker(Config{ServiceName: "batch-cancel-outcome"})
	defer func() { _ = broker.Close(context.Background()) }()

	const topic = "blade.batch.outcome.cancel"
	var dlqCount atomic.Int32
	require.NoError(t, broker.Subscribe(topic+DLQTopicSuffix, func(_ context.Context, _ Message) error {
		dlqCount.Add(1)
		return nil
	}, WithGroup("dlq-watcher")))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	msgs := []Message{
		{ID: "m-0", Topic: topic, Payload: []byte("0")},
		{ID: "m-1", Topic: topic, Payload: []byte("1")},
		{ID: "m-2", Topic: topic, Payload: []byte("2")},
		{ID: "m-3", Topic: topic, Payload: []byte("3")},
	}
	subOpts := SubscribeOptions{
		Group:        "outcome-group",
		MaxRetries:   2,
		RetryBackoff: 5 * time.Millisecond,
	}

	var calls atomic.Int32
	outcomes := executeBatchWithOutcome(ctx, broker, msgs, subOpts, func(_ context.Context, batch []Message) []error {
		calls.Add(1)
		require.Len(t, batch, 4)
		cancel()
		return []error{nil, context.Canceled, nil, context.Canceled}
	})

	assert.Equal(t, []consumeOutcome{
		consumeOutcomeSuccess,
		consumeOutcomeAborted,
		consumeOutcomeSuccess,
		consumeOutcomeAborted,
	}, outcomes)
	assert.Equal(t, int32(1), calls.Load(), "上下文取消后不得触发重试")
	assert.Empty(t, capture.Raw(), "上下文取消导致的未完成条目不得记录错误日志")
	assert.Zero(t, dlqCount.Load(), "上下文取消后不得转入 DLQ")
}

func TestRedisStreamBroker_SubscribeBatch_CanceledAcksSucceededOnly(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	const topic = "blade.batch.subscribe.cancel"
	const group = "batch-sub-cancel-group"
	streamKey := RedisStreamKeyPrefix + topic
	dlqStreamKey := RedisStreamKeyPrefix + topic + DLQTopicSuffix

	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "batch-sub-cancel-worker",
		BlockTimeout:      30 * time.Millisecond,
		DelayPollInterval: time.Hour,
		ReclaimInterval:   time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	cli := broker.resolveRedisClient()
	require.NotNil(t, cli)
	hook := &xackRecorderHook{}
	cli.(*redis.Client).AddHook(hook)

	require.NoError(t, broker.Publish(context.Background(), topic, "ok-0"))
	require.NoError(t, broker.Publish(context.Background(), topic, "canceled-1"))

	handledCh := make(chan struct{}, 1)
	require.NoError(t, broker.SubscribeBatch(topic, func(_ context.Context, msgs []Message) []error {
		require.Len(t, msgs, 2)
		broker.consumeCancel()
		select {
		case handledCh <- struct{}{}:
		default:
		}
		return []error{nil, context.Canceled}
	}, WithGroup(group), WithBatchSize(10), WithMaxRetries(1), WithRetryBackoff(5*time.Millisecond)))

	select {
	case <-handledCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SubscribeBatch handler")
	}

	require.NoError(t, broker.Close(context.Background()))

	inspectCli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = inspectCli.Close() }()

	allEntries, err := inspectCli.XRange(context.Background(), streamKey, "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, allEntries, 2)

	calls := hook.snapshot()
	require.Len(t, calls, 1, "仅应对已成功条目执行一次 XAck")
	require.Len(t, calls[0], 1, "仅第 1 条成功消息应被 XAck")
	assert.Equal(t, allEntries[0].ID, calls[0][0], "XAck 应移除第 1 条成功消息")

	pend, err := inspectCli.XPending(context.Background(), streamKey, group).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), pend.Count, "未成功的第 2 条消息应保留在 PEL 中")

	pendingExt, err := inspectCli.XPendingExt(context.Background(), &redis.XPendingExtArgs{
		Stream: streamKey,
		Group:  group,
		Start:  "-",
		End:    "+",
		Count:  10,
	}).Result()
	require.NoError(t, err)
	require.Len(t, pendingExt, 1)
	assert.Equal(t, allEntries[1].ID, pendingExt[0].ID, "第 2 条未成功消息应保留在 PEL 中")

	dlqLen, err := inspectCli.XLen(context.Background(), dlqStreamKey).Result()
	require.NoError(t, err)
	assert.Zero(t, dlqLen, "上下文取消不得触发 DLQ 投递")
}
