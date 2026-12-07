package mq

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
)

func scrapeCollectorMetrics(t *testing.T, c *metrics.Collector) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	c.Handler()(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	return rec.Body.String()
}

func TestConfig_StreamMaxLenDefaultAndOverride(t *testing.T) {
	cfg := Config{}
	cfg.applyDefaults()
	assert.Equal(t, int64(50000), cfg.StreamMaxLen)

	custom := Config{StreamMaxLen: 2048}
	custom.applyDefaults()
	assert.Equal(t, int64(2048), custom.StreamMaxLen)
}

func TestMQ_MetricsIntegration_PublishConsumeBacklogAndLowCardinality(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	now := time.Now().UTC()
	mr.SetTime(now)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	collector := metrics.NewCollector()

	const topicOK = "blade.metrics.ok"
	const topicFail = "blade.metrics.fail"
	const group = "metrics-group"

	broker, err := NewRedisStreamBroker(Config{
		Driver:             DriverRedis,
		ServiceName:        "service-metrics-test",
		BlockTimeout:       20 * time.Millisecond,
		DelayPollInterval:  time.Hour,
		PendingIdleTimeout: 30 * time.Millisecond,
		ReclaimInterval:    25 * time.Millisecond,
		Metrics:            collector,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	// 1. 发布成功与失败（空 Topic 触发 error 计数）
	ctx := tenant.WithTenant(context.Background(), "tenant-secret-999")
	ctx = trace.WithTraceID(ctx, "trace-secret-abcdef")

	okDone := make(chan struct{}, 1)
	require.NoError(t, broker.Subscribe(topicOK, func(ctx context.Context, msg Message) error {
		select {
		case okDone <- struct{}{}:
		default:
		}
		return nil
	}, WithGroup(group)))

	require.NoError(t, broker.Publish(ctx, topicOK, "ok-body"))
	assert.ErrorIs(t, broker.Publish(ctx, "   ", "bad-topic"), ErrEmptyTopic)

	select {
	case <-okDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for topicOK message")
	}

	// 2. 消费 Panic -> 重试 -> 最终进 DLQ
	var failCalls atomic.Int32
	dlqDone := make(chan struct{}, 1)
	require.NoError(t, broker.Subscribe(topicFail+DLQTopicSuffix, func(ctx context.Context, msg Message) error {
		select {
		case dlqDone <- struct{}{}:
		default:
		}
		return nil
	}, WithGroup("dlq-watcher")))

	require.NoError(t, broker.Subscribe(topicFail, func(ctx context.Context, msg Message) error {
		if failCalls.Add(1) == 1 {
			panic("injected consumer panic")
		}
		return errors.New("persistent error")
	}, WithGroup(group), WithMaxRetries(2), WithRetryBackoff(5*time.Millisecond)))

	require.NoError(t, broker.Publish(ctx, topicFail, "fail-body"))
	select {
	case <-dlqDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DLQ message")
	}

	// 3. 验证 PEL 回收指标（reclaimed）与 Stream length/pending 积压上报
	const topicReclaim = "blade.metrics.reclaim"
	streamReclaim := RedisStreamKeyPrefix + topicReclaim
	cli, err := pkgredis.NewUniversalClient()
	require.NoError(t, err)
	defer func() { _ = cli.Close() }()

	require.NoError(t, cli.XGroupCreateMkStream(context.Background(), streamReclaim, group, "0").Err())
	require.NoError(t, broker.Publish(ctx, topicReclaim, "orphan-msg"))
	_, err = cli.XReadGroup(context.Background(), &redis.XReadGroupArgs{
		Group:    group,
		Consumer: "dead-consumer",
		Streams:  []string{streamReclaim, ">"},
		Count:    1,
	}).Result()
	require.NoError(t, err)

	now = now.Add(100 * time.Millisecond)
	mr.SetTime(now)

	reclaimedDone := make(chan struct{}, 1)
	require.NoError(t, broker.Subscribe(topicReclaim, func(ctx context.Context, msg Message) error {
		select {
		case reclaimedDone <- struct{}{}:
		default:
		}
		return nil
	}, WithGroup(group)))

	select {
	case <-reclaimedDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reclaimed message")
	}

	require.Eventually(t, func() bool {
		body := scrapeCollectorMetrics(t, collector)
		return strings.Contains(body, `blade_mq_consume_total{mode="queue",result="reclaimed",service="service-metrics-test",topic="blade.metrics.reclaim"} 1`) &&
			strings.Contains(body, `blade_mq_stream_backlog{service="service-metrics-test",state="length",topic="blade.metrics.ok"} 1`) &&
			strings.Contains(body, `blade_mq_stream_backlog{service="service-metrics-test",state="pending",topic="blade.metrics.ok"} 0`)
	}, 2*time.Second, 15*time.Millisecond)

	body := scrapeCollectorMetrics(t, collector)
	assert.Contains(t, body, `blade_mq_publish_total{result="ok",service="service-metrics-test",topic="blade.metrics.ok"} 1`)
	assert.Contains(t, body, `blade_mq_publish_total{result="error",service="service-metrics-test",topic="unknown"} 1`)
	assert.Contains(t, body, `blade_mq_publish_total{result="ok",service="service-metrics-test",topic="blade.metrics.fail.dlq"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="ok",service="service-metrics-test",topic="blade.metrics.ok"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="panic",service="service-metrics-test",topic="blade.metrics.fail"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="retry",service="service-metrics-test",topic="blade.metrics.fail"} 1`)
	assert.Contains(t, body, `blade_mq_consume_total{mode="queue",result="dlq",service="service-metrics-test",topic="blade.metrics.fail"} 1`)
	assert.Contains(t, body, `blade_mq_consume_duration_seconds_count{mode="queue",service="service-metrics-test",topic="blade.metrics.ok"} 1`)

	// 验证严禁写入高基数动态标签
	assert.NotContains(t, body, "tenant-secret-999")
	assert.NotContains(t, body, "trace-secret-abcdef")
}

func TestRedisStreamBroker_StreamMaxLenCapacityAlertThrottledAndSanitized(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	capture := logger.CaptureForTest(t)

	collector := metrics.NewCollector()
	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-cap-alert",
		StreamMaxLen:      10,
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
		ReclaimInterval:   20 * time.Millisecond,
		Metrics:           collector,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	const topic = "blade.capacity.alert"
	const secretPayload = "sensitive_card_secret_payload_888"

	for i := 0; i < 8; i++ {
		require.NoError(t, broker.Publish(context.Background(), topic, secretPayload))
	}

	var consumed atomic.Int32
	require.NoError(t, broker.Subscribe(topic, func(ctx context.Context, msg Message) error {
		consumed.Add(1)
		return nil
	}, WithGroup("cap-group")))

	require.Eventually(t, func() bool {
		return consumed.Load() == 8 && strings.Contains(capture.Raw(), "approaching StreamMaxLen threshold")
	}, 2*time.Second, 15*time.Millisecond)

	// 等待多个 ReclaimInterval 巡检周期，确认默认 1 分钟节流窗口内仅输出 1 次告警
	time.Sleep(80 * time.Millisecond)

	var alertEntries []map[string]any
	for _, entry := range capture.Entries() {
		if entry[logger.FieldEvent] == "mq.redis.capacity.alert" {
			alertEntries = append(alertEntries, entry)
		}
	}
	require.Len(t, alertEntries, 1, "达到 80% 阈值告警应受节流控制")
	assert.Equal(t, "WARN", alertEntries[0][logger.FieldLevel])
	assert.Equal(t, "mq.redis", alertEntries[0][logger.FieldComponent])
	assert.Equal(t, true, alertEntries[0]["alert"])
	assert.Equal(t, float64(8), alertEntries[0]["xlen"])
	assert.Equal(t, float64(8), alertEntries[0]["threshold"])
	assert.Equal(t, float64(10), alertEntries[0]["max_len"])
	assert.NotContains(t, capture.Raw(), secretPayload, "容量告警日志严禁包含消息载荷")

	body := scrapeCollectorMetrics(t, collector)
	assert.Contains(t, body, `blade_mq_stream_backlog{service="service-cap-alert",state="length",topic="blade.capacity.alert"} 8`)
}
