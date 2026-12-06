package mq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

type sampleOrderEvent struct {
	OrderNo string `json:"order_no"`
	Amount  int64  `json:"amount"`
}

func TestMemoryBroker_QueueAndBroadcastAndContextPropagation(t *testing.T) {
	pkgredis.SetRedis(nil)

	tp, err := trace.InitTracer(trace.Config{ServiceName: "test-mq-memory"})
	require.NoError(t, err)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	broker, err := NewBroker(Config{
		Driver:      DriverMemory,
		ServiceName: "service-order",
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	// 1. 验证同组竞争消费 (Queue 模式)：两个同属 "worker-group" 的订阅者合计只消费每条消息 1 次
	var groupTotal int32
	err = broker.Subscribe("blade.order.created", func(ctx context.Context, msg Message) error {
		atomic.AddInt32(&groupTotal, 1)
		return nil
	}, WithGroup("worker-group"))
	require.NoError(t, err)

	err = broker.Subscribe("blade.order.created", func(ctx context.Context, msg Message) error {
		atomic.AddInt32(&groupTotal, 1)
		return nil
	}, WithGroup("worker-group"))
	require.NoError(t, err)

	// 2. 验证广播模式 (WithBroadcast)：两个广播订阅者都能收到全量消息，且能还原 TenantID 和 TraceID
	var broadcast1Count, broadcast2Count int32
	receivedTenant := make(chan string, 1)
	receivedTrace := make(chan string, 1)

	err = broker.Subscribe("blade.cache.invalidate", func(ctx context.Context, msg Message) error {
		atomic.AddInt32(&broadcast1Count, 1)
		select {
		case receivedTenant <- tenant.FromTenant(ctx):
		default:
		}
		select {
		case receivedTrace <- trace.TraceIDFromContext(ctx):
		default:
		}
		return nil
	}, WithBroadcast())
	require.NoError(t, err)

	err = broker.Subscribe("blade.cache.invalidate", func(ctx context.Context, msg Message) error {
		atomic.AddInt32(&broadcast2Count, 1)
		return nil
	}, WithBroadcast())
	require.NoError(t, err)

	for i := 0; i < 6; i++ {
		require.NoError(t, broker.Publish(context.Background(), "blade.order.created", sampleOrderEvent{
			OrderNo: "ORD-1",
			Amount:  100,
		}))
	}

	pubCtx := tenant.WithTenant(context.Background(), "888888")
	pubCtx, span := trace.StartSpan(pubCtx, "publish-cache-event")
	expectedTraceID := trace.TraceIDFromContext(pubCtx)
	require.NotEmpty(t, expectedTraceID)

	require.NoError(t, broker.Publish(pubCtx, "blade.cache.invalidate", map[string]string{"role": "admin"}))
	span.End()

	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&groupTotal) == 6 &&
			atomic.LoadInt32(&broadcast1Count) == 1 &&
			atomic.LoadInt32(&broadcast2Count) == 1
	}, 2*time.Second, 10*time.Millisecond)

	assert.Equal(t, "888888", <-receivedTenant)
	assert.Equal(t, expectedTraceID, <-receivedTrace)
}

func TestMemoryBroker_RetryAndDLQAndPanicRecovery(t *testing.T) {
	pkgredis.SetRedis(nil)

	broker := NewMemoryBroker(Config{ServiceName: "test-dlq"})
	defer func() { _ = broker.Close(context.Background()) }()

	dlqCh := make(chan Message, 2)
	err := broker.Subscribe("blade.payment.charge.dlq", func(ctx context.Context, msg Message) error {
		dlqCh <- msg
		return nil
	})
	require.NoError(t, err)

	var attempts int32
	err = broker.Subscribe("blade.payment.charge", func(ctx context.Context, msg Message) error {
		cur := atomic.AddInt32(&attempts, 1)
		if cur == 1 {
			panic("unexpected nil pointer in payment handler")
		}
		return errors.New("gateway timeout")
	}, WithMaxRetries(2), WithRetryBackoff(5*time.Millisecond))
	require.NoError(t, err)

	require.NoError(t, broker.Publish(context.Background(), "blade.payment.charge", `{"order_id":99}`, WithKey("99")))

	select {
	case dlqMsg := <-dlqCh:
		assert.Equal(t, int32(3), atomic.LoadInt32(&attempts))
		assert.Equal(t, "blade.payment.charge", dlqMsg.Headers[HeaderOriginalTopic])
		assert.Contains(t, dlqMsg.Headers[HeaderDeadReason], "gateway timeout")
		assert.Equal(t, "2", dlqMsg.Headers[HeaderRetryCount])
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message in DLQ")
	}
}

func TestRedisStreamBroker_StreamAndDelayedDelivery(t *testing.T) {
	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	_, err = pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr()})
	require.NoError(t, err)
	defer pkgredis.SetRedis(nil)

	broker, err := NewBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-system",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: 15 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	receivedCh := make(chan sampleOrderEvent, 4)
	err = broker.Subscribe("blade.stream.orders", func(ctx context.Context, msg Message) error {
		var ev sampleOrderEvent
		if err := msg.DecodeJSON(&ev); err != nil {
			return err
		}
		receivedCh <- ev
		return nil
	}, WithGroup("order-consumers"))
	require.NoError(t, err)

	// 1. 测试即时 Redis Stream 消息
	require.NoError(t, broker.Publish(context.Background(), "blade.stream.orders", sampleOrderEvent{
		OrderNo: "NOW-001",
		Amount:  200,
	}))

	select {
	case ev := <-receivedCh:
		assert.Equal(t, "NOW-001", ev.OrderNo)
		assert.Equal(t, int64(200), ev.Amount)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for immediate redis stream message")
	}

	// 2. 测试基于 Redis ZSet 的分布式延迟消息
	start := time.Now()
	require.NoError(t, broker.Publish(context.Background(), "blade.stream.orders", sampleOrderEvent{
		OrderNo: "DELAY-002",
		Amount:  500,
	}, WithDelay(60*time.Millisecond)))

	select {
	case ev := <-receivedCh:
		assert.Equal(t, "DELAY-002", ev.OrderNo)
		assert.GreaterOrEqual(t, time.Since(start), 45*time.Millisecond)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delayed redis stream message")
	}
}

// TestNewBroker_UnregisteredKafkaDriverFailsClosed 验证未注册真实 Kafka 驱动时 fail-closed 返回明确错误，并保留 RegisterDriver 扩展机制。
func TestNewBroker_UnregisteredKafkaDriverFailsClosed(t *testing.T) {
	pkgredis.SetRedis(nil)

	broker, err := NewBroker(Config{
		Driver:      DriverKafka,
		ServiceName: "service-gateway",
		Kafka: KafkaConfig{
			Brokers:    []string{"127.0.0.1:9092"},
			Partitions: 4,
		},
	})
	require.ErrorIs(t, err, ErrUnsupportedDriver)
	require.Nil(t, broker)

	const customDriver = "custom-ext-test"
	custom := NewMemoryBroker(Config{ServiceName: "service-ext-test"})
	defer func() { _ = custom.Close(context.Background()) }()
	RegisterDriver(customDriver, func(Config) (Broker, error) {
		return custom, nil
	})
	got, err := NewBroker(Config{Driver: customDriver})
	require.NoError(t, err)
	assert.Same(t, custom, got)
}

type mockBusinessOrder struct {
	ID      int64  `gorm:"primaryKey"`
	OrderNo string `gorm:"size:64"`
}

func TestTransactionalOutbox_CommitAndRollback(t *testing.T) {
	pkgredis.SetRedis(nil)

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&mockBusinessOrder{}, &OutboxRecord{}))

	broker := NewMemoryBroker(Config{ServiceName: "service-outbox-test"})
	defer func() { _ = broker.Close(context.Background()) }()

	received := make(chan sampleOrderEvent, 4)
	require.NoError(t, broker.Subscribe("blade.outbox.order", func(ctx context.Context, msg Message) error {
		var ev sampleOrderEvent
		if uErr := msg.DecodeJSON(&ev); uErr != nil {
			return uErr
		}
		received <- ev
		return nil
	}))

	relay := NewOutboxRelay(db, broker, OutboxRelayOptions{
		PollInterval: 20 * time.Millisecond,
		BatchSize:    10,
	})

	ctx := tenant.WithTenant(context.Background(), "000000")

	// 1. 验证业务事务回滚时：Outbox 表中无记录，且绝不会有消息发往 Broker
	rollbackErr := ExecuteInTx(ctx, db, "blade.outbox.order", sampleOrderEvent{OrderNo: "ROLLBACK-1", Amount: 99}, func(tx *gorm.DB) error {
		if err := tx.Create(&mockBusinessOrder{ID: 1, OrderNo: "ROLLBACK-1"}).Error; err != nil {
			return err
		}
		return errors.New("simulated business validation failure")
	})
	require.Error(t, rollbackErr)

	var outboxCount int64
	require.NoError(t, db.Model(&OutboxRecord{}).Count(&outboxCount).Error)
	assert.Equal(t, int64(0), outboxCount)

	// 2. 验证业务事务提交时：业务记录与 Outbox 记录原子落库，Relay 扫描后成功投递并标记为 OutboxStatusSent
	commitErr := ExecuteInTx(ctx, db, "blade.outbox.order", sampleOrderEvent{OrderNo: "COMMIT-1", Amount: 888}, func(tx *gorm.DB) error {
		return tx.Create(&mockBusinessOrder{ID: 2, OrderNo: "COMMIT-1"}).Error
	}, WithKey("2"))
	require.NoError(t, commitErr)

	sentCount, err := relay.ProcessPendingOnce(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, sentCount)

	select {
	case ev := <-received:
		assert.Equal(t, "COMMIT-1", ev.OrderNo)
		assert.Equal(t, int64(888), ev.Amount)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for outbox relayed message")
	}

	var rec OutboxRecord
	require.NoError(t, db.First(&rec).Error)
	assert.Equal(t, OutboxStatusSent, rec.Status)
}

func TestRedisStreamBroker_RefreshClientOnRedisSwitchAndIdempotentClose(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr1 := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr1.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverRedis,
		ServiceName:       "service-switch-test",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)

	receivedCh := make(chan string, 8)
	require.NoError(t, broker.Subscribe("blade.stream.switch", func(ctx context.Context, msg Message) error {
		receivedCh <- string(msg.Payload)
		return nil
	}, WithGroup("switch-group")))

	require.NoError(t, broker.Publish(context.Background(), "blade.stream.switch", "from-mr1"))
	select {
	case got := <-receivedCh:
		assert.Equal(t, "from-mr1", got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message from first miniredis")
	}

	firstCli := broker.resolveRedisClient()
	require.NotNil(t, firstCli)

	// 切换到新的 miniredis 实例，应自动关闭旧客户端并重建 UniversalClient
	mr2 := miniredis.RunT(t)
	_, err = pkgredis.InitRedis(pkgredis.Config{Host: mr2.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	secondCli := broker.resolveRedisClient()
	require.NotNil(t, secondCli)
	assert.NotSame(t, firstCli, secondCli, "切换 Redis 实例后应重建 UniversalClient")
	assert.Error(t, firstCli.Ping(context.Background()).Err(), "旧自管客户端应已被关闭")

	require.NoError(t, broker.Publish(context.Background(), "blade.stream.switch", "from-mr2"))
	select {
	case got := <-receivedCh:
		assert.Equal(t, "from-mr2", got)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message from second miniredis")
	}

	// 验证 SetRedis 传入 cluster 类型时，resolveRedisClient 也通过 NewUniversalClient 返回 *redis.ClusterClient
	pkgredis.SetRedis(&zeroredis.Redis{
		Addr: "127.0.0.1:7001,127.0.0.1:7002",
		Type: zeroredis.ClusterType,
	})
	clusterCli := broker.resolveRedisClient()
	require.NotNil(t, clusterCli)
	_, isCluster := clusterCli.(*redis.ClusterClient)
	assert.True(t, isCluster, "cluster 配置下应通过 pkgredis.NewUniversalClient 返回 ClusterClient")

	// 验证 SetRedis(nil) 会安全清理自管客户端并返回 nil
	pkgredis.SetRedis(nil)
	assert.Nil(t, broker.resolveRedisClient())

	// 切回有效实例后再验证幂等 Close
	_, err = pkgredis.InitRedis(pkgredis.Config{Host: mr2.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)
	require.NotNil(t, broker.resolveRedisClient())

	require.NoError(t, broker.Close(context.Background()))
	require.NoError(t, broker.Close(context.Background()))
	assert.Nil(t, broker.resolveRedisClient(), "关闭后不应再新建客户端")
}

func TestRedisStreamBroker_AutoLazyInitRedis(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	broker, err := NewRedisStreamBroker(Config{
		Driver:            DriverAuto,
		ServiceName:       "service-auto-lazy",
		BlockTimeout:      20 * time.Millisecond,
		DelayPollInterval: time.Hour,
	})
	require.NoError(t, err)
	defer func() { _ = broker.Close(context.Background()) }()

	// 未初始化 Redis 时 resolveRedisClient 返回 nil 并使用内存回退
	assert.Nil(t, broker.resolveRedisClient())

	mr := miniredis.RunT(t)
	_, err = pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	cli := broker.resolveRedisClient()
	require.NotNil(t, cli)
	require.NoError(t, broker.Publish(context.Background(), "blade.auto.lazy", "hello-redis"))
	assert.True(t, mr.Exists(RedisStreamKeyPrefix+"blade.auto.lazy"))
}

// TestMemoryBroker_ConcurrentPublishAndClose_NoPanicOrDeadlock 验证高频并发 Publish 与 Close 竞态下
// 不会触发 send on closed channel panic，阻塞发送者通过 stopCh 立即解除阻塞并返回 ErrBrokerClosed。
func TestMemoryBroker_ConcurrentPublishAndClose_NoPanicOrDeadlock(t *testing.T) {
	pkgredis.SetRedis(nil)

	for round := 0; round < 15; round++ {
		broker := NewMemoryBroker(Config{
			ServiceName: "test-close-race",
			BufferSize:  1,
		})

		gate := make(chan struct{})
		var releaseOnce sync.Once
		releaseConsumer := func() {
			releaseOnce.Do(func() { close(gate) })
		}

		require.NoError(t, broker.Subscribe("blade.race.topic", func(ctx context.Context, msg Message) error {
			<-gate
			return nil
		}, WithGroup("g1")))

		const publishers = 16
		var pubWG sync.WaitGroup
		pubWG.Add(publishers)
		start := make(chan struct{})

		for i := 0; i < publishers; i++ {
			go func(id int) {
				defer pubWG.Done()
				<-start
				for j := 0; j < 20; j++ {
					err := broker.Publish(context.Background(), "blade.race.topic", id*100+j)
					if err != nil {
						assert.ErrorIs(t, err, ErrBrokerClosed)
						return
					}
				}
			}(i)
		}

		close(start)
		time.Sleep(2 * time.Millisecond)

		var closeWG sync.WaitGroup
		closeWG.Add(2)
		for i := 0; i < 2; i++ {
			go func() {
				defer closeWG.Done()
				closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				assert.NoError(t, broker.Close(closeCtx))
			}()
		}

		// 放行消费者排空已入队消息，确保 pubWG 与 wg 均正常完成
		releaseConsumer()
		pubWG.Wait()
		closeWG.Wait()

		require.ErrorIs(t, broker.Publish(context.Background(), "blade.race.topic", "after-close"), ErrBrokerClosed)
	}
}
