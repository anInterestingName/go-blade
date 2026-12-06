package mq

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"gorm.io/gorm"
)

type panicOnceBroker struct {
	panicCount atomic.Int32
	panicOn    int32

	mu        sync.Mutex
	delivered []string
}

func (b *panicOnceBroker) Publish(_ context.Context, topic string, payload any, _ ...PublishOption) error {
	n := b.panicCount.Add(1)
	if n <= b.panicOn {
		panic("injected broker panic with secret=do_not_leak_mq_secret")
	}
	var body string
	switch v := payload.(type) {
	case []byte:
		body = string(v)
	case string:
		body = v
	}
	b.mu.Lock()
	b.delivered = append(b.delivered, topic+":"+body)
	b.mu.Unlock()
	return nil
}

func (b *panicOnceBroker) Subscribe(string, HandlerFunc, ...SubscribeOption) error { return nil }
func (b *panicOnceBroker) Close(context.Context) error                             { return nil }

func (b *panicOnceBroker) snapshot() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, len(b.delivered))
	copy(out, b.delivered)
	return out
}

// TestOutboxRelay_PanicIsolationSurvivesAndDeliversNext 验证 OutboxRelay.Start 遇到 Broker Panic 后协程存活并继续投递。
func TestOutboxRelay_PanicIsolationSurvivesAndDeliversNext(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	var logs bytes.Buffer
	prevWriter := logx.Reset()
	logx.SetWriter(logx.NewWriter(&logs))
	defer logx.SetWriter(prevWriter)

	dbPath := filepath.Join(t.TempDir(), "outbox_panic.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&OutboxRecord{}))

	broker := &panicOnceBroker{panicOn: 1}
	relay := NewOutboxRelay(db, broker, OutboxRelayOptions{
		PollInterval: 15 * time.Millisecond,
		BatchSize:    10,
		LockTTL:      time.Second,
		LockKey:      "blade:mq:outbox:relay:panic-test:lock",
	})

	require.NoError(t, ExecuteInTx(t.Context(), db, "test.outbox.panic", "msg-1", nil))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	relay.Start(ctx)
	defer relay.Stop()

	// 第一轮触发 panic 被隔离，第二轮重扫后应成功投递 msg-1
	require.Eventually(t, func() bool {
		return len(broker.snapshot()) >= 1
	}, 2*time.Second, 15*time.Millisecond)

	// 继续写入后续新消息，验证后台轮询协程依然存活且正常投递
	require.NoError(t, ExecuteInTx(t.Context(), db, "test.outbox.panic", "msg-2", nil))
	require.Eventually(t, func() bool {
		return len(broker.snapshot()) >= 2
	}, 2*time.Second, 15*time.Millisecond)

	got := broker.snapshot()
	assert.Contains(t, got, "test.outbox.panic:msg-1")
	assert.Contains(t, got, "test.outbox.panic:msg-2")

	logged := logs.String()
	assert.Contains(t, logged, "panic recovered in background loop")
	assert.Contains(t, logged, "outbox_relay")
	assert.Contains(t, logged, "goroutine ")
	assert.NotContains(t, logged, "do_not_leak_mq_secret", "MQ Panic 日志不得泄露敏感凭据")
}

// TestDelayScheduler_PanicIsolationSurvivesAndDeliversNext 验证 delayScheduler.loop 在单次投递 Panic 后协程存活并继续投递后续消息。
func TestDelayScheduler_PanicIsolationSurvivesAndDeliversNext(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	var logs bytes.Buffer
	prevWriter := logx.Reset()
	logx.SetWriter(logx.NewWriter(&logs))
	defer logx.SetWriter(prevWriter)

	broker := &panicOnceBroker{panicOn: 1}
	ds := newDelayScheduler(broker, 15*time.Millisecond, false)
	defer ds.Stop()

	// 投递第一条会触发 panic 的延迟消息与同批第二条正常消息
	require.NoError(t, ds.Schedule(t.Context(), Message{
		ID:      "d-1",
		Topic:   "test.delay.panic",
		Payload: []byte("first-panics"),
	}, 5*time.Millisecond))
	require.NoError(t, ds.Schedule(t.Context(), Message{
		ID:      "d-2",
		Topic:   "test.delay.panic",
		Payload: []byte("second-same-batch"),
	}, 5*time.Millisecond))

	require.Eventually(t, func() bool {
		return len(broker.snapshot()) >= 1
	}, 2*time.Second, 15*time.Millisecond)

	// 再调度后续新延迟消息，确认调度协程仍然存活并持续投递
	require.NoError(t, ds.Schedule(t.Context(), Message{
		ID:      "d-3",
		Topic:   "test.delay.panic",
		Payload: []byte("third-next-tick"),
	}, 10*time.Millisecond))

	require.Eventually(t, func() bool {
		return len(broker.snapshot()) >= 2
	}, 2*time.Second, 15*time.Millisecond)

	got := broker.snapshot()
	assert.Contains(t, got, "test.delay.panic:second-same-batch")
	assert.Contains(t, got, "test.delay.panic:third-next-tick")

	logged := logs.String()
	assert.Contains(t, logged, "panic recovered in background loop")
	assert.Contains(t, logged, "delay_scheduler")
	assert.Contains(t, logged, "goroutine ")
	assert.NotContains(t, logged, "do_not_leak_mq_secret", "延迟调度 Panic 日志不得泄露敏感凭据")
}
