// Package mq_test 通过事务发件箱与 Broker 的公开接口验证失败重试和租户上下文恢复。
package mq_test

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestOutboxRelay_RetryAfterRestartPreservesTenant 验证投递失败后重建 Relay 能恢复消息并还原原始租户。
func TestOutboxRelay_RetryAfterRestartPreservesTenant(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	dbPath := filepath.Join(t.TempDir(), "outbox.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))
	ctx := tenant.WithTenant(t.Context(), "100001")
	ctx = trace.WithTraceID(ctx, "0123456789abcdef0123456789abcdef")
	require.NoError(t, mq.ExecuteInTx(ctx, db, "test.recovery", "persisted-event", nil))
	var original mq.OutboxRecord
	require.NoError(t, db.Take(&original).Error)
	var originalHeaders map[string]string
	require.NoError(t, json.Unmarshal([]byte(original.Headers), &originalHeaders))
	closedBroker := mq.NewMemoryBroker(mq.Config{})
	require.NoError(t, closedBroker.Close(context.Background()))
	relay := mq.NewOutboxRelay(db, closedBroker, mq.OutboxRelayOptions{})
	sent, err := relay.ProcessPendingOnce(t.Context())
	require.NoError(t, err)
	require.Zero(t, sent)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())
	db, err = gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err = db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	broker := mq.NewMemoryBroker(mq.Config{})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })
	type delivery struct{ tenant, payload, traceID, messageID, occurredAt string }
	received := make(chan delivery, 2)
	require.NoError(t, broker.Subscribe("test.recovery", func(ctx context.Context, msg mq.Message) error {
		received <- delivery{tenant.FromTenant(ctx), string(msg.Payload), trace.TraceIDFromContext(ctx), msg.ID, msg.OccurredAt.Format(time.RFC3339Nano)}
		return nil
	}))
	restarted := mq.NewOutboxRelay(db, broker, mq.OutboxRelayOptions{})
	require.Eventually(t, func() bool {
		sent, err := restarted.ProcessPendingOnce(t.Context())
		return err == nil && sent == 1
	}, 2*time.Second, 20*time.Millisecond)
	select {
	case got := <-received:
		require.Equal(t, delivery{"100001", "persisted-event", "0123456789abcdef0123456789abcdef",
			originalHeaders[mq.HeaderMessageID], originalHeaders[mq.HeaderOccurredAt]}, got)
	case <-time.After(time.Second):
		t.Fatal("等待事务发件箱恢复投递超时")
	}
	sent, err = restarted.ProcessPendingOnce(t.Context())
	require.NoError(t, err)
	require.Zero(t, sent, "已成功发送的记录不得再次投递")
}

// TestOutboxRelay_MissingTableSkipsGracefully 验证当数据库尚未迁移 blade_mq_outbox 表时，
// ProcessPendingOnce 安全跳过而不返回表不存在错误，待后续完成建表迁移后自动恢复正常扫描投递。
func TestOutboxRelay_MissingTableSkipsGracefully(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	dbPath := filepath.Join(t.TempDir(), "missing_outbox.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	broker := mq.NewMemoryBroker(mq.Config{})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	relay := mq.NewOutboxRelay(db, broker, mq.OutboxRelayOptions{
		LockKey: "blade:mq:outbox:relay:missing-table-test:lock",
	})

	// 1. 未创建 blade_mq_outbox 表时，ProcessPendingOnce 应优雅跳过而非报错
	sent, err := relay.ProcessPendingOnce(t.Context())
	require.NoError(t, err)
	require.Zero(t, sent)

	// 2. 随后完成 blade_mq_outbox 建表迁移并写入事务消息，同一 Relay 实例应自动感知并成功投递
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))
	received := make(chan string, 1)
	require.NoError(t, broker.Subscribe("test.late.migrate", func(ctx context.Context, msg mq.Message) error {
		received <- string(msg.Payload)
		return nil
	}))
	require.NoError(t, mq.ExecuteInTx(t.Context(), db, "test.late.migrate", "ready-after-migration", nil))

	sent, err = relay.ProcessPendingOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, sent)

	select {
	case payload := <-received:
		require.Equal(t, "ready-after-migration", payload)
	case <-time.After(time.Second):
		t.Fatal("建表后 OutboxRelay 未能恢复投递")
	}
}

// TestOutboxRelay_IdlePollDoesNotSpamInfoLogs 验证当数据库配置为默认 Info 级别时，
// OutboxRelay 空闲高频轮询不会向控制台输出大量 [GORM-SQL] INFO 日志刷屏，但慢查询/异常仍保留告警能力。
func TestOutboxRelay_IdlePollDoesNotSpamInfoLogs(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	dbPath := filepath.Join(t.TempDir(), "quiet_outbox.db")
	gormLog := database.NewGormLogger(200*time.Millisecond, gormlogger.Info)
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{Logger: gormLog})
	require.NoError(t, err)
	require.NoError(t, db.Use(database.NewTracingPlugin()))
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	var output bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	t.Cleanup(func() { logx.SetWriter(previous) })

	broker := mq.NewMemoryBroker(mq.Config{})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	relay := mq.NewOutboxRelay(db, broker, mq.OutboxRelayOptions{
		LockKey: "blade:mq:outbox:relay:quiet-poll-test:lock",
	})

	for i := 0; i < 5; i++ {
		sent, pollErr := relay.ProcessPendingOnce(t.Context())
		require.NoError(t, pollErr)
		require.Zero(t, sent)
	}

	require.NotContains(t, output.String(), "[GORM-SQL]", "OutboxRelay 后台高频轮询不应输出 [GORM-SQL] INFO 刷屏日志")
}

// TestOutboxRelayRunner_StartFlushStop 验证 OutboxRelayRunner 在未启动即 FlushOnce、Start/Stop 生命周期下的投递语义。
func TestOutboxRelayRunner_StartFlushStop(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	dbPath := filepath.Join(t.TempDir(), "runner_outbox.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	broker := mq.NewMemoryBroker(mq.Config{})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	received := make(chan string, 2)
	require.NoError(t, broker.Subscribe("blade.runner.test", func(_ context.Context, msg mq.Message) error {
		received <- string(msg.Payload)
		return nil
	}))

	runner := mq.NewOutboxRelayRunner(db, broker, "blade:mq:outbox:relay:runner-test:lock")
	require.Nil(t, runner.Relay())

	// 未调用 Start 前调用 FlushOnce 也能安全立即投递
	require.NoError(t, mq.ExecuteInTx(t.Context(), db, "blade.runner.test", map[string]string{"msg": "before-start"}, func(*gorm.DB) error {
		return nil
	}))
	runner.FlushOnce(t.Context())
	select {
	case got := <-received:
		require.Contains(t, got, "before-start")
	case <-time.After(2 * time.Second):
		t.Fatal("FlushOnce failed before Start")
	}

	// Start/Stop 幂等且可后台轮询投递
	runner.Start(t.Context())
	require.NotNil(t, runner.Relay())
	require.NoError(t, mq.ExecuteInTx(t.Context(), db, "blade.runner.test", map[string]string{"msg": "after-start"}, func(*gorm.DB) error {
		return nil
	}))
	runner.FlushOnce(t.Context())
	select {
	case got := <-received:
		require.Contains(t, got, "after-start")
	case <-time.After(2 * time.Second):
		t.Fatal("FlushOnce failed after Start")
	}

	runner.Stop()
	runner.Stop()
	require.Nil(t, runner.Relay())

	// nil runner 空安全
	var nilRunner *mq.OutboxRelayRunner
	nilRunner.Start(t.Context())
	nilRunner.FlushOnce(t.Context())
	nilRunner.Stop()
}
