// Package mq_test 通过事务发件箱与 Broker 的公开接口验证失败重试和租户上下文恢复。
package mq_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/require"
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

	capture := logger.CaptureForTest(t)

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

	for _, entry := range capture.Entries() {
		require.NotEqual(t, "gorm", entry[logger.FieldComponent], "OutboxRelay 后台高频轮询不应输出 GORM SQL INFO 刷屏日志")
	}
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

// TestOutboxRelay_BatchUpdate50RecordsInSingleSQL 验证 50 条待发 Outbox 消息在批次末通过单条 UPDATE 批量确认。
func TestOutboxRelay_BatchUpdate50RecordsInSingleSQL(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	dbPath := filepath.Join(t.TempDir(), "batch_outbox.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	var updateCount atomic.Int32
	require.NoError(t, db.Callback().Update().After("gorm:update").Register("test:count_outbox_updates", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == (mq.OutboxRecord{}).TableName() {
			updateCount.Add(1)
		}
	}))

	broker := mq.NewMemoryBroker(mq.Config{BufferSize: 128})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	var delivered atomic.Int32
	require.NoError(t, broker.Subscribe("test.batch.50", func(_ context.Context, _ mq.Message) error {
		delivered.Add(1)
		return nil
	}))

	ctx := tenant.WithTenant(t.Context(), "000000")
	for i := 0; i < 50; i++ {
		require.NoError(t, mq.ExecuteInTx(ctx, db, "test.batch.50", fmt.Sprintf("msg-%d", i), nil))
	}

	relay := mq.NewOutboxRelay(db, broker, mq.OutboxRelayOptions{
		BatchSize: 50,
		LockKey:   "blade:mq:outbox:relay:batch-50-test:lock",
	})
	sent, err := relay.ProcessPendingOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, 50, sent)
	require.Equal(t, int32(1), updateCount.Load(), "50 条发布成功记录应合并为单次批量 UPDATE")

	require.Eventually(t, func() bool {
		return delivered.Load() == 50
	}, 2*time.Second, 10*time.Millisecond)

	var remainingPending int64
	require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ?", mq.OutboxStatusPending).Count(&remainingPending).Error)
	require.Zero(t, remainingPending)

	var totalSent int64
	require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ?", mq.OutboxStatusSent).Count(&totalSent).Error)
	require.Equal(t, int64(50), totalSent)
}

type stubOutboxBroker struct {
	publishFn func(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error
}

func (b *stubOutboxBroker) Publish(ctx context.Context, topic string, payload any, opts ...mq.PublishOption) error {
	if b.publishFn != nil {
		return b.publishFn(ctx, topic, payload, opts...)
	}
	return nil
}

func (b *stubOutboxBroker) Subscribe(string, mq.HandlerFunc, ...mq.SubscribeOption) error { return nil }
func (b *stubOutboxBroker) Close(context.Context) error                                   { return nil }

// TestOutboxRelay_MidBatchContextCancelFlushesPublishedAndStops 验证 50 条记录在第 20 条发布后取消 ctx：
// 循环提前中止、剩余 30 条不写虚假重试次数、已发的 20 条仍通过独立上下文成功刷盘为 Sent。
func TestOutboxRelay_MidBatchContextCancelFlushesPublishedAndStops(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	dbPath := filepath.Join(t.TempDir(), "mid_cancel_outbox.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	baseCtx := tenant.WithTenant(t.Context(), "000000")
	for i := 0; i < 50; i++ {
		require.NoError(t, mq.ExecuteInTx(baseCtx, db, "test.mid.cancel", fmt.Sprintf("msg-%d", i), nil))
	}

	t.Run("cancel_after_20th_publish_breaks_at_loop_head", func(t *testing.T) {
		batchCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var publishCalls atomic.Int32
		broker := &stubOutboxBroker{
			publishFn: func(_ context.Context, _ string, _ any, _ ...mq.PublishOption) error {
				n := publishCalls.Add(1)
				if n == 20 {
					cancel()
				}
				return nil
			},
		}

		relay := mq.NewOutboxRelay(db, broker, mq.OutboxRelayOptions{
			BatchSize: 50,
			LockKey:   "blade:mq:outbox:relay:mid-cancel-test:lock",
		})
		sent, processErr := relay.ProcessPendingOnce(batchCtx)
		require.NoError(t, processErr)
		require.Equal(t, 20, sent)
		require.Equal(t, int32(20), publishCalls.Load(), "第 20 条发布后取消 ctx，应在循环顶部立即中止，不得空转剩余 30 条")

		var sentCount, pendingCount, nonzeroRetryCount int64
		require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ?", mq.OutboxStatusSent).Count(&sentCount).Error)
		require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ?", mq.OutboxStatusPending).Count(&pendingCount).Error)
		require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ? AND (retry_count > 0 OR error_msg <> '')", mq.OutboxStatusPending).Count(&nonzeroRetryCount).Error)

		require.Equal(t, int64(20), sentCount, "已发 20 条必须通过独立无取消上下文成功落库为 Sent")
		require.Equal(t, int64(30), pendingCount, "剩余 30 条应保持 Pending")
		require.Zero(t, nonzeroRetryCount, "剩余 30 条不得累加 retry_count 或写入 error_msg")
	})

	t.Run("publish_returns_context_canceled_without_incrementing_retry", func(t *testing.T) {
		var publishCalls atomic.Int32
		broker := &stubOutboxBroker{
			publishFn: func(_ context.Context, _ string, _ any, _ ...mq.PublishOption) error {
				n := publishCalls.Add(1)
				if n > 5 {
					return context.Canceled
				}
				return nil
			},
		}

		relay := mq.NewOutboxRelay(db, broker, mq.OutboxRelayOptions{
			BatchSize: 30,
			LockKey:   "blade:mq:outbox:relay:mid-cancel-err-test:lock",
		})
		sent, processErr := relay.ProcessPendingOnce(t.Context())
		require.NoError(t, processErr)
		require.Equal(t, 5, sent)
		require.Equal(t, int32(6), publishCalls.Load(), "遇到 context.Canceled 错误应立即 break，不再继续扫描后续记录")

		var sentCount, pendingCount, nonzeroRetryCount int64
		require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ?", mq.OutboxStatusSent).Count(&sentCount).Error)
		require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ?", mq.OutboxStatusPending).Count(&pendingCount).Error)
		require.NoError(t, db.Model(&mq.OutboxRecord{}).Where("status = ? AND (retry_count > 0 OR error_msg <> '')", mq.OutboxStatusPending).Count(&nonzeroRetryCount).Error)

		require.Equal(t, int64(25), sentCount)
		require.Equal(t, int64(25), pendingCount)
		require.Zero(t, nonzeroRetryCount, "Publish 返回 context.Canceled 不得累加虚假 retry_count")
	})
}

// TestOutboxRelay_MixedSuccessAndFailureBatch 验证 7 成功 + 3 失败混合批次：
// 7 条通过单批 UPDATE 标为 Sent，3 条分别写入重试状态。
func TestOutboxRelay_MixedSuccessAndFailureBatch(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	dbPath := filepath.Join(t.TempDir(), "mixed_outbox.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&mq.OutboxRecord{}))

	var sentBatchUpdates atomic.Int32
	var retryUpdates atomic.Int32
	require.NoError(t, db.Callback().Update().After("gorm:update").Register("test:count_mixed_outbox_updates", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != (mq.OutboxRecord{}).TableName() {
			return
		}
		if vals, ok := tx.Statement.Dest.(map[string]any); ok {
			if status, hasStatus := vals["status"]; hasStatus {
				if status == mq.OutboxStatusSent {
					sentBatchUpdates.Add(1)
				} else if _, hasRetry := vals["retry_count"]; hasRetry {
					retryUpdates.Add(1)
				}
			}
		}
	}))

	ctx := tenant.WithTenant(t.Context(), "000000")
	for i := 0; i < 10; i++ {
		require.NoError(t, mq.ExecuteInTx(ctx, db, "test.mixed", fmt.Sprintf("msg-%d", i), nil))
	}

	failPayloads := map[string]bool{
		"msg-2": true,
		"msg-5": true,
		"msg-8": true,
	}
	broker := &stubOutboxBroker{
		publishFn: func(_ context.Context, _ string, payload any, _ ...mq.PublishOption) error {
			raw, ok := payload.([]byte)
			if ok && failPayloads[string(raw)] {
				return errors.New("simulated publish failure")
			}
			return nil
		},
	}

	relay := mq.NewOutboxRelay(db, broker, mq.OutboxRelayOptions{
		BatchSize: 50,
		LockKey:   "blade:mq:outbox:relay:mixed-batch-test:lock",
	})
	sent, processErr := relay.ProcessPendingOnce(t.Context())
	require.NoError(t, processErr)
	require.Equal(t, 7, sent)
	require.Equal(t, int32(1), sentBatchUpdates.Load(), "7 条成功记录应合并为单次批量 UPDATE")
	require.Equal(t, int32(3), retryUpdates.Load(), "3 条失败记录应各自写重试状态")

	var records []mq.OutboxRecord
	require.NoError(t, db.Order("id asc").Find(&records).Error)
	require.Len(t, records, 10)

	var sentCount, failedRetryCount int
	for _, rec := range records {
		if failPayloads[rec.Payload] {
			failedRetryCount++
			require.Equal(t, mq.OutboxStatusPending, rec.Status)
			require.Equal(t, 1, rec.RetryCount)
			require.Contains(t, rec.ErrorMsg, "simulated publish failure")
		} else {
			sentCount++
			require.Equal(t, mq.OutboxStatusSent, rec.Status)
			require.Zero(t, rec.RetryCount)
			require.Empty(t, rec.ErrorMsg)
		}
	}
	require.Equal(t, 7, sentCount)
	require.Equal(t, 3, failedRetryCount)
}
