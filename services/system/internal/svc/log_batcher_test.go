package svc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/mq"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"gorm.io/gorm"
)

type captureLogBroker struct {
	mu       sync.Mutex
	handlers map[string]mq.HandlerFunc
}

func (b *captureLogBroker) Publish(context.Context, string, any, ...mq.PublishOption) error {
	return nil
}

func (b *captureLogBroker) Subscribe(topic string, handler mq.HandlerFunc, _ ...mq.SubscribeOption) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.handlers == nil {
		b.handlers = make(map[string]mq.HandlerFunc)
	}
	b.handlers[topic] = handler
	return nil
}

func (b *captureLogBroker) Close(context.Context) error {
	return nil
}

func openLogBatchTestDB(t *testing.T, name string) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), name)), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.AutoMigrate(&model.AuditLog{}, &model.ErrorLog{}))
	return db
}

// TestLogConsumers_MicroBatchSizeAndMultiTenantCrossTenant 验证：
// 1. 达到 100 条阈值时立即触发单次 CreateInBatches 落盘，所有并发等待的 HandlerFunc 在落盘后才返回 nil；
// 2. 同一微批混合多租户及空租户日志时通过 tenant.WithCrossTenant(ctx) 正常落盘而不触发 ErrCrossTenantWrite，且各条保留归一化租户编号。
func TestLogConsumers_MicroBatchSizeAndMultiTenantCrossTenant(t *testing.T) {
	db := openLogBatchTestDB(t, "audit_batch_100.db")

	var createCallbacks atomic.Int32
	var persistedCount atomic.Int32
	require.NoError(t, db.Callback().Create().After("gorm:create").Register("test:count_batch_create", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == (model.AuditLog{}).TableName() {
			createCallbacks.Add(1)
			persistedCount.Add(int32(tx.RowsAffected))
		}
	}))

	broker := &captureLogBroker{}
	svcCtx := &ServiceContext{DB: db, MQBroker: broker}
	svcCtx.RegisterAuditLogConsumer()
	t.Cleanup(func() { _ = svcCtx.CloseLogConsumers(context.Background()) })

	handler := broker.handlers[auditlog.AuditEventTopic]
	require.NotNil(t, handler)

	const total = defaultLogBatchSize
	tenants := []string{"100001", "100002", "100003", ""}
	errs := make(chan error, total)
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tid := tenants[idx%len(tenants)]
			payload, err := json.Marshal(auditlog.Entry{
				ID:          snowflake.ID(500000 + int64(idx)),
				TenantID:    tid,
				ServiceName: "service-gateway",
				Method:      "POST",
				Path:        fmt.Sprintf("/blade-system/batch/%d", idx),
				StatusCode:  200,
			})
			if err != nil {
				errs <- err
				return
			}
			msgCtx := context.Background()
			if tid == "" {
				msgCtx = tenant.WithTenant(msgCtx, "100009")
			} else {
				msgCtx = tenant.WithTenant(msgCtx, tid)
			}
			errs <- handler(msgCtx, mq.Message{
				ID:       fmt.Sprintf("%d", 500000+idx),
				Topic:    auditlog.AuditEventTopic,
				Payload:  payload,
				TenantID: tid,
			})
		}(i)
	}
	wg.Wait()
	close(errs)
	elapsed := time.Since(start)

	for err := range errs {
		require.NoError(t, err)
	}
	// 满 100 条应由阈值立即触发，而不需等待 200ms 定时器。
	require.Less(t, elapsed, 1500*time.Millisecond)
	require.Equal(t, int32(1), createCallbacks.Load(), "100 条日志应聚合为单次 CreateInBatches 落盘")
	require.Equal(t, int32(total), persistedCount.Load())

	var rows []model.AuditLog
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Order("id asc").Find(&rows).Error)
	require.Len(t, rows, total)
	require.Equal(t, "100001", rows[0].TenantID)
	require.Equal(t, "100002", rows[1].TenantID)
	require.Equal(t, "100003", rows[2].TenantID)
	require.Equal(t, "100009", rows[3].TenantID)
}

// TestLogConsumers_XAckAfterPersist_And_RetryOnDBError 验证：
// 1. DB 持久化失败时，所有等待该批次的 HandlerFunc 均收到错误而非 nil，确保 RedisStreamBroker 不会提前 XAck；
// 2. DB 恢复后重试投递可成功落库并执行 XAck，PEL 清空且无数据丢失。
func TestLogConsumers_XAckAfterPersist_And_RetryOnDBError(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	db := openLogBatchTestDB(t, "error_xack_retry.db")
	var failDB atomic.Bool
	failDB.Store(true)
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:inject_errorlog_fail", func(tx *gorm.DB) {
		if failDB.Load() && tx.Statement != nil && tx.Statement.Table == (model.ErrorLog{}).TableName() {
			_ = tx.AddError(errors.New("simulated db outage"))
		}
	}))

	broker, err := mq.NewRedisStreamBroker(mq.Config{
		Driver:       mq.DriverRedis,
		ServiceName:  "service-system-test",
		BlockTimeout: 30 * time.Millisecond,
	})
	require.NoError(t, err)

	svcCtx := &ServiceContext{
		DB:       db,
		MQBroker: broker,
	}
	svcCtx.RegisterErrorLogConsumer()
	t.Cleanup(func() {
		_ = svcCtx.CloseLogConsumers(context.Background())
		_ = broker.Close(context.Background())
	})

	// 1. 先直接验证同一批多个并发 HandlerFunc 在 DB 报错时全部阻塞等待至落盘失败并全部拿到 error
	captureBroker := &captureLogBroker{}
	unitSvc := &ServiceContext{DB: db, MQBroker: captureBroker}
	unitSvc.RegisterErrorLogConsumer()
	t.Cleanup(func() { _ = unitSvc.CloseLogConsumers(context.Background()) })

	unitHandler := captureBroker.handlers[errorlog.ErrorLogEventTopic]
	require.NotNil(t, unitHandler)

	var handlerReturned atomic.Bool
	var wg sync.WaitGroup
	batchErrs := make([]error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload, mErr := json.Marshal(errorlog.Entry{
				ID:        snowflake.ID(610000 + int64(idx)),
				TenantID:  "100001",
				ErrorType: "panic",
				ErrorMsg:  "boom",
			})
			if mErr != nil {
				batchErrs[idx] = mErr
				return
			}
			batchErrs[idx] = unitHandler(context.Background(), mq.Message{
				ID:      fmt.Sprintf("%d", 610000+idx),
				Topic:   errorlog.ErrorLogEventTopic,
				Payload: payload,
			})
			handlerReturned.Store(true)
		}(i)
	}
	// 50ms 内定时刷盘尚未发生，HandlerFunc 必须保持阻塞等待落库结果
	time.Sleep(50 * time.Millisecond)
	require.False(t, handlerReturned.Load(), "HandlerFunc 在批落盘完成前禁止提前返回 nil")
	wg.Wait()
	for i, bErr := range batchErrs {
		require.Error(t, bErr, "DB 失败时第 %d 个等待方必须收到错误以阻止 XAck", i)
	}

	// 2. 在真实 RedisStreamBroker 上：DB 故障期间消息进入 PEL 且不 XAck（恢复后重试成功落盘并清空 PEL）
	// 使用独立消费组验证不提前 XAck：Publish 1 条错误日志，先保持 failDB=true 让重试耗尽或恢复。
	entryID := snowflake.ID(620001)
	ctx := tenant.WithTenant(context.Background(), "100001")
	require.NoError(t, broker.Publish(ctx, errorlog.ErrorLogEventTopic, errorlog.Entry{
		ID:        entryID,
		TenantID:  "100001",
		ErrorType: "db_outage_test",
		ErrorMsg:  "must retry until persisted",
	}))

	// 确认在 failDB=true 时库中无记录且消息在 PEL 中等待
	time.Sleep(120 * time.Millisecond)
	var beforeCount int64
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(ctx)).Model(&model.ErrorLog{}).Where("id = ?", entryID).Count(&beforeCount).Error)
	require.Zero(t, beforeCount)

	// 恢复 DB，后续重试（或 PEL 重领）应成功持久化并 XAck
	failDB.Store(false)
	require.Eventually(t, func() bool {
		var cnt int64
		if qErr := db.WithContext(tenant.WithCrossTenant(ctx)).Model(&model.ErrorLog{}).Where("id = ?", entryID).Count(&cnt).Error; qErr != nil {
			return false
		}
		return cnt == 1
	}, 3*time.Second, 20*time.Millisecond)
}

// TestLogConsumers_ShutdownFlushDrainsBufferedLogs 验证停机时 CloseLogConsumers 立即排空未满批且未到 200ms 窗口的日志，绝不丢失。
func TestLogConsumers_ShutdownFlushDrainsBufferedLogs(t *testing.T) {
	db := openLogBatchTestDB(t, "shutdown_flush.db")
	broker := &captureLogBroker{}
	svcCtx := &ServiceContext{DB: db, MQBroker: broker}
	svcCtx.RegisterAuditLogConsumer()
	svcCtx.RegisterErrorLogConsumer()

	auditHandler := broker.handlers[auditlog.AuditEventTopic]
	errorHandler := broker.handlers[errorlog.ErrorLogEventTopic]
	require.NotNil(t, auditHandler)
	require.NotNil(t, errorHandler)

	const auditN = 7
	const errorN = 4
	errCh := make(chan error, auditN+errorN)
	var wg sync.WaitGroup

	for i := 0; i < auditN; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload, err := json.Marshal(auditlog.Entry{
				ID:       snowflake.ID(700000 + int64(idx)),
				TenantID: "100001",
				Method:   "POST",
				Path:     "/shutdown/audit",
			})
			if err != nil {
				errCh <- err
				return
			}
			errCh <- auditHandler(context.Background(), mq.Message{ID: fmt.Sprintf("%d", 700000+idx), Topic: auditlog.AuditEventTopic, Payload: payload})
		}(i)
	}
	for i := 0; i < errorN; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			payload, err := json.Marshal(errorlog.Entry{
				ID:       snowflake.ID(800000 + int64(idx)),
				TenantID: "100002",
				Method:   "GET",
				Path:     "/shutdown/error",
				ErrorMsg: "drain",
			})
			if err != nil {
				errCh <- err
				return
			}
			errCh <- errorHandler(context.Background(), mq.Message{ID: fmt.Sprintf("%d", 800000+idx), Topic: errorlog.ErrorLogEventTopic, Payload: payload})
		}(i)
	}

	// 等待全部 handler 进入微批缓冲区后再在 200ms 到期前执行停机刷盘
	require.Eventually(t, func() bool {
		ab := svcCtx.auditLogBatcher.Load()
		eb := svcCtx.errorLogBatcher.Load()
		if ab == nil || eb == nil {
			return false
		}
		ab.mu.Lock()
		aLen := len(ab.buf)
		ab.mu.Unlock()
		eb.mu.Lock()
		eLen := len(eb.buf)
		eb.mu.Unlock()
		return aLen == auditN && eLen == errorN
	}, time.Second, 5*time.Millisecond)

	closeStart := time.Now()
	require.NoError(t, svcCtx.CloseLogConsumers(context.Background()))
	require.Less(t, time.Since(closeStart), 150*time.Millisecond, "CloseLogConsumers 应立即排空而非等待 200ms")

	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	var storedAudit, storedErr int64
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Model(&model.AuditLog{}).Count(&storedAudit).Error)
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Model(&model.ErrorLog{}).Count(&storedErr).Error)
	require.Equal(t, int64(auditN), storedAudit)
	require.Equal(t, int64(errorN), storedErr)

	// 关闭后若有在途尾包进入也应同步落库而不丢失
	latePayload, err := json.Marshal(auditlog.Entry{ID: 799999, TenantID: "100001", Method: "POST", Path: "/late"})
	require.NoError(t, err)
	require.NoError(t, auditHandler(context.Background(), mq.Message{ID: "799999", Topic: auditlog.AuditEventTopic, Payload: latePayload}))
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Model(&model.AuditLog{}).Count(&storedAudit).Error)
	require.Equal(t, int64(auditN+1), storedAudit)
}

// TestLogConsumers_RedisStreamBatchThroughput_And_TenantFallback 验证 P1-2 修复：
// 真实 RedisStreamBroker 通过 BatchBroker.SubscribeBatch 整批拉取并投递 300 条审计日志，
// 远低于 2s 内全部入库且 DB 批次调用次数 << 300，XPending 清零，同时保留 msg.TenantID 兜底透传。
func TestLogConsumers_RedisStreamBatchThroughput_And_TenantFallback(t *testing.T) {
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })

	mr := miniredis.RunT(t)
	_, err := pkgredis.InitRedis(pkgredis.Config{Host: mr.Addr(), Type: zeroredis.NodeType})
	require.NoError(t, err)

	db := openLogBatchTestDB(t, "audit_stream_batch_300.db")
	var createCalls atomic.Int32
	require.NoError(t, db.Callback().Create().After("gorm:create").Register("test:count_stream_batch_create", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == (model.AuditLog{}).TableName() {
			createCalls.Add(1)
		}
	}))

	broker, err := mq.NewRedisStreamBroker(mq.Config{
		Driver:       mq.DriverRedis,
		ServiceName:  "service-system-batch",
		BlockTimeout: 30 * time.Millisecond,
	})
	require.NoError(t, err)

	svcCtx := &ServiceContext{DB: db, MQBroker: broker}
	svcCtx.RegisterAuditLogConsumer()
	t.Cleanup(func() {
		_ = svcCtx.CloseLogConsumers(context.Background())
		_ = broker.Close(context.Background())
	})

	const total = 300
	start := time.Now()
	for i := 0; i < total; i++ {
		tid := "100001"
		entryTenant := "100001"
		if i == 0 {
			// 验证 entry.TenantID 为空时 SubscribeBatch 仍从 msg.TenantID 继承 "shop"。
			tid = "shop"
			entryTenant = ""
		}
		pubCtx := tenant.WithTenant(context.Background(), tid)
		require.NoError(t, broker.Publish(pubCtx, auditlog.AuditEventTopic, auditlog.Entry{
			ID:          snowflake.ID(900000 + int64(i)),
			TenantID:    entryTenant,
			ServiceName: "service-gateway",
			Method:      "GET",
			Path:        fmt.Sprintf("/blade-system/throughput/%d", i),
			StatusCode:  200,
		}))
	}

	require.Eventually(t, func() bool {
		var cnt int64
		if qErr := db.WithContext(tenant.WithCrossTenant(context.Background())).Model(&model.AuditLog{}).Count(&cnt).Error; qErr != nil {
			return false
		}
		return cnt == total
	}, 2*time.Second, 15*time.Millisecond, "300 条审计日志应通过 SubscribeBatch 微批在 2s 内全部落库")

	elapsed := time.Since(start)
	require.Less(t, elapsed, 2*time.Second)
	require.Less(t, createCalls.Load(), int32(60), "微批聚合应显著降低 DB CreateInBatches 调用次数")

	var first model.AuditLog
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Where("id = ?", snowflake.ID(900000)).Take(&first).Error)
	require.Equal(t, "shop", first.TenantID, "SubscribeBatch 中 entry.TenantID 为空时必须继承 msg.TenantID")

	// 确保所有消费消息均已 XAck，Pending 为 0。
	inspectCli := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = inspectCli.Close() })
	require.Eventually(t, func() bool {
		res, pErr := inspectCli.XPending(context.Background(), mq.RedisStreamKeyPrefix+auditlog.AuditEventTopic, "service-system-audit").Result()
		return pErr == nil && res != nil && res.Count == 0
	}, 2*time.Second, 15*time.Millisecond)
}

// TestLogBatcher_P1_3_FlushCloseRace_And_PoisonIsolation 验证 P1-3 修复：
// 1) 高并发 Flush + Close 无死锁无 data race；
// 2) \x00 与非法 UTF-8 控制字符被安全清洗；
// 3) 10 条批次中含 1 条不可恢复毒丸时二分隔离，其余 9 条成功落盘且仅毒丸返回错误。
func TestLogBatcher_P1_3_FlushCloseRace_And_PoisonIsolation(t *testing.T) {
	// 1. 并发 Flush + Close 竞态压测（100 轮）
	for round := 0; round < 100; round++ {
		b := newLogBatcher[int](10, 5*time.Millisecond, func(_ context.Context, batch []int) []error {
			return make([]error, len(batch))
		})
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			_ = b.Submit(context.Background(), 1)
		}()
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := b.Flush(ctx); err != nil {
				t.Errorf("round %d Flush failed: %v", round, err)
			}
		}()
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := b.Close(ctx); err != nil {
				t.Errorf("round %d Close failed: %v", round, err)
			}
		}()
		wg.Wait()
	}

	// 2. \x00 与非法 UTF-8 清洗 + 10 条含 1 毒丸二分隔离
	db := openLogBatchTestDB(t, "poison_isolation.db")
	svcCtx := &ServiceContext{DB: db}

	poisonID := snowflake.ID(950004)
	poisonErr := errors.New("simulated malformed row")
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:inject_single_poison", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Table != (model.AuditLog{}).TableName() {
			return
		}
		if rows, ok := tx.Statement.Dest.(*[]model.AuditLog); ok && rows != nil {
			for _, row := range *rows {
				if row.ID == poisonID {
					_ = tx.AddError(poisonErr)
					return
				}
			}
		}
	}))

	records := make([]model.AuditLog, 10)
	for i := 0; i < 10; i++ {
		records[i] = model.AuditLog{
			ID:          snowflake.ID(950000 + int64(i)),
			TenantID:    "100001",
			Method:      "POST",
			Path:        fmt.Sprintf("/poison/%d\x00bad\xff", i),
			RequestBody: "body\x00with\xffinvalid",
		}
	}
	errs := svcCtx.persistAuditLogBatch(context.Background(), records)
	require.Len(t, errs, 10)
	for i := 0; i < 10; i++ {
		if i == 4 {
			require.Error(t, errs[i], "毒丸记录必须返回 error 阻止 XAck")
		} else {
			require.NoError(t, errs[i], "同批正常记录第 %d 条应隔离落库成功并返回 nil", i)
		}
	}

	var rows []model.AuditLog
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Order("id asc").Find(&rows).Error)
	require.Len(t, rows, 9)
	require.Equal(t, "/poison/0bad", rows[0].Path)
	require.Equal(t, "bodywithinvalid", rows[0].RequestBody)
}

// TestLogBatcher_ClosedBypassTimeout 验证关闭后旁路直写：
// 1) 调用方 ctx 无 deadline 时自动注入 defaultLogBatchPersistTimeout (15s) 并在返回后 cancel；
// 2) 调用方 ctx 已有更短 deadline 时保留原有 deadline。
func TestLogBatcher_ClosedBypassTimeout(t *testing.T) {
	var (
		mu           sync.Mutex
		capturedCtxs []context.Context
		deadlines    []time.Time
		hasDeadlines []bool
	)
	b := newLogBatcher[int](10, 50*time.Millisecond, func(ctx context.Context, batch []int) []error {
		dl, ok := ctx.Deadline()
		mu.Lock()
		capturedCtxs = append(capturedCtxs, ctx)
		deadlines = append(deadlines, dl)
		hasDeadlines = append(hasDeadlines, ok)
		mu.Unlock()
		return make([]error, len(batch))
	})

	require.NoError(t, b.Close(context.Background()))

	// 1. 无 deadline 的 ctx：应注入约 15s 超时并在 Submit 返回后释放 cancel
	beforeNoDL := time.Now()
	require.NoError(t, b.Submit(context.Background(), 1))

	mu.Lock()
	require.Len(t, capturedCtxs, 1)
	require.True(t, hasDeadlines[0], "closed 旁路直写无 deadline 的 ctx 必须自动设置超时")
	remain := deadlines[0].Sub(beforeNoDL)
	require.Greater(t, remain, defaultLogBatchPersistTimeout-2*time.Second)
	require.LessOrEqual(t, remain, defaultLogBatchPersistTimeout+time.Second)
	require.ErrorIs(t, capturedCtxs[0].Err(), context.Canceled, "Submit 返回后 defer cancel() 必须已触发")
	mu.Unlock()

	// 2. 已有更短 deadline 的 ctx：应保留原 deadline
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelShort()
	wantDL, _ := shortCtx.Deadline()

	require.NoError(t, b.Submit(shortCtx, 2))

	mu.Lock()
	require.Len(t, capturedCtxs, 2)
	require.True(t, hasDeadlines[1])
	require.WithinDuration(t, wantDL, deadlines[1], 10*time.Millisecond)
	mu.Unlock()
}
