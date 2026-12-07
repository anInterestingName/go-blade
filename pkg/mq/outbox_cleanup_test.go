package mq

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func readOutboxBacklogGauge(t *testing.T, collector *metrics.Collector, service, queue, state string) float64 {
	t.Helper()
	families, err := collector.Registry.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() != "blade_job_backlog_items" {
			continue
		}
		for _, m := range fam.GetMetric() {
			labels := make(map[string]string, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["service"] == service && labels["queue"] == queue && labels["state"] == state {
				return m.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("blade_job_backlog_items metric not found for service=%q queue=%q state=%q", service, queue, state)
	return 0
}

func newOutboxCleanupTestDB(t *testing.T, createTable bool) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	// 挂载多租户插件，验证清理器通过 Table(...) 真正覆盖所有租户而非仅 000000。
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	if createTable {
		require.NoError(t, db.AutoMigrate(&OutboxRecord{}))
	}
	return db
}

// TestOutboxCleanupConfig_DefaultsAndClamping 验证发件箱清理配置默认值与批次上限钳位。
func TestOutboxCleanupConfig_DefaultsAndClamping(t *testing.T) {
	var def OutboxCleanupConfig
	require.True(t, def.IsEnabled())
	require.Equal(t, time.Hour, def.EffectiveInterval())
	require.Equal(t, 7*24*time.Hour, def.EffectiveRetention())
	require.Equal(t, 500, def.EffectiveBatchSize())
	require.Equal(t, 20, def.EffectiveMaxBatches())
	require.Equal(t, 10*time.Minute, def.EffectiveAlertPendingAge())
	require.Equal(t, "mq", def.EffectiveServiceName())

	disabled := false
	custom := OutboxCleanupConfig{
		Enabled:         &disabled,
		Interval:        15 * time.Minute,
		Retention:       48 * time.Hour,
		BatchSize:       99999,
		MaxBatches:      5,
		AlertPendingAge: 3 * time.Minute,
		ServiceName:     "system",
	}
	require.False(t, custom.IsEnabled())
	require.Equal(t, 15*time.Minute, custom.EffectiveInterval())
	require.Equal(t, 48*time.Hour, custom.EffectiveRetention())
	require.Equal(t, MaxOutboxCleanupBatchSize, custom.EffectiveBatchSize())
	require.Equal(t, 5, custom.EffectiveMaxBatches())
	require.Equal(t, 3*time.Minute, custom.EffectiveAlertPendingAge())
	require.Equal(t, "system", custom.EffectiveServiceName())
}

// TestOutboxCleaner_DeletesOnlyExpiredSentAndPreservesPendingAndDeadLetter 验证仅物理删除超期 status=1 记录、
// 完整保留 status=0/2 并正确上报 blade_job_backlog_items 与脱敏告警日志。
func TestOutboxCleaner_DeletesOnlyExpiredSentAndPreservesPendingAndDeadLetter(t *testing.T) {
	capture := logger.CaptureForTest(t)

	db := newOutboxCleanupTestDB(t, true)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	collector := metrics.NewCollector()

	records := []OutboxRecord{
		// 超期已发（status=1，跨租户），应删除（共 3 条，含精确等于 cutoff 边界）。
		{ID: snowflake.ID(101), TenantID: "000000", Topic: "t.sent.old", Payload: `{"secret":"never-log-1"}`, Headers: `{}`, Status: OutboxStatusSent, NextRetryAt: now.Add(-10 * 24 * time.Hour), CreatedAt: now.Add(-10 * 24 * time.Hour), UpdatedAt: now.Add(-8 * 24 * time.Hour)},
		{ID: snowflake.ID(102), TenantID: "tenant_a", Topic: "t.sent.exact", Payload: `{"secret":"never-log-2"}`, Headers: `{}`, Status: OutboxStatusSent, NextRetryAt: now.Add(-8 * 24 * time.Hour), CreatedAt: now.Add(-8 * 24 * time.Hour), UpdatedAt: now.Add(-7 * 24 * time.Hour)},
		{ID: snowflake.ID(103), TenantID: "tenant_b", Topic: "t.sent.old2", Payload: `{"secret":"never-log-3"}`, Headers: `{}`, Status: OutboxStatusSent, NextRetryAt: now.Add(-9 * 24 * time.Hour), CreatedAt: now.Add(-9 * 24 * time.Hour), UpdatedAt: now.Add(-9 * 24 * time.Hour)},
		// 保留期内已发（status=1），必须保留。
		{ID: snowflake.ID(104), TenantID: "000000", Topic: "t.sent.fresh", Payload: `{}`, Headers: `{}`, Status: OutboxStatusSent, NextRetryAt: now.Add(-2 * time.Hour), CreatedAt: now.Add(-2 * time.Hour), UpdatedAt: now.Add(-7*24*time.Hour + time.Second)},
		// 死信记录（status=2，即使很旧也绝不可自动删除；共 2 条）。
		{ID: snowflake.ID(201), TenantID: "000000", Topic: "t.dlq.1", Payload: `{"token":"top-secret-payload"}`, Headers: `{}`, Status: OutboxStatusFailed, RetryCount: 5, MaxRetries: 5, NextRetryAt: now.Add(-30 * 24 * time.Hour), CreatedAt: now.Add(-30 * 24 * time.Hour), UpdatedAt: now.Add(-30 * 24 * time.Hour)},
		{ID: snowflake.ID(202), TenantID: "tenant_a", Topic: "t.dlq.2", Payload: `{"token":"top-secret-payload-2"}`, Headers: `{}`, Status: OutboxStatusFailed, RetryCount: 5, MaxRetries: 5, NextRetryAt: now.Add(-1 * time.Hour), CreatedAt: now.Add(-1 * time.Hour), UpdatedAt: now.Add(-1 * time.Hour)},
		// 超龄待投递（status=0，绝不删除且计入 pending_aged；共 2 条：1 条超时未投、1 条反复重试中）。
		{ID: snowflake.ID(301), TenantID: "000000", Topic: "t.pending.aged", Payload: `{}`, Headers: `{}`, Status: OutboxStatusPending, RetryCount: 0, MaxRetries: 5, NextRetryAt: now.Add(-15 * time.Minute), CreatedAt: now.Add(-15 * time.Minute), UpdatedAt: now.Add(-15 * time.Minute)},
		{ID: snowflake.ID(302), TenantID: "tenant_a", Topic: "t.pending.retrying", Payload: `{}`, Headers: `{}`, Status: OutboxStatusPending, RetryCount: 2, MaxRetries: 5, NextRetryAt: now.Add(30 * time.Second), CreatedAt: now.Add(-20 * time.Minute), UpdatedAt: now.Add(-1 * time.Minute)},
		// 正常新待投递（status=0，未超 10 分钟），不计入 pending_aged。
		{ID: snowflake.ID(303), TenantID: "000000", Topic: "t.pending.fresh", Payload: `{}`, Headers: `{}`, Status: OutboxStatusPending, RetryCount: 0, MaxRetries: 5, NextRetryAt: now.Add(-1 * time.Minute), CreatedAt: now.Add(-1 * time.Minute), UpdatedAt: now.Add(-1 * time.Minute)},
		// 未来延迟消息（status=0，retry_count=0 且 next_retry_at 在未来），不误报 pending_aged。
		{ID: snowflake.ID(304), TenantID: "000000", Topic: "t.pending.delayed", Payload: `{}`, Headers: `{}`, Status: OutboxStatusPending, RetryCount: 0, MaxRetries: 5, NextRetryAt: now.Add(2 * time.Hour), CreatedAt: now.Add(-1 * time.Hour), UpdatedAt: now.Add(-1 * time.Hour)},
	}
	for _, rec := range records {
		require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Table((OutboxRecord{}).TableName()).Create(&rec).Error)
	}

	cleaner := NewOutboxCleaner(
		db,
		OutboxCleanupConfig{
			ServiceName:     "system",
			Retention:       7 * 24 * time.Hour,
			BatchSize:       2,
			MaxBatches:      10,
			AlertPendingAge: 10 * time.Minute,
		},
		WithOutboxCleanerClock(func() time.Time { return now }),
		WithOutboxCleanerMetrics(collector),
	)

	res, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.False(t, res.Skipped)
	require.EqualValues(t, 3, res.DeletedSent)
	require.Equal(t, 2, res.Batches)
	require.False(t, res.Truncated)
	require.EqualValues(t, 2, res.DeadLetterCount)
	require.EqualValues(t, 2, res.PendingAgedCount)

	// 验证剩余记录：1 条 fresh sent + 2 条 dead letter + 4 条 pending = 7 条。
	var remainingIDs []int64
	require.NoError(t, db.Table((OutboxRecord{}).TableName()).Order("id ASC").Pluck("id", &remainingIDs).Error)
	require.Equal(t, []int64{104, 201, 202, 301, 302, 303, 304}, remainingIDs)

	// 验证 Prometheus 指标 blade_job_backlog_items 正确上报低基数标签。
	dlqGauge := readOutboxBacklogGauge(t, collector, "system", OutboxBacklogQueueLabel, OutboxBacklogStateDeadLetter)
	agedGauge := readOutboxBacklogGauge(t, collector, "system", OutboxBacklogQueueLabel, OutboxBacklogStatePendingAged)
	require.Equal(t, float64(2), dlqGauge)
	require.Equal(t, float64(2), agedGauge)

	// 验证告警日志已输出且严禁泄露业务 Payload 明文。
	entries := capture.Entries()
	var alertEntry map[string]any
	for _, entry := range entries {
		if entry[logger.FieldEvent] == "mq.outbox_cleanup.backlog_alert" {
			alertEntry = entry
			break
		}
	}
	require.NotNil(t, alertEntry)
	require.Equal(t, "ERROR", alertEntry[logger.FieldLevel])
	require.Equal(t, "mq.outbox_cleanup", alertEntry[logger.FieldComponent])
	require.Equal(t, true, alertEntry["alert"])
	require.Equal(t, float64(2), alertEntry["dead_letter_count"])
	require.Equal(t, float64(2), alertEntry["pending_aged_count"])
	logged := capture.Raw()
	require.NotContains(t, logged, "top-secret-payload")
	require.NotContains(t, logged, "never-log-")
}

// TestOutboxCleaner_TruncationDisabledAndMissingTable 验证批次上限截断、开关关闭及缺失表安全跳过。
func TestOutboxCleaner_TruncationDisabledAndMissingTable(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	// 1. 表不存在时通过 HasTable 安全跳过。
	noTableDB := newOutboxCleanupTestDB(t, false)
	resMissing, err := NewOutboxCleaner(noTableDB, OutboxCleanupConfig{ServiceName: "desk"}).RunOnce(context.Background())
	require.NoError(t, err)
	require.True(t, resMissing.Skipped)

	// 2. 开关关闭时直接跳过，不执行任何删除。
	db := newOutboxCleanupTestDB(t, true)
	for i := 1; i <= 5; i++ {
		rec := OutboxRecord{
			ID:          snowflake.ID(500 + i),
			TenantID:    "000000",
			Topic:       "t.sent.batch",
			Payload:     `{}`,
			Headers:     `{}`,
			Status:      OutboxStatusSent,
			NextRetryAt: now.Add(-10 * 24 * time.Hour),
			CreatedAt:   now.Add(-10 * 24 * time.Hour),
			UpdatedAt:   now.Add(-10*24*time.Hour + time.Duration(i)*time.Second),
		}
		require.NoError(t, db.Table((OutboxRecord{}).TableName()).Create(&rec).Error)
	}
	disabled := false
	resDisabled, err := NewOutboxCleaner(db, OutboxCleanupConfig{Enabled: &disabled, ServiceName: "system"}).RunOnce(context.Background())
	require.NoError(t, err)
	require.True(t, resDisabled.Skipped)
	require.Zero(t, resDisabled.DeletedSent)

	// 3. BatchSize=2、MaxBatches=2：第一轮删 4 条并标记 Truncated=true，第二轮删剩余 1 条并标记 Truncated=false。
	collector := metrics.NewCollector()
	cleaner := NewOutboxCleaner(
		db,
		OutboxCleanupConfig{
			ServiceName: "system",
			BatchSize:   2,
			MaxBatches:  2,
		},
		WithOutboxCleanerClock(func() time.Time { return now }),
		WithOutboxCleanerMetrics(collector),
	)
	r1, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 4, r1.DeletedSent)
	require.Equal(t, 2, r1.Batches)
	require.True(t, r1.Truncated)
	require.Equal(t, float64(0), readOutboxBacklogGauge(t, collector, "system", OutboxBacklogQueueLabel, OutboxBacklogStateDeadLetter))

	r2, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 1, r2.DeletedSent)
	require.Equal(t, 1, r2.Batches)
	require.False(t, r2.Truncated)
}
