package logic

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/report"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func openDeskCleanupTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "desk_cleanup.db")), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&report.Session{}, &model.InboxItem{}))
	return db
}

func TestReportSessionCleaner_DeletesExpiredAndPreservesGraceAndActive(t *testing.T) {
	db := openDeskCleanupTestDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	nowUnix := now.Unix()
	crossDB := db.WithContext(tenant.WithCrossTenant(context.Background()))

	var rows []report.Session
	for i := 0; i < 4; i++ {
		tid := "000000"
		if i%2 == 1 {
			tid = "100002"
		}
		rows = append(rows, report.Session{
			Digest:    fmt.Sprintf("exp-%02d", i),
			TenantID:  tid,
			UserID:    snowflake.ID(100 + i),
			ReportID:  snowflake.ID(200 + i),
			Revision:  1,
			TokenID:   "jti",
			ExpiresAt: nowUnix - 7200 - int64(i*60),
		})
	}
	rows = append(rows,
		report.Session{Digest: "exp-edge", TenantID: "000000", UserID: 105, ReportID: 205, Revision: 1, TokenID: "jti", ExpiresAt: nowUnix - 3600},
		report.Session{Digest: "grace-00", TenantID: "000000", UserID: 106, ReportID: 206, Revision: 1, TokenID: "jti", ExpiresAt: nowUnix - 1800},
		report.Session{Digest: "live-00", TenantID: "100002", UserID: 107, ReportID: 207, Revision: 1, TokenID: "jti", ExpiresAt: nowUnix + 600},
	)
	require.NoError(t, crossDB.Create(&rows).Error)

	// 1. 关闭开关时不清理
	disabled := false
	resOff, err := NewReportSessionCleaner(db, config.ReportSessionCleanupConfig{Enabled: &disabled}, func() time.Time { return now }).RunOnce(context.Background())
	require.NoError(t, err)
	assert.True(t, resOff.Skipped)
	assert.Zero(t, resOff.Deleted)

	// 2. 分批与截断：BatchSize=2, MaxBatchesPerRun=2 -> 清理 4 条，Truncated=true
	cleaner := NewReportSessionCleaner(db, config.ReportSessionCleanupConfig{
		BatchSize:        2,
		MaxBatchesPerRun: 2,
	}, func() time.Time { return now })

	res1, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(4), res1.Deleted)
	assert.Equal(t, 2, res1.Batches)
	assert.True(t, res1.Truncated)

	// 3. 下一轮清空剩余 1 条边界过期记录，保留宽限期与未到期记录
	res2, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), res2.Deleted)
	assert.Equal(t, 1, res2.Batches)
	assert.False(t, res2.Truncated)

	var remaining []string
	require.NoError(t, crossDB.Table((report.Session{}).TableName()).Order("digest ASC").Pluck("digest", &remaining).Error)
	assert.Equal(t, []string{"grace-00", "live-00"}, remaining)
}

func TestInboxCleaner_DeletesOnlyOldReadNonOpenAndPreservesUnreadAndOpen(t *testing.T) {
	db := openDeskCleanupTestDB(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-31 * 24 * time.Hour)
	edgeTime := now.Add(-30 * 24 * time.Hour)
	freshTime := now.Add(-10 * 24 * time.Hour)
	crossDB := db.WithContext(tenant.WithCrossTenant(context.Background()))

	makeInbox := func(id int64, tenantID string, isRead bool, actionStatus string, createTime time.Time) model.InboxItem {
		return model.InboxItem{
			ID:              snowflake.ID(id),
			RecipientUserID: snowflake.ID(3000 + id),
			EventType:       model.InboxEventPaymentRefundResult,
			BizType:         model.InboxBizTypePaymentRefund,
			BizID:           snowflake.ID(4000 + id),
			Title:           fmt.Sprintf("item-%d", id),
			ActionStatus:    actionStatus,
			IsRead:          isRead,
			ChannelMask:     model.InboxChannelMaskInbox,
			TenantID:        tenantID,
			CreateTime:      createTime,
			UpdateTime:      createTime,
			Status:          1,
			IsDeleted:       0,
		}
	}

	deletedRow := makeInbox(40, "000000", true, model.InboxActionStatusHandled, oldTime)
	deletedRow.IsDeleted = 1

	items := []model.InboxItem{
		// 应被清理：超期 + 已读 + 非 OPEN（HANDLED / INFO，跨租户）
		makeInbox(1, "000000", true, model.InboxActionStatusHandled, oldTime),
		makeInbox(2, "100002", true, model.InboxActionStatusInfo, oldTime.Add(-time.Hour)),
		makeInbox(3, "000000", true, model.InboxActionStatusHandled, edgeTime),
		// 必须严格保留：超期但未读
		makeInbox(10, "000000", false, model.InboxActionStatusHandled, oldTime),
		makeInbox(11, "100002", false, model.InboxActionStatusInfo, oldTime),
		makeInbox(12, "000000", false, model.InboxActionStatusOpen, oldTime),
		// 必须严格保留：超期且已读，但 action_status == 'OPEN'
		makeInbox(20, "000000", true, model.InboxActionStatusOpen, oldTime),
		makeInbox(21, "100002", true, model.InboxActionStatusOpen, edgeTime),
		// 必须严格保留：未超期的已读闭环条目
		makeInbox(30, "000000", true, model.InboxActionStatusHandled, freshTime),
		makeInbox(31, "100002", true, model.InboxActionStatusInfo, freshTime),
		// 必须保留（不命中 ix_desk_inbox_cleanup is_deleted = 0 谓词）
		deletedRow,
	}
	require.NoError(t, crossDB.Create(&items).Error)

	// 1. 关闭开关不清理
	disabled := false
	resOff, err := NewInboxCleaner(db, config.InboxCleanupConfig{Enabled: &disabled}, func() time.Time { return now }).RunOnce(context.Background())
	require.NoError(t, err)
	assert.True(t, resOff.Skipped)
	assert.Zero(t, resOff.Deleted)

	// 2. 分批截断：BatchSize=2, MaxBatchesPerRun=1 -> 删除 2 条，Truncated=true
	cleaner := NewInboxCleaner(db, config.InboxCleanupConfig{
		RetentionDays:    30,
		BatchSize:        2,
		MaxBatchesPerRun: 1,
	}, func() time.Time { return now })

	res1, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(2), res1.Deleted)
	assert.Equal(t, 1, res1.Batches)
	assert.True(t, res1.Truncated)

	// 3. 下一轮删除剩余 1 条，并严格保留全部未读、OPEN、未超期及已逻辑删除条目
	res2, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)
	assert.Equal(t, int64(1), res2.Deleted)
	assert.Equal(t, 1, res2.Batches)
	assert.False(t, res2.Truncated)

	var remainingIDs []int64
	require.NoError(t, crossDB.Table((model.InboxItem{}).TableName()).Order("id ASC").Pluck("id", &remainingIDs).Error)
	assert.Equal(t, []int64{10, 11, 12, 20, 21, 30, 31, 40}, remainingIDs)
}

func TestStartDeskBackgroundJobs_AllFourJobsRegisteredInFallback(t *testing.T) {
	db := openDeskCleanupTestDB(t)
	enabled := true
	cfg := config.Config{
		OutboxCleanup:         config.OutboxCleanupConfig{Enabled: &enabled, IntervalSeconds: 3600},
		ReportSessionCleanup:  config.ReportSessionCleanupConfig{Enabled: &enabled, IntervalSeconds: 3600},
		InboxCleanup:          config.InboxCleanupConfig{Enabled: &enabled, IntervalSeconds: 3600},
		NotifRetentionCleanup: config.NotifRetentionCleanupConfig{Enabled: &enabled, IntervalSeconds: 3600},
	}
	lc := lifecycle.NewManager()
	jobs, err := StartDeskBackgroundJobs(context.Background(), &svc.ServiceContext{Config: cfg, DB: db}, nil, lc)
	require.NoError(t, err)
	require.NotNil(t, jobs.Fallback)
	require.Equal(t, []string{OutboxCleanupTaskName, ReportSessionCleanupTaskName, InboxCleanupTaskName, NotifRetentionCleanupTaskName}, jobs.Registered)

	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, lc.Shutdown(stopCtx))
}
