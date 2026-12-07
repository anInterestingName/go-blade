package logic

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func openLogCleanupSQLiteDB(t *testing.T, createTables ...string) *gorm.DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "system_log_cleanup.db")
	db, err := gorm.Open(sqlite.Open(dbPath), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	ddlMap := map[string]string{
		tableLogAPI: `
			CREATE TABLE blade_log_api (
				id INTEGER PRIMARY KEY,
				tenant_id VARCHAR(12) NOT NULL DEFAULT '000000',
				path VARCHAR(255) NOT NULL DEFAULT '',
				created_at DATETIME NOT NULL
			);
			CREATE INDEX idx_log_api_created_id ON blade_log_api (created_at, id);
		`,
		tableMailDeliveryLog: `
			CREATE TABLE blade_mail_delivery_log (
				id INTEGER PRIMARY KEY,
				tenant_id VARCHAR(12) NOT NULL DEFAULT '000000',
				scene_code VARCHAR(64) NOT NULL DEFAULT '',
				create_time DATETIME NOT NULL
			);
			CREATE INDEX idx_mail_delivery_log_created_id ON blade_mail_delivery_log (create_time, id);
		`,
		tableLogError: `
			CREATE TABLE blade_log_error (
				id INTEGER PRIMARY KEY,
				tenant_id VARCHAR(12) NOT NULL DEFAULT '000000',
				error_type VARCHAR(64) NOT NULL DEFAULT '',
				created_at DATETIME NOT NULL
			);
			CREATE INDEX idx_log_error_created_id ON blade_log_error (created_at, id);
		`,
		tableLogUsual: `
			CREATE TABLE blade_log_usual (
				id INTEGER PRIMARY KEY,
				tenant_id VARCHAR(12) NOT NULL DEFAULT '000000',
				service_id VARCHAR(64) NOT NULL DEFAULT '',
				log_level VARCHAR(32) NOT NULL DEFAULT 'INFO',
				create_time DATETIME NOT NULL
			);
			CREATE INDEX idx_log_usual_create_time_id ON blade_log_usual (create_time, id);
		`,
	}

	targets := createTables
	if len(targets) == 0 {
		targets = []string{tableLogAPI, tableMailDeliveryLog, tableLogError, tableLogUsual}
	}
	for _, tbl := range targets {
		require.NoError(t, db.Exec(ddlMap[tbl]).Error)
	}
	return db
}

func countRows(t *testing.T, db *gorm.DB, table string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(context.Background())).Table(table).Count(&n).Error)
	return n
}

func TestLogRetentionCleaner_DisabledByDefaultDeletesNothing(t *testing.T) {
	db := openLogCleanupSQLiteDB(t)
	now := time.Date(2026, 12, 6, 3, 30, 0, 0, time.UTC)
	ancient := now.Add(-400 * 24 * time.Hour)

	require.NoError(t, db.Exec(`INSERT INTO blade_log_api (id, tenant_id, path, created_at) VALUES (1, '000000', '/a', ?)`, ancient).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_mail_delivery_log (id, tenant_id, scene_code, create_time) VALUES (2, '000000', 'login', ?)`, ancient).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_log_error (id, tenant_id, error_type, created_at) VALUES (3, '000000', 'panic', ?)`, ancient).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_log_usual (id, tenant_id, service_id, log_level, create_time) VALUES (4, '000000', 'saber-web', 'ERROR', ?)`, ancient).Error)

	// 零值配置默认 Enabled=false，绝不删除任何日志
	cleaner := NewLogRetentionCleaner(db, config.LogRetentionCleanupConfig{}, func() time.Time { return now })
	res, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Zero(t, res.APILog.Deleted)
	assert.Zero(t, res.MailDeliveryLog.Deleted)
	assert.Zero(t, res.ErrorLog.Deleted)
	assert.Zero(t, res.UsualLog.Deleted)

	assert.Equal(t, int64(1), countRows(t, db, tableLogAPI))
	assert.Equal(t, int64(1), countRows(t, db, tableMailDeliveryLog))
	assert.Equal(t, int64(1), countRows(t, db, tableLogError))
	assert.Equal(t, int64(1), countRows(t, db, tableLogUsual))
}

func TestLogRetentionCleaner_PerTableBoundariesAndCrossTenant(t *testing.T) {
	db := openLogCleanupSQLiteDB(t)
	now := time.Date(2026, 12, 6, 3, 30, 0, 0, time.UTC)

	// blade_log_api（默认 30 天）：跨多租户写入 2 条超期 + 1 条刚好边界 + 2 条保留
	require.NoError(t, db.Exec(`INSERT INTO blade_log_api (id, tenant_id, path, created_at) VALUES
		(101, '000000', '/old1', ?),
		(102, '100002', '/old2', ?),
		(103, '100003', '/edge', ?),
		(104, '000000', '/keep1', ?),
		(105, '100002', '/keep2', ?)`,
		now.Add(-31*24*time.Hour),
		now.Add(-45*24*time.Hour),
		now.Add(-30*24*time.Hour),
		now.Add(-29*24*time.Hour),
		now.Add(-1*time.Hour),
	).Error)

	// blade_mail_delivery_log（自定义 15 天，时间列 create_time）：2 条超期 + 1 条保留
	require.NoError(t, db.Exec(`INSERT INTO blade_mail_delivery_log (id, tenant_id, scene_code, create_time) VALUES
		(201, '000000', 'verify', ?),
		(202, '100002', 'reset', ?),
		(203, '100002', 'keep', ?)`,
		now.Add(-16*24*time.Hour),
		now.Add(-15*24*time.Hour),
		now.Add(-14*24*time.Hour),
	).Error)

	// blade_log_error（默认 90 天）：2 条超期 + 2 条保留（含 45 天前，大于 API 30 天但小于 90 天）
	require.NoError(t, db.Exec(`INSERT INTO blade_log_error (id, tenant_id, error_type, created_at) VALUES
		(301, '000000', 'err1', ?),
		(302, '100002', 'err2', ?),
		(303, '100002', 'keep45d', ?),
		(304, '000000', 'keep89d', ?)`,
		now.Add(-91*24*time.Hour),
		now.Add(-90*24*time.Hour),
		now.Add(-45*24*time.Hour),
		now.Add(-89*24*time.Hour),
	).Error)

	// blade_log_usual（默认 30 天，时间列 create_time）：跨租户 2 条超期 + 1 条刚好边界 + 2 条保留
	require.NoError(t, db.Exec(`INSERT INTO blade_log_usual (id, tenant_id, service_id, log_level, create_time) VALUES
		(401, '000000', 'saber-web', 'ERROR', ?),
		(402, '100002', 'service-system', 'WARN', ?),
		(403, '100003', 'saber-web', 'INFO', ?),
		(404, '000000', 'saber-web', 'INFO', ?),
		(405, '100002', 'saber-web', 'ERROR', ?)`,
		now.Add(-35*24*time.Hour),
		now.Add(-31*24*time.Hour),
		now.Add(-30*24*time.Hour),
		now.Add(-29*24*time.Hour),
		now.Add(-1*time.Hour),
	).Error)

	capture := logger.CaptureForTest(t)
	enabled := true
	mailDays := 15
	cleaner := NewLogRetentionCleaner(db, config.LogRetentionCleanupConfig{
		Enabled:                      &enabled,
		MailDeliveryLogRetentionDays: &mailDays,
	}, func() time.Time { return now })

	// 即使调用方上下文绑定了单个租户，日志留存清理仍应跨全平台租户执行
	res, err := cleaner.RunOnce(tenant.WithTenant(context.Background(), "000000"))
	require.NoError(t, err)

	assert.Equal(t, int64(3), res.APILog.Deleted)
	assert.Equal(t, 1, res.APILog.Batches)
	assert.False(t, res.APILog.Truncated)
	assert.False(t, res.APILog.Skipped)

	assert.Equal(t, int64(2), res.MailDeliveryLog.Deleted)
	assert.Equal(t, 1, res.MailDeliveryLog.Batches)
	assert.False(t, res.MailDeliveryLog.Truncated)

	assert.Equal(t, int64(2), res.ErrorLog.Deleted)
	assert.Equal(t, 1, res.ErrorLog.Batches)
	assert.False(t, res.ErrorLog.Truncated)

	assert.Equal(t, int64(3), res.UsualLog.Deleted)
	assert.Equal(t, 1, res.UsualLog.Batches)
	assert.False(t, res.UsualLog.Truncated)
	assert.False(t, res.UsualLog.Skipped)

	assert.Equal(t, int64(2), countRows(t, db, tableLogAPI))
	assert.Equal(t, int64(1), countRows(t, db, tableMailDeliveryLog))
	assert.Equal(t, int64(2), countRows(t, db, tableLogError))
	assert.Equal(t, int64(2), countRows(t, db, tableLogUsual))

	// 验证通过 pkg/logger 输出四表结构化统计日志
	entries := capture.Entries()
	require.Len(t, entries, 1)
	assert.Equal(t, "INFO", entries[0][logger.FieldLevel])
	assert.Equal(t, "system.log_cleanup", entries[0][logger.FieldComponent])
	assert.Equal(t, "system.log_cleanup.completed", entries[0][logger.FieldEvent])
	assert.Equal(t, float64(3), entries[0]["api_deleted"])
	assert.Equal(t, float64(2), entries[0]["mail_deleted"])
	assert.Equal(t, float64(2), entries[0]["error_deleted"])
	assert.Equal(t, float64(3), entries[0]["usual_deleted"])
}

func TestLogRetentionCleaner_MaxBatchesTruncation(t *testing.T) {
	db := openLogCleanupSQLiteDB(t, tableLogAPI)
	now := time.Date(2026, 12, 6, 3, 30, 0, 0, time.UTC)

	for i := 1; i <= 7; i++ {
		ts := now.Add(-time.Duration(40+i) * 24 * time.Hour)
		require.NoError(t, db.Exec(`INSERT INTO blade_log_api (id, tenant_id, path, created_at) VALUES (?, '000000', '/old', ?)`, i, ts).Error)
	}
	require.NoError(t, db.Exec(`INSERT INTO blade_log_api (id, tenant_id, path, created_at) VALUES (99, '000000', '/live', ?)`, now.Add(-time.Hour)).Error)

	enabled := true
	cleaner := NewLogRetentionCleaner(db, config.LogRetentionCleanupConfig{
		Enabled:          &enabled,
		BatchSize:        2,
		MaxBatchesPerRun: 2,
	}, func() time.Time { return now })

	// 第 1 轮：最多删 2 批 * 2 条 = 4 条，且 Truncated = true
	res1, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(4), res1.APILog.Deleted)
	assert.Equal(t, 2, res1.APILog.Batches)
	assert.True(t, res1.APILog.Truncated)
	assert.True(t, res1.MailDeliveryLog.Skipped, "未建表应通过 HasTable 安全跳过")
	assert.True(t, res1.ErrorLog.Skipped, "未建表应通过 HasTable 安全跳过")
	assert.True(t, res1.UsualLog.Skipped, "未建表应通过 HasTable 安全跳过")
	assert.Equal(t, int64(4), countRows(t, db, tableLogAPI))

	// 第 2 轮：删完剩余 3 条过期记录，保留 1 条活跃记录，Truncated = false
	res2, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(3), res2.APILog.Deleted)
	assert.Equal(t, 2, res2.APILog.Batches)
	assert.False(t, res2.APILog.Truncated)
	assert.Equal(t, int64(1), countRows(t, db, tableLogAPI))
}

func TestLogRetentionCleaner_SkipWhenRetentionDaysNonPositive(t *testing.T) {
	db := openLogCleanupSQLiteDB(t)
	now := time.Date(2026, 12, 6, 3, 30, 0, 0, time.UTC)
	ancient := now.Add(-200 * 24 * time.Hour)

	require.NoError(t, db.Exec(`INSERT INTO blade_log_api (id, tenant_id, path, created_at) VALUES (1, '000000', '/a', ?)`, ancient).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_mail_delivery_log (id, tenant_id, scene_code, create_time) VALUES (2, '000000', 'login', ?)`, ancient).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_log_error (id, tenant_id, error_type, created_at) VALUES (3, '000000', 'err', ?)`, ancient).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_log_usual (id, tenant_id, service_id, log_level, create_time) VALUES (4, '000000', 'saber-web', 'ERROR', ?)`, ancient).Error)

	enabled := true
	zeroDays := 0
	negDays := -5
	cleaner := NewLogRetentionCleaner(db, config.LogRetentionCleanupConfig{
		Enabled:               &enabled,
		APILogRetentionDays:   &zeroDays,
		ErrorLogRetentionDays: &negDays,
		UsualLogRetentionDays: &zeroDays,
	}, func() time.Time { return now })

	res, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.True(t, res.APILog.Skipped)
	assert.Zero(t, res.APILog.Deleted)
	assert.False(t, res.MailDeliveryLog.Skipped)
	assert.Equal(t, int64(1), res.MailDeliveryLog.Deleted)
	assert.True(t, res.ErrorLog.Skipped)
	assert.Zero(t, res.ErrorLog.Deleted)
	assert.True(t, res.UsualLog.Skipped)
	assert.Zero(t, res.UsualLog.Deleted)

	assert.Equal(t, int64(1), countRows(t, db, tableLogAPI))
	assert.Equal(t, int64(0), countRows(t, db, tableMailDeliveryLog))
	assert.Equal(t, int64(1), countRows(t, db, tableLogError))
	assert.Equal(t, int64(1), countRows(t, db, tableLogUsual))
}

func TestLogRetentionCleaner_UsualLogBatchTruncation(t *testing.T) {
	db := openLogCleanupSQLiteDB(t, tableLogUsual)
	now := time.Date(2026, 12, 6, 3, 30, 0, 0, time.UTC)

	for i := 1; i <= 5; i++ {
		ts := now.Add(-time.Duration(35+i) * 24 * time.Hour)
		require.NoError(t, db.Exec(`INSERT INTO blade_log_usual (id, tenant_id, service_id, log_level, create_time) VALUES (?, '000000', 'saber-web', 'ERROR', ?)`, i, ts).Error)
	}
	require.NoError(t, db.Exec(`INSERT INTO blade_log_usual (id, tenant_id, service_id, log_level, create_time) VALUES (99, '000000', 'saber-web', 'INFO', ?)`, now.Add(-time.Hour)).Error)

	enabled := true
	usualDays := 30
	cleaner := NewLogRetentionCleaner(db, config.LogRetentionCleanupConfig{
		Enabled:               &enabled,
		BatchSize:             2,
		MaxBatchesPerRun:      2,
		UsualLogRetentionDays: &usualDays,
	}, func() time.Time { return now })

	res1, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(4), res1.UsualLog.Deleted)
	assert.Equal(t, 2, res1.UsualLog.Batches)
	assert.True(t, res1.UsualLog.Truncated)
	assert.Equal(t, int64(2), countRows(t, db, tableLogUsual))

	res2, err := cleaner.RunOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), res2.UsualLog.Deleted)
	assert.Equal(t, 1, res2.UsualLog.Batches)
	assert.False(t, res2.UsualLog.Truncated)
	assert.Equal(t, int64(1), countRows(t, db, tableLogUsual))
}

func TestRegisterLogRetentionCleanupWorker(t *testing.T) {
	db := openLogCleanupSQLiteDB(t)
	dummyPool := &pgxpool.Pool{}

	// 1. 默认关闭时返回 (false, nil)
	rtDisabled, err := job.NewRiverRuntime(dummyPool, job.RiverRuntimeConfig{Schema: job.RiverSchemaSystem, ServiceName: "system"})
	require.NoError(t, err)
	registered, err := RegisterLogRetentionCleanupWorker(rtDisabled, db, config.LogRetentionCleanupConfig{})
	require.NoError(t, err)
	assert.False(t, registered)

	// 2. 开启默认 Cron 调度注册成功
	enabled := true
	rtCron, err := job.NewRiverRuntime(dummyPool, job.RiverRuntimeConfig{Schema: job.RiverSchemaSystem, ServiceName: "system"})
	require.NoError(t, err)
	registered, err = RegisterLogRetentionCleanupWorker(rtCron, db, config.LogRetentionCleanupConfig{
		Enabled:  &enabled,
		CronSpec: "CRON_TZ=Asia/Shanghai 0 30 3 * * *",
	})
	require.NoError(t, err)
	assert.True(t, registered)

	// 3. 开启固定间隔调度注册成功
	rtInterval, err := job.NewRiverRuntime(dummyPool, job.RiverRuntimeConfig{Schema: job.RiverSchemaSystem, ServiceName: "system"})
	require.NoError(t, err)
	registered, err = RegisterLogRetentionCleanupWorker(rtInterval, db, config.LogRetentionCleanupConfig{
		Enabled:         &enabled,
		IntervalSeconds: 3600,
	})
	require.NoError(t, err)
	assert.True(t, registered)

	// 4. 非法 Cron 表达式 Fail-Closed 返回 ErrInvalidCronSpec
	rtBad, err := job.NewRiverRuntime(dummyPool, job.RiverRuntimeConfig{Schema: job.RiverSchemaSystem, ServiceName: "system"})
	require.NoError(t, err)
	registered, err = RegisterLogRetentionCleanupWorker(rtBad, db, config.LogRetentionCleanupConfig{
		Enabled:  &enabled,
		CronSpec: "not-a-cron",
	})
	require.ErrorIs(t, err, job.ErrInvalidCronSpec)
	assert.False(t, registered)
}
