//go:build integration

package logic

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func readSystemBacklogGauge(t *testing.T, collector *metrics.Collector, service, queue, state string) float64 {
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

func openIsolatedSystemRiverPG(t *testing.T) (*gorm.DB, database.Config, *pgxpool.Pool) {
	t.Helper()
	migrationsDir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, migrationsDir)
	dsn := db.Dialector.(*postgres.Dialector).DSN
	dbCfg := database.Config{
		Driver:   database.DriverPostgres,
		DSN:      dsn,
		LogLevel: "silent",
	}
	adminPool, err := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
	require.NoError(t, err)
	t.Cleanup(adminPool.Close)
	require.NoError(t, job.MigrateRiverSchemas(t.Context(), adminPool, job.RiverSchemaSystem))
	return db, dbCfg, adminPool
}

// TestIntegrationSystemRiver_MultiReplicaOutboxAndLogCleanup 在真实 PostgreSQL 18（含 000025 索引）上验证：
// 1. 多副本共享 river_system 仅单 Leader 触发 system_outbox_cleanup，删除超期 status=1、保留 status=0/2 并上报 blade_job_backlog_items；
// 2. 默认 LogRetentionCleanup.Enabled=false 时不注册且不删除任何日志；
// 3. 显式启用 LogRetentionCleanup 后，system_log_retention_cleanup 在 river_system 上精确按表保留天数清理过期日志并优雅停机。
func TestIntegrationSystemRiver_MultiReplicaOutboxAndLogCleanup(t *testing.T) {
	db, dbCfg, adminPool := openIsolatedSystemRiverPG(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	// 1. 准备发件箱数据：2 条超期已发、1 条保留期内已发、1 条死信、1 条超龄待投递。
	outboxRows := []mq.OutboxRecord{
		{ID: snowflake.ID(6101), TenantID: "000000", Topic: "t.sent.old1", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusSent, NextRetryAt: now.Add(-10 * 24 * time.Hour), CreatedAt: now.Add(-10 * 24 * time.Hour), UpdatedAt: now.Add(-10 * 24 * time.Hour)},
		{ID: snowflake.ID(6102), TenantID: "100001", Topic: "t.sent.old2", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusSent, NextRetryAt: now.Add(-8 * 24 * time.Hour), CreatedAt: now.Add(-8 * 24 * time.Hour), UpdatedAt: now.Add(-8 * 24 * time.Hour)},
		{ID: snowflake.ID(6103), TenantID: "000000", Topic: "t.sent.keep", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusSent, NextRetryAt: now.Add(-2 * 24 * time.Hour), CreatedAt: now.Add(-2 * 24 * time.Hour), UpdatedAt: now.Add(-2 * 24 * time.Hour)},
		{ID: snowflake.ID(6104), TenantID: "000000", Topic: "t.dlq.keep", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusFailed, RetryCount: 5, MaxRetries: 5, NextRetryAt: now.Add(-30 * 24 * time.Hour), CreatedAt: now.Add(-30 * 24 * time.Hour), UpdatedAt: now.Add(-30 * 24 * time.Hour)},
		{ID: snowflake.ID(6105), TenantID: "000000", Topic: "t.pending.aged", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusPending, RetryCount: 0, MaxRetries: 5, NextRetryAt: now.Add(-30 * time.Minute), CreatedAt: now.Add(-30 * time.Minute), UpdatedAt: now.Add(-30 * time.Minute)},
	}
	for _, row := range outboxRows {
		require.NoError(t, db.Table((mq.OutboxRecord{}).TableName()).Create(&row).Error)
	}

	// 2. 准备三张日志表的过期与保留期数据。
	require.NoError(t, db.Exec(`INSERT INTO blade_log_api (id, tenant_id, service_name, method, path, created_at) VALUES
		(7101, '000000', 'system', 'GET', '/old', ?),
		(7102, '000000', 'system', 'GET', '/fresh', ?)`,
		now.Add(-45*24*time.Hour), now.Add(-5*24*time.Hour)).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_log_error (id, tenant_id, service_name, method, path, created_at) VALUES
		(7201, '000000', 'system', 'POST', '/err-old', ?),
		(7202, '000000', 'system', 'POST', '/err-keep', ?)`,
		now.Add(-120*24*time.Hour), now.Add(-60*24*time.Hour)).Error)
	require.NoError(t, db.Exec(`INSERT INTO blade_mail_delivery_log (id, scene_code, recipient_masked, send_status, tenant_id, create_time) VALUES
		(7301, 'LOGIN', 'a***@example.com', 'SENT', '000000', ?),
		(7302, 'LOGIN', 'b***@example.com', 'SENT', '000000', ?)`,
		now.Add(-40*24*time.Hour), now.Add(-10*24*time.Hour)).Error)

	// 阶段 A：默认配置（OutboxCleanup=true, LogRetentionCleanup=false）启动 2 个副本共享 river_system。
	collector := metrics.NewCollector()
	startReplica := func(cfg config.Config, wantRegistered []string) (*lifecycle.Manager, *pgxpool.Pool) {
		pool, pErr := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
		require.NoError(t, pErr)
		lc := lifecycle.NewManager()
		lc.Register("system-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
			pool.Close()
			return nil
		})
		jobs, startErr := StartSystemBackgroundJobs(
			t.Context(),
			&svc.ServiceContext{Config: cfg, DB: db},
			pool,
			lc,
			WithSystemRiverTestOnly(true),
			WithSystemRiverMetrics(collector),
			WithSystemRiverFetchTimings(20*time.Millisecond, 50*time.Millisecond),
			WithSystemCleanerClock(func() time.Time { return now }),
		)
		require.NoError(t, startErr)
		require.NotNil(t, jobs.River)
		require.Equal(t, wantRegistered, jobs.Registered)
		return lc, pool
	}

	defaultCfg := config.Config{
		River:         config.RiverConfig{Schema: job.RiverSchemaSystem, MaxWorkers: 2},
		OutboxCleanup: config.OutboxCleanupConfig{IntervalSeconds: 3600},
	}
	lc1, pool1 := startReplica(defaultCfg, []string{OutboxCleanupRiverKind})
	lc2, pool2 := startReplica(defaultCfg, []string{OutboxCleanupRiverKind})

	require.Eventually(t, func() bool {
		var completed int
		_ = adminPool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_system.river_job WHERE kind = $1 AND state = 'completed'`,
			OutboxCleanupRiverKind).Scan(&completed)
		return completed == 1
	}, 10*time.Second, 50*time.Millisecond)

	time.Sleep(300 * time.Millisecond)

	var outboxJobs int
	require.NoError(t, adminPool.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM river_system.river_job WHERE kind = $1`, OutboxCleanupRiverKind).Scan(&outboxJobs))
	require.Equal(t, 1, outboxJobs, "river_system 多副本仅应触发一次 system_outbox_cleanup")

	var remainingOutbox []int64
	require.NoError(t, db.Table((mq.OutboxRecord{}).TableName()).Order("id ASC").Pluck("id", &remainingOutbox).Error)
	require.Equal(t, []int64{6103, 6104, 6105}, remainingOutbox)
	require.Equal(t, float64(1), readSystemBacklogGauge(t, collector, "system", mq.OutboxBacklogQueueLabel, mq.OutboxBacklogStateDeadLetter))
	require.Equal(t, float64(1), readSystemBacklogGauge(t, collector, "system", mq.OutboxBacklogQueueLabel, mq.OutboxBacklogStatePendingAged))

	// 日志留存清理默认关闭：三张日志表 6 条记录均应原样保留。
	var apiCnt, errCnt, mailCnt int64
	require.NoError(t, db.Table(tableLogAPI).Count(&apiCnt).Error)
	require.NoError(t, db.Table(tableLogError).Count(&errCnt).Error)
	require.NoError(t, db.Table(tableMailDeliveryLog).Count(&mailCnt).Error)
	require.EqualValues(t, 2, apiCnt)
	require.EqualValues(t, 2, errCnt)
	require.EqualValues(t, 2, mailCnt)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, lc1.Shutdown(shutdownCtx))
	require.NoError(t, lc2.Shutdown(shutdownCtx))
	cancel()
	pool1.Close()
	pool2.Close()

	// 阶段 B：显式启用 LogRetentionCleanup（短间隔 1s）接入 river_system，验证三张表按各自保留期精确清理。
	enabled := true
	disabled := false
	logOnlyCfg := config.Config{
		River:         config.RiverConfig{Schema: job.RiverSchemaSystem, MaxWorkers: 2},
		OutboxCleanup: config.OutboxCleanupConfig{Enabled: &disabled},
		LogRetentionCleanup: config.LogRetentionCleanupConfig{
			Enabled:         &enabled,
			IntervalSeconds: 1,
		},
	}
	lcLog, poolLog := startReplica(logOnlyCfg, []string{LogRetentionCleanupRiverKind})
	defer func() {
		_ = lcLog.Shutdown(context.Background())
		poolLog.Close()
	}()

	require.Eventually(t, func() bool {
		var completed int
		_ = adminPool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_system.river_job WHERE kind = $1 AND state = 'completed'`,
			LogRetentionCleanupRiverKind).Scan(&completed)
		return completed >= 1
	}, 10*time.Second, 50*time.Millisecond)

	var remAPI, remErr, remMail []int64
	require.NoError(t, db.Table(tableLogAPI).Order("id ASC").Pluck("id", &remAPI).Error)
	require.NoError(t, db.Table(tableLogError).Order("id ASC").Pluck("id", &remErr).Error)
	require.NoError(t, db.Table(tableMailDeliveryLog).Order("id ASC").Pluck("id", &remMail).Error)
	require.Equal(t, []int64{7102}, remAPI)
	require.Equal(t, []int64{7202}, remErr)
	require.Equal(t, []int64{7302}, remMail)

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	require.NoError(t, lcLog.Shutdown(stopCtx))
}
