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
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
)

func readDeskBacklogGauge(t *testing.T, collector *metrics.Collector, service, queue, state string) float64 {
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

// TestIntegrationDeskRiver_OptInOutboxCleanupAndDefaultDisabled 在真实 PostgreSQL 18（含 000025 与 river_desk）上验证：
// 1. 默认 OutboxCleanup.Enabled=false 时不启动 river_desk 也不触碰任何发件箱记录；
// 2. 独立库模式显式开启后，多副本共享 river_desk 仅单 Leader 触发一次 desk_outbox_cleanup，清理超期 status=1、保留死信并上报指标。
func TestIntegrationDeskRiver_OptInOutboxCleanupAndDefaultDisabled(t *testing.T) {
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
	require.NoError(t, job.MigrateRiverSchemas(t.Context(), adminPool, job.RiverSchemaDesk))

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	rows := []mq.OutboxRecord{
		{ID: snowflake.ID(8101), TenantID: "000000", Topic: "desk.sent.old", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusSent, NextRetryAt: now.Add(-10 * 24 * time.Hour), CreatedAt: now.Add(-10 * 24 * time.Hour), UpdatedAt: now.Add(-10 * 24 * time.Hour)},
		{ID: snowflake.ID(8102), TenantID: "000000", Topic: "desk.sent.fresh", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusSent, NextRetryAt: now.Add(-1 * 24 * time.Hour), CreatedAt: now.Add(-1 * 24 * time.Hour), UpdatedAt: now.Add(-1 * 24 * time.Hour)},
		{ID: snowflake.ID(8103), TenantID: "000000", Topic: "desk.dlq.keep", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusFailed, RetryCount: 5, MaxRetries: 5, NextRetryAt: now.Add(-10 * 24 * time.Hour), CreatedAt: now.Add(-10 * 24 * time.Hour), UpdatedAt: now.Add(-10 * 24 * time.Hour)},
	}
	for _, r := range rows {
		require.NoError(t, db.Table((mq.OutboxRecord{}).TableName()).Create(&r).Error)
	}

	// 1. 全部显式关闭：即使传入 PGX 池也不应启动 RiverRuntime。
	disabled := false
	offCfg := config.Config{
		OutboxCleanup:        config.OutboxCleanupConfig{Enabled: &disabled},
		ReportSessionCleanup: config.ReportSessionCleanupConfig{Enabled: &disabled},
		InboxCleanup:         config.InboxCleanupConfig{Enabled: &disabled},
	}
	lcOff := lifecycle.NewManager()
	jobsOff, err := StartDeskBackgroundJobs(t.Context(), &svc.ServiceContext{Config: offCfg, DB: db}, adminPool, lcOff)
	require.NoError(t, err)
	require.Nil(t, jobsOff.River)
	require.Nil(t, jobsOff.Fallback)
	require.Empty(t, jobsOff.Registered)
	require.NoError(t, lcOff.Shutdown(context.Background()))

	// 2. 显式开启 OutboxCleanup（关闭另外两项）：启动 2 个 desk 副本共享 river_desk。
	enabled := true
	onCfg := config.Config{
		River: config.RiverConfig{Schema: job.RiverSchemaDesk, MaxWorkers: 2},
		OutboxCleanup: config.OutboxCleanupConfig{
			Enabled:         &enabled,
			IntervalSeconds: 3600,
		},
		ReportSessionCleanup: config.ReportSessionCleanupConfig{Enabled: &disabled},
		InboxCleanup:         config.InboxCleanupConfig{Enabled: &disabled},
	}
	collector := metrics.NewCollector()
	startReplica := func() *lifecycle.Manager {
		pool, pErr := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
		require.NoError(t, pErr)
		lc := lifecycle.NewManager()
		lc.Register("desk-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
			pool.Close()
			return nil
		})
		jobs, startErr := StartDeskBackgroundJobs(
			t.Context(),
			&svc.ServiceContext{Config: onCfg, DB: db},
			pool,
			lc,
			WithDeskRiverTestOnly(true),
			WithDeskRiverMetrics(collector),
			WithDeskRiverFetchTimings(20*time.Millisecond, 50*time.Millisecond),
			WithDeskCleanerClock(func() time.Time { return now }),
		)
		require.NoError(t, startErr)
		require.NotNil(t, jobs.River)
		require.Equal(t, []string{OutboxCleanupRiverKind}, jobs.Registered)
		t.Cleanup(func() {
			_ = lc.Shutdown(context.Background())
			pool.Close()
		})
		return lc
	}

	lc1 := startReplica()
	lc2 := startReplica()

	require.Eventually(t, func() bool {
		var completed int
		_ = adminPool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_desk.river_job WHERE kind = $1 AND state = 'completed'`,
			OutboxCleanupRiverKind).Scan(&completed)
		return completed == 1
	}, 10*time.Second, 50*time.Millisecond)

	time.Sleep(300 * time.Millisecond)

	var totalJobs int
	require.NoError(t, adminPool.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM river_desk.river_job WHERE kind = $1`, OutboxCleanupRiverKind).Scan(&totalJobs))
	require.Equal(t, 1, totalJobs, "river_desk 多副本仅应触发一次 desk_outbox_cleanup")

	var remainingIDs []int64
	require.NoError(t, db.Table((mq.OutboxRecord{}).TableName()).Order("id ASC").Pluck("id", &remainingIDs).Error)
	require.Equal(t, []int64{8102, 8103}, remainingIDs)
	require.Equal(t, float64(1), readDeskBacklogGauge(t, collector, "desk", mq.OutboxBacklogQueueLabel, mq.OutboxBacklogStateDeadLetter))

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, lc1.Shutdown(stopCtx))
	require.NoError(t, lc2.Shutdown(stopCtx))
}
