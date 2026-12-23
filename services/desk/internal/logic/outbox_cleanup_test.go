package logic

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestStartDeskBackgroundJobs_DefaultDisabledAndEnabledSQLiteFallback 验证 desk 后台清理开关矩阵（默认仅启用会话与收件箱清理、全关闭时不启动、显式全开时均注册）与优雅停机。
func TestStartDeskBackgroundJobs_DefaultDisabledAndEnabledSQLiteFallback(t *testing.T) {
	require.Equal(t, "desk_outbox_cleanup", (OutboxCleanupArgs{}).Kind())
	require.Equal(t, "desk_report_design_session_cleanup", (ReportSessionCleanupArgs{}).Kind())
	require.Equal(t, "desk_inbox_cleanup", (InboxCleanupArgs{}).Kind())

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	// 1. 零配置默认态：OutboxCleanup 关闭，报表设计会话与收件箱清理默认启用。
	var defCfg config.Config
	require.True(t, HasEnabledDeskBackgroundJobs(defCfg))
	lcDef := lifecycle.NewManager()
	jobsDef, err := StartDeskBackgroundJobs(context.Background(), &svc.ServiceContext{Config: defCfg, DB: db}, nil, lcDef)
	require.NoError(t, err)
	require.Nil(t, jobsDef.River)
	require.NotNil(t, jobsDef.Fallback)
	require.Equal(t, []string{ReportSessionCleanupTaskName, InboxCleanupTaskName, NotifRetentionCleanupTaskName}, jobsDef.Registered)
	require.NoError(t, lcDef.Shutdown(context.Background()))

	// 2. 全部显式关闭：不启动任何调度器。
	disabled := false
	offCfg := config.Config{
		OutboxCleanup:         config.OutboxCleanupConfig{Enabled: &disabled},
		ReportSessionCleanup:  config.ReportSessionCleanupConfig{Enabled: &disabled},
		InboxCleanup:          config.InboxCleanupConfig{Enabled: &disabled},
		NotifRetentionCleanup: config.NotifRetentionCleanupConfig{Enabled: &disabled},
	}
	require.False(t, HasEnabledDeskBackgroundJobs(offCfg))
	lcOff := lifecycle.NewManager()
	jobsOff, err := StartDeskBackgroundJobs(context.Background(), &svc.ServiceContext{Config: offCfg, DB: db}, nil, lcOff)
	require.NoError(t, err)
	require.Nil(t, jobsOff.River)
	require.Nil(t, jobsOff.Fallback)
	require.Empty(t, jobsOff.Registered)
	require.NoError(t, lcOff.Shutdown(context.Background()))

	// 3. 显式开启 OutboxCleanup（同时关闭其他项）：在 SQLite / nil 池路径下安全回退到轻量 Scheduler 并支持优雅停机。
	enabled := true
	onCfg := config.Config{
		OutboxCleanup: config.OutboxCleanupConfig{
			Enabled:         &enabled,
			IntervalSeconds: 3600,
		},
		ReportSessionCleanup:  config.ReportSessionCleanupConfig{Enabled: &disabled},
		InboxCleanup:          config.InboxCleanupConfig{Enabled: &disabled},
		NotifRetentionCleanup: config.NotifRetentionCleanupConfig{Enabled: &disabled},
	}
	require.True(t, HasEnabledDeskBackgroundJobs(onCfg))
	lcOn := lifecycle.NewManager()
	jobsOn, err := StartDeskBackgroundJobs(context.Background(), &svc.ServiceContext{Config: onCfg, DB: db}, nil, lcOn)
	require.NoError(t, err)
	require.Nil(t, jobsOn.River)
	require.NotNil(t, jobsOn.Fallback)
	require.Equal(t, []string{OutboxCleanupTaskName}, jobsOn.Registered)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, lcOn.Shutdown(shutdownCtx))
}
