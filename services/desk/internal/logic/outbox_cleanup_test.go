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

// TestStartDeskBackgroundJobs_DefaultDisabledAndEnabledSQLiteFallback 验证 desk 发件箱清理默认关闭、显式开启时回退轻量调度并可优雅停机。
func TestStartDeskBackgroundJobs_DefaultDisabledAndEnabledSQLiteFallback(t *testing.T) {
	require.Equal(t, "desk_outbox_cleanup", (OutboxCleanupArgs{}).Kind())

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	// 1. 零配置默认关闭：不启动任何调度器。
	var defCfg config.Config
	require.False(t, HasEnabledDeskBackgroundJobs(defCfg))
	lcDef := lifecycle.NewManager()
	jobsDef, err := StartDeskBackgroundJobs(context.Background(), &svc.ServiceContext{Config: defCfg, DB: db}, nil, lcDef)
	require.NoError(t, err)
	require.Nil(t, jobsDef.River)
	require.Nil(t, jobsDef.Fallback)
	require.Empty(t, jobsDef.Registered)
	require.NoError(t, lcDef.Shutdown(context.Background()))

	// 2. 显式开启：在 SQLite / nil 池路径下安全回退到轻量 Scheduler 并支持优雅停机。
	enabled := true
	onCfg := config.Config{
		OutboxCleanup: config.OutboxCleanupConfig{
			Enabled:         &enabled,
			IntervalSeconds: 3600,
		},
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
