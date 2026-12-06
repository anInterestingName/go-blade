package logic

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestStartSystemBackgroundJobs_SQLiteFallbackAndSwitches 验证 system 后台任务在 SQLite 回退路径下的默认开关（Outbox 开、Log 关）与独立切换。
func TestStartSystemBackgroundJobs_SQLiteFallbackAndSwitches(t *testing.T) {
	require.Equal(t, "system_outbox_cleanup", (OutboxCleanupArgs{}).Kind())
	require.Equal(t, "system_log_retention_cleanup", (LogRetentionCleanupArgs{}).Kind())

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	// 1. 默认配置：OutboxCleanup 启用、LogRetentionCleanup 严格关闭。
	var defCfg config.Config
	require.True(t, HasEnabledSystemBackgroundJobs(defCfg))
	lcDef := lifecycle.NewManager()
	jobsDef, err := StartSystemBackgroundJobs(context.Background(), &svc.ServiceContext{Config: defCfg, DB: db}, nil, lcDef)
	require.NoError(t, err)
	require.Nil(t, jobsDef.River)
	require.NotNil(t, jobsDef.Fallback)
	require.Equal(t, []string{OutboxCleanupTaskName}, jobsDef.Registered)
	require.NoError(t, lcDef.Shutdown(context.Background()))

	// 2. 全部显式关闭：不启动任何调度器。
	disabled := false
	offCfg := config.Config{
		OutboxCleanup:       config.OutboxCleanupConfig{Enabled: &disabled},
		LogRetentionCleanup: config.LogRetentionCleanupConfig{Enabled: &disabled},
	}
	require.False(t, HasEnabledSystemBackgroundJobs(offCfg))
	lcOff := lifecycle.NewManager()
	jobsOff, err := StartSystemBackgroundJobs(context.Background(), &svc.ServiceContext{Config: offCfg, DB: db}, nil, lcOff)
	require.NoError(t, err)
	require.Nil(t, jobsOff.River)
	require.Nil(t, jobsOff.Fallback)
	require.Empty(t, jobsOff.Registered)
	require.NoError(t, lcOff.Shutdown(context.Background()))

	// 3. 显式开启 LogRetentionCleanup：两者均注册并可在停机预算内退出。
	enabled := true
	bothCfg := config.Config{
		OutboxCleanup: config.OutboxCleanupConfig{Enabled: &enabled, IntervalSeconds: 3600},
		LogRetentionCleanup: config.LogRetentionCleanupConfig{
			Enabled:  &enabled,
			CronSpec: "0 30 3 * * *",
		},
	}
	require.True(t, HasEnabledSystemBackgroundJobs(bothCfg))
	lcBoth := lifecycle.NewManager()
	jobsBoth, err := StartSystemBackgroundJobs(context.Background(), &svc.ServiceContext{Config: bothCfg, DB: db}, nil, lcBoth)
	require.NoError(t, err)
	require.Nil(t, jobsBoth.River)
	require.NotNil(t, jobsBoth.Fallback)
	require.Equal(t, []string{OutboxCleanupTaskName, LogRetentionCleanupTaskName}, jobsBoth.Registered)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, lcBoth.Shutdown(shutdownCtx))
}
