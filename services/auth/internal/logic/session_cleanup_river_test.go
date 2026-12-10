package logic

import (
	"context"
	"testing"
	"time"

	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStartAuthBackgroundJobs_SQLiteFallbackAndDisabled(t *testing.T) {
	// 1. nil svcCtx / DB 安全返回空句柄，StopAndCancel 幂等
	jobs, err := StartAuthBackgroundJobs(context.Background(), nil, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, jobs)
	assert.Nil(t, jobs.River)
	assert.Nil(t, jobs.Fallback)
	require.NoError(t, jobs.StopAndCancel(context.Background()))

	// 2. SQLite + 启用浏览器会话清理时，安全回退到轻量内存 Scheduler 并受 lifecycle 管控
	db := openSessionCleanupSQLiteDB(t)
	now := time.Unix(1_800_000_000, 0).UTC()
	seedSessionCleanupFixture(t, db, now)

	svcCtx := &svc.ServiceContext{
		DB:           db,
		SessionClock: func() time.Time { return now },
		Config: config.Config{
			Auth: config.AuthConfig{
				BrowserSessionEnabled: true,
				BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
					IntervalSeconds: 60,
				},
			},
		},
	}

	lc := lifecycle.NewManager(5 * time.Second)
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bg, err := StartAuthBackgroundJobs(runCtx, svcCtx, nil, lc)
	require.NoError(t, err)
	require.NotNil(t, bg)
	assert.Nil(t, bg.River)
	require.NotNil(t, bg.Fallback)

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	require.NoError(t, lc.Shutdown(stopCtx))

	// 3. 仅关闭浏览器会话清理时，因邮箱相关清理默认开启仍保持激活
	disabled := false
	svcCtx.Config.Auth.BrowserSessionCleanup.Enabled = &disabled
	assert.True(t, HasEnabledAuthBackgroundJobs(svcCtx.Config))

	// 4. 显式关闭全部清理开关时返回空句柄（既不启 River 也不启 Fallback）
	svcCtx.Config.Auth.EmailFlowCleanup.Enabled = &disabled
	svcCtx.Config.Auth.EmailCodeCleanup.Enabled = &disabled
	svcCtx.Config.Auth.EmailRateCleanup.Enabled = &disabled
	assert.False(t, HasEnabledAuthBackgroundJobs(svcCtx.Config))

	bgDisabled, err := StartAuthBackgroundJobs(context.Background(), svcCtx, nil, nil)
	require.NoError(t, err)
	assert.Nil(t, bgDisabled.River)
	assert.Nil(t, bgDisabled.Fallback)
}
