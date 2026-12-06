//go:build integration

package logic

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIntegrationAuthRiver_MultiReplicaEmailFlowCleanup 验证多 auth 实例共享 river_auth 时
// 仅单 Leader 触发 auth_email_flow_cleanup，精确清理过期 EmailFlow 且绝不触碰 blade_auth_email_recovery。
func TestIntegrationAuthRiver_MultiReplicaEmailFlowCleanup(t *testing.T) {
	db, riverPool := setupAuthRiverPostgres(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	now := time.Unix(1_800_000_000, 0).UTC()
	seedEmailFlowCleanupFixture(t, db, now)

	collector := metrics.NewCollector()
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	disabled := false

	newReplica := func() *lifecycle.Manager {
		svcCtx := &svc.ServiceContext{
			DB:           db,
			SessionClock: func() time.Time { return now },
			Config: config.Config{
				Auth: config.AuthConfig{
					BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
						Enabled: &disabled,
					},
					EmailFlowCleanup: config.EmailFlowCleanupConfig{
						IntervalSeconds: 600,
					},
				},
			},
		}
		lc := lifecycle.NewManager(10 * time.Second)
		bg, err := StartAuthBackgroundJobs(
			ctx,
			svcCtx,
			riverPool,
			lc,
			WithAuthRiverTestOnly(true),
			WithAuthRiverMetrics(collector),
			WithAuthRiverLogger(discardLogger),
			WithAuthRiverFetchTimings(20*time.Millisecond, 50*time.Millisecond),
		)
		require.NoError(t, err)
		require.NotNil(t, bg.River)
		return lc
	}

	var wg sync.WaitGroup
	var lc1, lc2 *lifecycle.Manager
	wg.Add(2)
	go func() {
		defer wg.Done()
		lc1 = newReplica()
	}()
	go func() {
		defer wg.Done()
		lc2 = newReplica()
	}()
	wg.Wait()

	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		if lc1 != nil {
			_ = lc1.Shutdown(stopCtx)
		}
		if lc2 != nil {
			_ = lc2.Shutdown(stopCtx)
		}
	})

	crossDB := db.WithContext(tenant.WithCrossTenant(ctx))
	require.Eventually(t, func() bool {
		var remaining int64
		if err := crossDB.Model(&model.EmailFlow{}).Count(&remaining).Error; err != nil {
			return false
		}
		return remaining == 5
	}, 10*time.Second, 50*time.Millisecond)

	// 观察 500ms 确认非 Leader 副本不重复入队
	time.Sleep(500 * time.Millisecond)

	var remainingKeys []string
	require.NoError(t, crossDB.Model(&model.EmailFlow{}).Order("key ASC").Pluck("key", &remainingKeys).Error)
	assert.Equal(t, []string{"grace-00", "grace-01", "live-00", "live-01", "live-02"}, remainingKeys)

	var recoveryCount, totalJobs int64
	require.NoError(t, crossDB.Model(&model.EmailRecovery{}).Count(&recoveryCount).Error)
	require.NoError(t, riverPool.QueryRow(ctx, `SELECT count(*) FROM river_auth.river_job WHERE kind = $1`, EmailFlowCleanupRiverKind).Scan(&totalJobs))

	assert.Equal(t, int64(3), recoveryCount, "不可变恢复审计表 blade_auth_email_recovery 必须 100% 无损保留")
	assert.Equal(t, int64(1), totalJobs, "双副本共享 river_auth 时 600s 周期任务 RunOnStart 仅应入队 1 条")

	rec := httptest.NewRecorder()
	collector.Handler()(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Contains(t, rec.Body.String(), `blade_job_runs_total{job="auth_email_flow_cleanup",result="ok",service="auth"} 1`)
}
