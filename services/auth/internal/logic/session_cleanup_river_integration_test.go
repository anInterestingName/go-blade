//go:build integration

package logic

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func setupAuthRiverPostgres(t *testing.T) (*gorm.DB, *pgxpool.Pool) {
	t.Helper()
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BLADE_TEST_POSTGRES_DSN is required")
	}

	target, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, target.Scheme)

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	adminPool, err := database.OpenPGXPool(ctx, database.Config{
		Driver: database.DriverPostgres,
		DSN:    dsn,
	}, database.WithPGXMaxConns(2), database.WithPGXMinConns(1))
	require.NoError(t, err)

	dbName := "blade_auth_river_" + strings.ToLower(rand.Text())
	_, err = adminPool.Exec(ctx, "CREATE DATABASE "+dbName+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'")
	require.NoError(t, err)

	target.Path, target.RawPath = "/"+dbName, ""
	q := target.Query()
	q.Del("dbname")
	q.Del("database")
	q.Set("TimeZone", "UTC")
	target.RawQuery = q.Encode()
	isoDSN := target.String()

	disabled := false
	cfg := database.Config{
		Driver:       database.DriverPostgres,
		DSN:          isoDSN,
		LogLevel:     "silent",
		EnableTenant: &disabled,
		EnableAudit:  &disabled,
		MaxOpenConns: 6,
		MaxIdleConns: 2,
	}
	gormDB, err := database.InitGorm(cfg)
	require.NoError(t, err)
	sqlDB, err := gormDB.DB()
	require.NoError(t, err)

	migrationsDir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	_, err = migration.NewRunner(gormDB, os.DirFS(migrationsDir)).Up(ctx)
	require.NoError(t, err)

	riverPool, err := database.OpenPGXPool(ctx, cfg, database.WithPGXMaxConns(8), database.WithPGXMinConns(1))
	require.NoError(t, err)
	require.NoError(t, job.MigrateRiverSchema(ctx, riverPool, job.RiverSchemaAuth))

	t.Cleanup(func() {
		riverPool.Close()
		_ = sqlDB.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer dropCancel()
		_, _ = adminPool.Exec(dropCtx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
		adminPool.Close()
	})

	return gormDB, riverPool
}

// TestIntegrationAuthRiver_MultiReplicaSingleLeaderSessionCleanup 验证两个 auth 实例共享 river_auth 时
// 仅单一 Leader 触发一次 auth_browser_session_cleanup，正确清理过期记录并保留未过期记录。
func TestIntegrationAuthRiver_MultiReplicaSingleLeaderSessionCleanup(t *testing.T) {
	db, riverPool := setupAuthRiverPostgres(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	now := time.Unix(1_800_000_000, 0).UTC()
	seedSessionCleanupFixture(t, db, now)

	collector := metrics.NewCollector()
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	newReplica := func() (*AuthBackgroundJobs, *lifecycle.Manager) {
		svcCtx := &svc.ServiceContext{
			DB:           db,
			SessionClock: func() time.Time { return now },
			Config: config.Config{
				Auth: config.AuthConfig{
					BrowserSessionEnabled: true,
					BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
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
		require.Nil(t, bg.Fallback)
		return bg, lc
	}

	var wg sync.WaitGroup
	var lc1, lc2 *lifecycle.Manager
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, lc1 = newReplica()
	}()
	go func() {
		defer wg.Done()
		_, lc2 = newReplica()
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

	// 等待单一 Leader 触发的 RunOnStart 清理完成：17 条会话清理掉 9 条过期，保留 8 条未过期/宽限期记录
	require.Eventually(t, func() bool {
		var remaining int64
		if err := db.Model(&model.BrowserSession{}).Count(&remaining).Error; err != nil {
			return false
		}
		return remaining == 8
	}, 10*time.Second, 50*time.Millisecond)

	// 额外等待 500ms 确认非 Leader 副本不会重复触发
	time.Sleep(500 * time.Millisecond)

	var remainingSessions, remainingConsumed, totalJobs, leaderCount int64
	require.NoError(t, db.Model(&model.BrowserSession{}).Count(&remainingSessions).Error)
	require.NoError(t, db.Model(&model.ConsumedSessionCredential{}).Count(&remainingConsumed).Error)
	require.NoError(t, riverPool.QueryRow(ctx, `SELECT count(*) FROM river_auth.river_job WHERE kind = $1`, BrowserSessionCleanupRiverKind).Scan(&totalJobs))
	require.NoError(t, riverPool.QueryRow(ctx, `SELECT count(*) FROM river_auth.river_leader`).Scan(&leaderCount))

	assert.Equal(t, int64(8), remainingSessions)
	assert.Equal(t, int64(6), remainingConsumed)
	assert.Equal(t, int64(1), totalJobs, "双副本共享 river_auth 时 600s 周期任务 RunOnStart 仅应入队 1 条")
	assert.Equal(t, int64(1), leaderCount)

	rec := httptest.NewRecorder()
	collector.Handler()(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	assert.Contains(t, body, `blade_job_runs_total{job="auth_browser_session_cleanup",result="ok",service="auth"} 1`)
}

type authCancelProbeArgs struct{}

func (authCancelProbeArgs) Kind() string { return "auth_cancel_probe" }

// TestIntegrationAuthRiver_LifecycleStopAndCancelInFlight 验证通过 lifecycle.Manager 触发 StopAndCancel
// 能在停机预算内主动取消共享 auth RiverRuntime 中的在途任务。
func TestIntegrationAuthRiver_LifecycleStopAndCancelInFlight(t *testing.T) {
	db, riverPool := setupAuthRiverPostgres(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	started := make(chan struct{})
	canceled := make(chan error, 1)

	disabled := false
	svcCtx := &svc.ServiceContext{
		DB: db,
		Config: config.Config{
			Auth: config.AuthConfig{
				BrowserSessionCleanup: config.BrowserSessionCleanupConfig{
					Enabled: &disabled,
				},
				EmailFlowCleanup: config.EmailFlowCleanupConfig{
					Enabled: &disabled,
				},
				EmailCodeCleanup: config.EmailCodeCleanupConfig{
					Enabled: &disabled,
				},
				EmailRateCleanup: config.EmailRateCleanupConfig{
					Enabled: &disabled,
				},
			},
		},
	}

	lc := lifecycle.NewManager(5 * time.Second)
	bg, err := StartAuthBackgroundJobs(
		ctx,
		svcCtx,
		riverPool,
		lc,
		WithAuthRiverTestOnly(true),
		WithAuthRiverLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		WithAuthRiverFetchTimings(15*time.Millisecond, 50*time.Millisecond),
		WithAuthRiverRegistrars(func(rt *job.RiverRuntime, _ *svc.ServiceContext) (bool, error) {
			if err := job.AddRiverTask[authCancelProbeArgs](rt, func(taskCtx context.Context) error {
				close(started)
				<-taskCtx.Done()
				canceled <- taskCtx.Err()
				return taskCtx.Err()
			}, time.Minute); err != nil {
				return false, err
			}
			return true, nil
		}),
	)
	require.NoError(t, err)
	require.NotNil(t, bg.River)

	_, err = bg.River.Insert(ctx, authCancelProbeArgs{}, &river.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight auth river task did not start")
	}

	stopStart := time.Now()
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	require.NoError(t, lc.Shutdown(stopCtx))
	assert.Less(t, time.Since(stopStart), 3*time.Second)

	select {
	case taskErr := <-canceled:
		require.ErrorIs(t, taskErr, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight auth river task did not observe StopAndCancel cancellation")
	}
}
