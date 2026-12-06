//go:build integration

package job

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/trace"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/gorm"
)

func createIsolatedPostgresForRiver(t *testing.T) (string, *pgxpool.Pool, *gorm.DB) {
	t.Helper()
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BLADE_TEST_POSTGRES_DSN is required")
	}

	target, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, target.Scheme)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	adminPool, err := database.OpenPGXPool(ctx, database.Config{
		Driver: database.DriverPostgres,
		DSN:    dsn,
	}, database.WithPGXMaxConns(2), database.WithPGXMinConns(1))
	require.NoError(t, err)

	dbName := "blade_river_int_" + strings.ToLower(rand.Text())
	_, err = adminPool.Exec(ctx, "CREATE DATABASE "+dbName+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'")
	require.NoError(t, err)

	target.Path, target.RawPath = "/"+dbName, ""
	q := target.Query()
	q.Del("dbname")
	q.Del("database")
	q.Set("TimeZone", "UTC")
	target.RawQuery = q.Encode()
	isoDSN := target.String()

	pool, err := database.OpenPGXPool(ctx, database.Config{
		Driver: database.DriverPostgres,
		DSN:    isoDSN,
	}, database.WithPGXMaxConns(8), database.WithPGXMinConns(1))
	require.NoError(t, err)

	disabled := false
	gormDB, err := database.InitGorm(database.Config{
		Driver:       database.DriverPostgres,
		DSN:          isoDSN,
		LogLevel:     "silent",
		EnableTenant: &disabled,
		EnableAudit:  &disabled,
		MaxOpenConns: 4,
		MaxIdleConns: 1,
	})
	require.NoError(t, err)
	sqlDB, err := gormDB.DB()
	require.NoError(t, err)

	t.Cleanup(func() {
		pool.Close()
		_ = sqlDB.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer dropCancel()
		_, _ = adminPool.Exec(dropCtx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
		adminPool.Close()
	})

	return isoDSN, pool, gormDB
}

func discardSlog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestIntegrationRiverMigrateSchemas_IdempotentAndNoPublicPollution 验证 4 个独立 Schema 幂等迁移且不污染 public。
func TestIntegrationRiverMigrateSchemas_IdempotentAndNoPublicPollution(t *testing.T) {
	_, pool, _ := createIsolatedPostgresForRiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// 连续迁移两次验证幂等性
	require.NoError(t, MigrateRiverSchemas(ctx, pool, DefaultRiverSchemas...))
	require.NoError(t, MigrateRiverSchemas(ctx, pool, DefaultRiverSchemas...))

	for _, schemaName := range DefaultRiverSchemas {
		for _, tbl := range []string{"river_job", "river_leader"} {
			var readable bool
			err := pool.QueryRow(ctx, `
SELECT pg_catalog.has_table_privilege(c.oid, 'SELECT')
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'r'`, schemaName, tbl).Scan(&readable)
			require.NoError(t, err, "schema=%s table=%s should exist", schemaName, tbl)
			require.True(t, readable, "schema=%s table=%s should be readable", schemaName, tbl)
		}
	}

	// 验证 public（current_schema()）中不存在任何 river_* 表，且无任何 FK/CHECK/Trigger/Generated 列违规
	var publicRiverTables int64
	require.NoError(t, pool.QueryRow(ctx, `
SELECT count(*)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema() AND c.relname LIKE 'river_%'`).Scan(&publicRiverTables))
	assert.Zero(t, publicRiverTables, "public schema must not contain any river_* tables")

	var constraints, triggers, generated int64
	require.NoError(t, pool.QueryRow(ctx, `
SELECT
	(SELECT count(*) FROM pg_catalog.pg_constraint k
	 JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND k.contype IN ('f', 'c')),
	(SELECT count(*) FROM pg_catalog.pg_trigger tr
	 JOIN pg_catalog.pg_class c ON c.oid = tr.tgrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND NOT tr.tgisinternal),
	(SELECT count(*) FROM pg_catalog.pg_attribute a
	 JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND a.attgenerated <> '' AND NOT a.attisdropped)`).Scan(&constraints, &triggers, &generated))
	assert.Zero(t, constraints)
	assert.Zero(t, triggers)
	assert.Zero(t, generated)
}

type leaderPeriodicArgs struct {
	Instance string `json:"instance"`
}

func (leaderPeriodicArgs) Kind() string { return "int_leader_periodic" }

type cronPeriodicArgs struct{}

func (cronPeriodicArgs) Kind() string { return "int_cron_periodic" }

// TestIntegrationRiverRuntime_MultiClientLeaderElectionPeriodicJobs 验证多客户端共享 river_auth 时仅单 Leader 触发 PeriodicJobs。
func TestIntegrationRiverRuntime_MultiClientLeaderElectionPeriodicJobs(t *testing.T) {
	_, pool, _ := createIsolatedPostgresForRiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	require.NoError(t, MigrateRiverSchema(ctx, pool, RiverSchemaAuth))

	var runOnStartExecuted atomic.Int32
	var cronExecuted atomic.Int32
	var mu sync.Mutex
	enqueuedBy := make(map[string]int)

	newRuntime := func(instanceName string) *RiverRuntime {
		rt, err := NewRiverRuntime(pool, RiverRuntimeConfig{
			Schema:            RiverSchemaAuth,
			ServiceName:       "auth-api",
			Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 2}},
			FetchCooldown:     20 * time.Millisecond,
			FetchPollInterval: 100 * time.Millisecond,
			Logger:            discardSlog(),
			TestOnly:          true,
		})
		require.NoError(t, err)

		require.NoError(t, AddRiverWorkFunc[leaderPeriodicArgs](rt, func(ctx context.Context, job *river.Job[leaderPeriodicArgs]) error {
			mu.Lock()
			enqueuedBy[job.Args.Instance]++
			mu.Unlock()
			runOnStartExecuted.Add(1)
			return nil
		}))
		require.NoError(t, AddRiverTask[cronPeriodicArgs](rt, func(ctx context.Context) error {
			cronExecuted.Add(1)
			return nil
		}, 10*time.Second))

		// 周期设为 10 分钟配合 RunOnStart=true，窗口内仅有唯一当选 Leader 会入队 1 次
		require.NoError(t, rt.AddPeriodicInterval(10*time.Minute, func() (river.JobArgs, *river.InsertOpts) {
			return leaderPeriodicArgs{Instance: instanceName}, nil
		}, &PeriodicJobOptions{
			ID:         "auth-leader-singleton",
			RunOnStart: true,
			UniqueOpts: river.UniqueOpts{ByPeriod: time.Minute},
		}))

		// 同时验证 AddPeriodicCron（含 CRON_TZ= 与 6 段秒级表达式）可正常入队执行
		require.NoError(t, rt.AddPeriodicCron("CRON_TZ=UTC * * * * * *", func() (river.JobArgs, *river.InsertOpts) {
			return cronPeriodicArgs{}, nil
		}, &PeriodicJobOptions{
			ID: "auth-cron-heartbeat",
		}))

		return rt
	}

	rt1 := newRuntime("replica-1")
	rt2 := newRuntime("replica-2")

	// 并发启动 2 个副本共享同一个 river_auth Schema
	var startWG sync.WaitGroup
	startWG.Add(2)
	go func() {
		defer startWG.Done()
		require.NoError(t, rt1.Start(ctx))
	}()
	go func() {
		defer startWG.Done()
		require.NoError(t, rt2.Start(ctx))
	}()
	startWG.Wait()

	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = rt1.StopAndCancel(stopCtx)
		_ = rt2.StopAndCancel(stopCtx)
	})

	require.Eventually(t, func() bool {
		return runOnStartExecuted.Load() >= 1 && cronExecuted.Load() >= 1
	}, 10*time.Second, 50*time.Millisecond)

	// 额外观察 600ms，确认非 Leader 副本不会二次触发 RunOnStart 周期任务
	time.Sleep(600 * time.Millisecond)

	assert.Equal(t, int32(1), runOnStartExecuted.Load(), "多副本共享 river_auth 时，长周期 RunOnStart 任务应仅由唯一 Leader 触发 1 次")
	mu.Lock()
	assert.Len(t, enqueuedBy, 1, "同一时刻应只有 1 个 Leader 实例负责入队周期作业")
	mu.Unlock()

	// 核对 river_auth.river_leader 仅存在 1 个当前 Leader 记录
	var leaderCount int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM river_auth.river_leader`).Scan(&leaderCount))
	assert.Equal(t, int64(1), leaderCount)
}

type flakyRetryArgs struct {
	FailUntil int `json:"fail_until"`
}

func (flakyRetryArgs) Kind() string { return "int_flaky_retry" }

type fastExponentialRetryPolicy struct{}

func (fastExponentialRetryPolicy) NextRetry(job *rivertype.JobRow) time.Time {
	// 50ms * 2^(attempt-1)：验证指数退避间隔递增
	delay := 50 * time.Millisecond * (1 << (job.Attempt - 1))
	return time.Now().Add(delay)
}

// TestIntegrationRiverRuntime_RetryExponentialBackoff 验证任务失败后按指数退避重试直至成功，以及默认策略写入 retryable 状态。
func TestIntegrationRiverRuntime_RetryExponentialBackoff(t *testing.T) {
	_, pool, _ := createIsolatedPostgresForRiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	require.NoError(t, MigrateRiverSchema(ctx, pool, RiverSchemaSystem))

	t.Run("exponential backoff retries until success", func(t *testing.T) {
		var mu sync.Mutex
		var attempts []int
		var attemptTimes []time.Time
		done := make(chan struct{})

		rt, err := NewRiverRuntime(pool, RiverRuntimeConfig{
			Schema:            RiverSchemaSystem,
			ServiceName:       "system-api",
			Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 2}},
			MaxAttempts:       4,
			FetchCooldown:     15 * time.Millisecond,
			FetchPollInterval: 50 * time.Millisecond,
			RetryPolicy:       fastExponentialRetryPolicy{},
			Logger:            discardSlog(),
			TestOnly:          true,
		})
		require.NoError(t, err)

		require.NoError(t, AddRiverWorkFunc[flakyRetryArgs](rt, func(ctx context.Context, j *river.Job[flakyRetryArgs]) error {
			mu.Lock()
			attempts = append(attempts, j.Attempt)
			attemptTimes = append(attemptTimes, time.Now())
			mu.Unlock()
			if j.Attempt < j.Args.FailUntil {
				return errors.New("transient downstream failure")
			}
			close(done)
			return nil
		}))

		require.NoError(t, rt.Start(ctx))
		defer func() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer stopCancel()
			_ = rt.StopAndCancel(stopCtx)
		}()

		inserted, err := rt.Insert(ctx, flakyRetryArgs{FailUntil: 3}, &river.InsertOpts{MaxAttempts: 4})
		require.NoError(t, err)

		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("flaky retry job did not succeed within timeout")
		}

		mu.Lock()
		assert.Equal(t, []int{1, 2, 3}, attempts)
		require.Len(t, attemptTimes, 3)
		// 确认第二次退避（attempt 2 -> 3）不短于第一次重试间隔
		firstGap := attemptTimes[1].Sub(attemptTimes[0])
		secondGap := attemptTimes[2].Sub(attemptTimes[1])
		assert.GreaterOrEqual(t, firstGap, 35*time.Millisecond)
		assert.GreaterOrEqual(t, secondGap, 70*time.Millisecond)
		mu.Unlock()

		require.Eventually(t, func() bool {
			var state string
			err := pool.QueryRow(ctx, `SELECT state::text FROM river_system.river_job WHERE id = $1`, inserted.Job.ID).Scan(&state)
			return err == nil && state == string(rivertype.JobStateCompleted)
		}, 5*time.Second, 25*time.Millisecond)
	})

	t.Run("default river retry policy schedules retryable job with increasing backoff", func(t *testing.T) {
		var attemptCount atomic.Int32
		rt, err := NewRiverRuntime(pool, RiverRuntimeConfig{
			Schema:            RiverSchemaSystem,
			ServiceName:       "system-api",
			Queues:            map[string]river.QueueConfig{"default_backoff": {MaxWorkers: 1}},
			FetchCooldown:     15 * time.Millisecond,
			FetchPollInterval: 50 * time.Millisecond,
			Logger:            discardSlog(),
			TestOnly:          true,
		})
		require.NoError(t, err)

		require.NoError(t, AddRiverWorkFunc[flakyRetryArgs](rt, func(ctx context.Context, j *river.Job[flakyRetryArgs]) error {
			attemptCount.Store(int32(j.Attempt))
			return errors.New("trigger default river exponential backoff")
		}))

		require.NoError(t, rt.Start(ctx))
		defer func() {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer stopCancel()
			_ = rt.StopAndCancel(stopCtx)
		}()

		inserted, err := rt.Insert(ctx, flakyRetryArgs{FailUntil: 5}, &river.InsertOpts{
			Queue:       "default_backoff",
			MaxAttempts: 5,
		})
		require.NoError(t, err)

		// River 默认退避策略约 attempt^4 秒：第 1 次约 1s 后触发第 2 次，第 2 次失败后进入 ~16s retryable 等待窗口
		require.Eventually(t, func() bool {
			return attemptCount.Load() >= 2
		}, 10*time.Second, 25*time.Millisecond)

		var state string
		var attempt int
		var scheduledAt, attemptedAt time.Time
		require.Eventually(t, func() bool {
			err := pool.QueryRow(ctx, `
SELECT state::text, attempt, scheduled_at, attempted_at
FROM river_system.river_job WHERE id = $1`, inserted.Job.ID).Scan(&state, &attempt, &scheduledAt, &attemptedAt)
			return err == nil && state == string(rivertype.JobStateRetryable) && attempt >= 2 && scheduledAt.After(attemptedAt)
		}, 5*time.Second, 25*time.Millisecond)
		assert.Greater(t, scheduledAt.Sub(attemptedAt), 5*time.Second, "默认策略第 2 次失败后的指数退避应明显拉长")
	})
}

type blockingCancelArgs struct{}

func (blockingCancelArgs) Kind() string { return "int_blocking_cancel" }

// TestIntegrationRiverRuntime_StopAndCancelCancelsInFlightJob 验证 StopAndCancel 主动取消正在执行中的作业。
func TestIntegrationRiverRuntime_StopAndCancelCancelsInFlightJob(t *testing.T) {
	_, pool, _ := createIsolatedPostgresForRiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	require.NoError(t, MigrateRiverSchema(ctx, pool, RiverSchemaDesk))

	started := make(chan struct{})
	observedErr := make(chan error, 1)

	rt, err := NewRiverRuntime(pool, RiverRuntimeConfig{
		Schema:            RiverSchemaDesk,
		ServiceName:       "desk-api",
		Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 2}},
		FetchCooldown:     15 * time.Millisecond,
		FetchPollInterval: 50 * time.Millisecond,
		Logger:            discardSlog(),
		TestOnly:          true,
	})
	require.NoError(t, err)

	require.NoError(t, AddRiverWorkFunc[blockingCancelArgs](rt, func(workCtx context.Context, _ *river.Job[blockingCancelArgs]) error {
		close(started)
		<-workCtx.Done()
		observedErr <- workCtx.Err()
		return workCtx.Err()
	}))

	require.NoError(t, rt.Start(ctx))
	_, err = rt.Insert(ctx, blockingCancelArgs{}, nil)
	require.NoError(t, err)

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking job did not start")
	}

	stopStart := time.Now()
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	require.NoError(t, rt.StopAndCancel(stopCtx))
	assert.Less(t, time.Since(stopStart), 3*time.Second, "StopAndCancel 应在预算内迅速取消在途作业并返回")

	select {
	case jobErr := <-observedErr:
		require.ErrorIs(t, jobErr, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight job did not observe cancellation")
	}
}

type gormTxOrderArgs struct {
	OrderNo string `json:"order_no"`
}

func (gormTxOrderArgs) Kind() string { return "int_gorm_tx_order" }

// TestIntegrationRiverInsertInGormTx_CommitAndRollback 验证 InsertInGormTx 与 GORM 事务严格保持原子提交与回滚。
func TestIntegrationRiverInsertInGormTx_CommitAndRollback(t *testing.T) {
	isoDSN, pool, gormDB := createIsolatedPostgresForRiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	require.NoError(t, MigrateRiverSchema(ctx, pool, RiverSchemaCommerce))
	require.NoError(t, gormDB.WithContext(ctx).Exec(`CREATE TABLE river_tx_probe_order (order_no text PRIMARY KEY)`).Error)

	// 1. 回滚场景：业务表写入与 River 入队必须同时回滚
	rollbackErr := gormDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO river_tx_probe_order (order_no) VALUES (?)`, "ORD-ROLLBACK").Error; err != nil {
			return err
		}
		res, err := InsertInGormTx(ctx, tx, RiverSchemaCommerce, gormTxOrderArgs{OrderNo: "ORD-ROLLBACK"}, nil)
		require.NoError(t, err)
		require.NotNil(t, res)
		return errors.New("abort business transaction")
	})
	require.ErrorContains(t, rollbackErr, "abort business transaction")

	var orderCount, jobCount int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM river_tx_probe_order WHERE order_no = 'ORD-ROLLBACK'`).Scan(&orderCount))
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM river_commerce.river_job WHERE kind = 'int_gorm_tx_order'`).Scan(&jobCount))
	assert.Zero(t, orderCount)
	assert.Zero(t, jobCount, "GORM 事务回滚时，river_commerce.river_job 绝不能残留作业")

	// 2. 提交场景：开启 RiverRuntime 消费并验证提交后作业立即可见且被消费执行
	processed := make(chan string, 2)
	rt, err := NewRiverRuntime(pool, RiverRuntimeConfig{
		Schema:            RiverSchemaCommerce,
		ServiceName:       "commerce-api",
		Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 2}},
		FetchCooldown:     15 * time.Millisecond,
		FetchPollInterval: 50 * time.Millisecond,
		Logger:            discardSlog(),
		TestOnly:          true,
	})
	require.NoError(t, err)
	require.NoError(t, AddRiverWorkFunc[gormTxOrderArgs](rt, func(ctx context.Context, j *river.Job[gormTxOrderArgs]) error {
		processed <- j.Args.OrderNo
		return nil
	}))
	require.NoError(t, rt.Start(ctx))
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = rt.StopAndCancel(stopCtx)
	}()

	require.NoError(t, gormDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec(`INSERT INTO river_tx_probe_order (order_no) VALUES (?)`, "ORD-COMMIT").Error; err != nil {
			return err
		}
		_, err := InsertInGormTx(ctx, tx, RiverSchemaCommerce, gormTxOrderArgs{OrderNo: "ORD-COMMIT"}, nil)
		return err
	}))

	select {
	case got := <-processed:
		assert.Equal(t, "ORD-COMMIT", got)
	case <-time.After(5 * time.Second):
		t.Fatal("committed gorm tx job was not consumed by river runtime")
	}

	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM river_tx_probe_order WHERE order_no = 'ORD-COMMIT'`).Scan(&orderCount))
	assert.Equal(t, int64(1), orderCount)

	// 3. 验证 PrepareStmt: true 的 GORM 会话同样能正确提取底层 *sql.Tx 并原子提交
	preparedDB := gormDB.Session(&gorm.Session{PrepareStmt: true})
	require.NoError(t, preparedDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		_, err := rt.InsertInGormTx(ctx, tx, gormTxOrderArgs{OrderNo: "ORD-PREPARED"}, nil)
		return err
	}))
	select {
	case got := <-processed:
		assert.Equal(t, "ORD-PREPARED", got)
	case <-time.After(5 * time.Second):
		t.Fatal("prepared stmt gorm tx job was not consumed by river runtime")
	}

	// 4. 顺带验证标准 *sql.Tx 直插（InsertInSQLTx）
	_ = isoDSN
	sqlDB, err := gormDB.DB()
	require.NoError(t, err)
	sqlTx, err := sqlDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = InsertInSQLTx(ctx, sqlDB, sqlTx, RiverSchemaCommerce, gormTxOrderArgs{OrderNo: "ORD-SQLTX"}, nil)
	require.NoError(t, err)
	require.NoError(t, sqlTx.Commit())
	select {
	case got := <-processed:
		assert.Equal(t, "ORD-SQLTX", got)
	case <-time.After(5 * time.Second):
		t.Fatal("standard sql.Tx job was not consumed by river runtime")
	}
}

type obsProbeArgs struct {
	Mode        string `json:"mode"`
	SecretToken string `json:"secret_token"`
}

func (obsProbeArgs) Kind() string { return "int_obs_probe" }

// TestIntegrationRiverRuntime_ObservabilityMetricsTracingAndRedaction 在真实 PostgreSQL 上端到端验证
// RiverRuntime 内置的 OTel Root Span、5 项黄金指标计次（ok/error/discarded/panic 无重复）与 EncodedArgs 零泄露。
func TestIntegrationRiverRuntime_ObservabilityMetricsTracingAndRedaction(t *testing.T) {
	_, pool, _ := createIsolatedPostgresForRiver(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	require.NoError(t, MigrateRiverSchema(ctx, pool, RiverSchemaAuth))

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	oldTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(oldTP)
	})

	var logs bytes.Buffer
	prevWriter := logx.Reset()
	logx.SetWriter(logx.NewWriter(&logs))
	defer logx.SetWriter(prevWriter)

	collector := metrics.NewCollector()
	const payloadSecret = "pg_river_super_secret_token_42"

	var okTraceID atomic.Value
	rt, err := NewRiverRuntime(pool, RiverRuntimeConfig{
		Schema:            RiverSchemaAuth,
		ServiceName:       "auth-obs-int",
		Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 2}},
		FetchCooldown:     15 * time.Millisecond,
		FetchPollInterval: 50 * time.Millisecond,
		RetryPolicy:       fastExponentialRetryPolicy{},
		Metrics:           collector,
		Logger:            discardSlog(),
		TestOnly:          true,
	})
	require.NoError(t, err)

	require.NoError(t, AddRiverWorkFunc[obsProbeArgs](rt, func(workCtx context.Context, j *river.Job[obsProbeArgs]) error {
		switch j.Args.Mode {
		case "ok":
			okTraceID.Store(trace.TraceIDFromContext(workCtx))
			return nil
		case "fail":
			return errors.New("simulated downstream failure")
		case "panic":
			panic("simulated worker panic")
		default:
			return nil
		}
	}))

	require.NoError(t, rt.Start(ctx))
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = rt.StopAndCancel(stopCtx)
	}()

	okIns, err := rt.Insert(ctx, obsProbeArgs{Mode: "ok", SecretToken: payloadSecret}, &river.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	failIns, err := rt.Insert(ctx, obsProbeArgs{Mode: "fail", SecretToken: payloadSecret}, &river.InsertOpts{MaxAttempts: 2})
	require.NoError(t, err)
	panicIns, err := rt.Insert(ctx, obsProbeArgs{Mode: "panic", SecretToken: payloadSecret}, &river.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)

	waitJobState := func(jobID int64, want rivertype.JobState) {
		require.Eventually(t, func() bool {
			var state string
			qErr := pool.QueryRow(ctx, `SELECT state::text FROM river_auth.river_job WHERE id = $1`, jobID).Scan(&state)
			return qErr == nil && state == string(want)
		}, 10*time.Second, 25*time.Millisecond)
	}

	waitJobState(okIns.Job.ID, rivertype.JobStateCompleted)
	waitJobState(failIns.Job.ID, rivertype.JobStateDiscarded)
	waitJobState(panicIns.Job.ID, rivertype.JobStateDiscarded)

	rec := httptest.NewRecorder()
	collector.Handler()(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	body := rec.Body.String()

	assert.Contains(t, body, `blade_job_runs_total{job="int_obs_probe",result="ok",service="auth-obs-int"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="int_obs_probe",result="error",service="auth-obs-int"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="int_obs_probe",result="discarded",service="auth-obs-int"} 1`)
	assert.Contains(t, body, `blade_job_runs_total{job="int_obs_probe",result="panic",service="auth-obs-int"} 1`)
	assert.Contains(t, body, `blade_job_duration_seconds_count{job="int_obs_probe",service="auth-obs-int"} 4`)
	assert.Contains(t, body, `blade_job_in_flight{job="int_obs_probe",service="auth-obs-int"} 0`)

	gotTrace, _ := okTraceID.Load().(string)
	require.NotEmpty(t, gotTrace)

	var okSpans, errSpans int
	for _, sp := range recorder.Ended() {
		if sp.Name() != "job/int_obs_probe" {
			continue
		}
		assert.False(t, sp.Parent().IsValid(), "River Worker Span 必须为独立 Root Span")
		if sp.Status().Code == codes.Error {
			errSpans++
		} else {
			okSpans++
		}
	}
	assert.Equal(t, 1, okSpans)
	assert.Equal(t, 3, errSpans)

	assert.NotContains(t, logs.String(), payloadSecret, "日志绝不可泄露作业 EncodedArgs 原文")
}
