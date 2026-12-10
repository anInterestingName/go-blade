package job

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/logger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type sampleRiverArgs struct {
	Payload string `json:"payload"`
}

func (sampleRiverArgs) Kind() string { return "sample_river_job" }

func TestValidateRiverSchema(t *testing.T) {
	for _, valid := range DefaultRiverSchemas {
		require.NoError(t, ValidateRiverSchema(valid), "default schema %q should be valid", valid)
	}
	require.NoError(t, ValidateRiverSchema("river_custom_01"))
	require.NoError(t, ValidateRiverSchema("a"))
	require.NoError(t, ValidateRiverSchema("a"+strings.Repeat("b", 62)))

	invalidCases := []string{
		"",
		"public",
		"PUBLIC",
		"information_schema",
		"pg_catalog",
		"pg_toast",
		"pg_temp_1",
		"River_Auth",
		"1river",
		"_river",
		"river-auth",
		"river.auth",
		"river_auth; DROP TABLE blade_user;--",
		"river_auth ",
		" river_auth",
		"a" + strings.Repeat("b", 63), // 64 bytes > PG 63 limit
	}
	for _, bad := range invalidCases {
		err := ValidateRiverSchema(bad)
		require.ErrorIs(t, err, ErrInvalidRiverSchema, "schema %q should be rejected", bad)
	}
}

func TestMigrateRiverSchema_ValidationBeforeDB(t *testing.T) {
	require.ErrorIs(t, MigrateRiverSchema(context.Background(), nil, ""), ErrInvalidRiverSchema)
	require.ErrorIs(t, MigrateRiverSchema(context.Background(), nil, "public"), ErrInvalidRiverSchema)
	require.ErrorIs(t, MigrateRiverSchema(context.Background(), nil, "river;drop"), ErrInvalidRiverSchema)
	require.ErrorContains(t, MigrateRiverSchema(context.Background(), nil, RiverSchemaAuth), "pgx pool")

	require.ErrorIs(t, MigrateRiverSchemas(context.Background(), nil, RiverSchemaAuth, "public"), ErrInvalidRiverSchema)
	require.ErrorContains(t, MigrateRiverSchemas(context.Background(), nil), "pgx pool")
}

func TestNewRiverRuntime_ValidationAndDefaults(t *testing.T) {
	_, err := NewRiverRuntime(nil, RiverRuntimeConfig{Schema: RiverSchemaAuth})
	require.ErrorIs(t, err, ErrNilPGXPool)

	// 使用非 nil 的未连接占位指针仅验证配置规范化逻辑，不发起任何网络操作
	dummyPool := &pgxpool.Pool{}
	_, err = NewRiverRuntime(dummyPool, RiverRuntimeConfig{Schema: ""})
	require.ErrorIs(t, err, ErrInvalidRiverSchema)

	_, err = NewRiverRuntime(dummyPool, RiverRuntimeConfig{Schema: "public"})
	require.ErrorIs(t, err, ErrInvalidRiverSchema)

	_, err = NewRiverRuntime(dummyPool, RiverRuntimeConfig{
		Schema: RiverSchemaAuth,
		Queues: map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 0}},
	})
	require.Error(t, err)

	_, err = NewRiverRuntime(dummyPool, RiverRuntimeConfig{
		Schema:                      RiverSchemaAuth,
		CompletedJobRetentionPeriod: -5 * time.Second,
	})
	require.Error(t, err)

	rt, err := NewRiverRuntime(dummyPool, RiverRuntimeConfig{
		Schema:      RiverSchemaAuth,
		ServiceName: "auth-api",
	})
	require.NoError(t, err)
	assert.Equal(t, RiverSchemaAuth, rt.Schema())
	assert.Equal(t, "auth-api", rt.ServiceName())
	assert.Equal(t, DefaultRiverCompletedJobRetentionPeriod, rt.cfg.CompletedJobRetentionPeriod)
	assert.Equal(t, DefaultRiverCancelledJobRetentionPeriod, rt.cfg.CancelledJobRetentionPeriod)
	assert.Equal(t, DefaultRiverDiscardedJobRetentionPeriod, rt.cfg.DiscardedJobRetentionPeriod)
	assert.Equal(t, DefaultRiverMaxWorkers, rt.cfg.Queues[river.QueueDefault].MaxWorkers)
	assert.Nil(t, rt.Client())

	// 未启动时 Stop / StopAndCancel 幂等返回 nil，Insert 返回 ErrRiverRuntimeNotStarted
	require.NoError(t, rt.Stop(context.Background()))
	require.NoError(t, rt.StopAndCancel(context.Background()))
	_, err = rt.Insert(context.Background(), sampleRiverArgs{}, nil)
	require.ErrorIs(t, err, ErrRiverRuntimeNotStarted)

	// Worker 与周期任务注册参数校验
	require.NoError(t, AddRiverTask[sampleRiverArgs](rt, func(ctx context.Context) error { return nil }, 30*time.Second))
	require.ErrorIs(t, AddRiverTask[sampleRiverArgs](rt, nil), ErrNilTaskFunc)
	require.ErrorIs(t, rt.AddPeriodicInterval(0, func() (river.JobArgs, *river.InsertOpts) { return sampleRiverArgs{}, nil }, nil), ErrInvalidInterval)
	require.ErrorIs(t, rt.AddPeriodicInterval(time.Minute, nil, nil), ErrNilPeriodicConstructor)
	require.ErrorIs(t, rt.AddPeriodicCron("invalid cron", func() (river.JobArgs, *river.InsertOpts) { return sampleRiverArgs{}, nil }, nil), ErrInvalidCronSpec)
	require.NoError(t, rt.AddPeriodicCron("CRON_TZ=Asia/Shanghai 0 30 2 * * MON-FRI", func() (river.JobArgs, *river.InsertOpts) {
		return sampleRiverArgs{Payload: "nightly"}, nil
	}, &PeriodicJobOptions{
		ID:         "nightly-job",
		RunOnStart: true,
		UniqueOpts: river.UniqueOpts{ByPeriod: time.Hour},
	}))
}

func TestWrapPeriodicConstructor_MergesInsertAndUniqueOpts(t *testing.T) {
	baseCtor := func() (river.JobArgs, *river.InsertOpts) {
		return sampleRiverArgs{Payload: "ok"}, &river.InsertOpts{Priority: 2}
	}
	wrapped := wrapPeriodicConstructor(baseCtor, &PeriodicJobOptions{
		InsertOpts: &river.InsertOpts{Queue: "maintenance", MaxAttempts: 3, Priority: 4},
		UniqueOpts: river.UniqueOpts{ByPeriod: 5 * time.Minute},
	})

	args, opts := wrapped()
	require.NotNil(t, args)
	require.NotNil(t, opts)
	assert.Equal(t, "maintenance", opts.Queue)
	assert.Equal(t, 3, opts.MaxAttempts)
	assert.Equal(t, 2, opts.Priority, "构造函数显式返回的选项应优先覆盖默认选项")
	assert.Equal(t, 5*time.Minute, opts.UniqueOpts.ByPeriod)

	nilCtor := wrapPeriodicConstructor(func() (river.JobArgs, *river.InsertOpts) {
		return nil, nil
	}, &PeriodicJobOptions{
		UniqueOpts: river.UniqueOpts{ByPeriod: time.Minute},
	})
	args2, opts2 := nilCtor()
	assert.Nil(t, args2)
	assert.Nil(t, opts2)
}

func TestInsertInGormTx_RejectsInvalidInputs(t *testing.T) {
	_, err := InsertInGormTx(context.Background(), nil, RiverSchemaCommerce, sampleRiverArgs{}, nil)
	require.ErrorIs(t, err, ErrNotInGormTx)

	_, err = InsertInGormTx(context.Background(), nil, "public", sampleRiverArgs{}, nil)
	require.ErrorIs(t, err, ErrInvalidRiverSchema)

	_, err = InsertInSQLTx(context.Background(), nil, nil, RiverSchemaCommerce, sampleRiverArgs{}, nil)
	require.ErrorIs(t, err, ErrNotInGormTx)

	sqliteDB, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	err = sqliteDB.Transaction(func(tx *gorm.DB) error {
		_, insertErr := InsertInGormTx(context.Background(), tx, RiverSchemaCommerce, sampleRiverArgs{}, nil)
		require.ErrorIs(t, insertErr, ErrPostgresRequired)
		return nil
	})
	require.NoError(t, err)
}

func TestDefaultRiverLogger_RoutesWarnAndErrorThroughPkgLogger(t *testing.T) {
	capture := logger.CaptureForTest(t, logger.WithCaptureLevel("debug"))
	riverLog := defaultRiverLogger()

	riverLog.Debug("river debug chatter")
	riverLog.Info("river info chatter")
	riverLog.Warn("river leadership lost", "queue", "default")
	riverLog.Error("river poll failed", "error", "connection reset")

	entries := capture.Entries()
	require.Len(t, entries, 2, "默认 River slog 记录器应仅输出 WARN 及以上级别日志")

	assert.Equal(t, "WARN", entries[0][logger.FieldLevel])
	assert.Equal(t, "river", entries[0][logger.FieldComponent])
	assert.Equal(t, "river leadership lost", entries[0][logger.FieldMessage])
	assert.Equal(t, "default", entries[0]["queue"])

	assert.Equal(t, "ERROR", entries[1][logger.FieldLevel])
	assert.Equal(t, "river", entries[1][logger.FieldComponent])
	assert.Equal(t, "river poll failed", entries[1][logger.FieldMessage])
	assert.Equal(t, "connection reset", entries[1][logger.FieldError])
}

func TestGetInsertOnlySQLClient_CachesFourDefaultSchemasOnly(t *testing.T) {
	for _, schema := range DefaultRiverSchemas {
		c1, err := getInsertOnlySQLClient(schema)
		require.NoError(t, err)
		c2, err := getInsertOnlySQLClient(schema)
		require.NoError(t, err)
		require.Same(t, c1, c2, "schema %q insert-only river.Client should be cached", schema)
	}

	// 非默认动态 schema 不进入全局缓存，防止缓存无界膨胀。
	custom1, err := getInsertOnlySQLClient("river_custom_ephemeral")
	require.NoError(t, err)
	custom2, err := getInsertOnlySQLClient("river_custom_ephemeral")
	require.NoError(t, err)
	require.NotSame(t, custom1, custom2)
}
