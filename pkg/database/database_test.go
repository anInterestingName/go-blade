package database

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func TestConfigDefaults(t *testing.T) {
	cfg := Config{}
	cfg.applyDefaults()

	if cfg.DriverName() != DriverPostgres || cfg.DSN != "" {
		t.Fatal("数据库应默认使用 PostgreSQL 并要求显式 DSN")
	}
	if cfg.TablePrefix != "blade_" {
		t.Fatalf("expected TablePrefix to be 'blade_', got '%s'", cfg.TablePrefix)
	}
	if cfg.EnableTenant == nil || !*cfg.EnableTenant {
		t.Fatalf("expected EnableTenant default to be true")
	}
	if cfg.EnableAudit == nil || !*cfg.EnableAudit {
		t.Fatalf("expected EnableAudit default to be true")
	}
	if cfg.SlowThreshold != 200*time.Millisecond {
		t.Fatalf("expected SlowThreshold to be 200ms, got %v", cfg.SlowThreshold)
	}
	if cfg.MaxIdleConns != 32 {
		t.Fatalf("expected MaxIdleConns to be 32, got %d", cfg.MaxIdleConns)
	}
	if cfg.ConnMaxIdleTime != 5*time.Minute {
		t.Fatalf("expected ConnMaxIdleTime to be 5m, got %v", cfg.ConnMaxIdleTime)
	}
	if cfg.LogLevel != "warn" {
		t.Fatalf("expected LogLevel to be 'warn', got %q", cfg.LogLevel)
	}
}

func TestGormLogger(t *testing.T) {
	cap := logger.CaptureForTest(t)
	l := NewGormLogger(100*time.Millisecond, gormlogger.Info)
	require.Equal(t, 100*time.Millisecond, l.SlowThreshold)

	l2 := l.LogMode(gormlogger.Warn)
	require.Equal(t, gormlogger.Warn, l2.(*GormLogger).LogLevel)

	ctx := context.Background()
	l.Info(ctx, "test info: %s", "arg")
	_, _, warnLine, _ := runtime.Caller(0)
	l.Warn(ctx, "test warn: %s", "arg") // warnLine + 1
	_, _, errLine, _ := runtime.Caller(0)
	l.Error(ctx, "test error: %s", "arg") // errLine + 1
	l.Trace(ctx, time.Now().Add(-50*time.Millisecond), func() (string, int64) {
		return "SELECT 1", 1
	}, nil)
	_, _, slowLine, _ := runtime.Caller(0)
	l.Trace(ctx, time.Now().Add(-250*time.Millisecond), func() (string, int64) {
		return "SELECT * FROM blade_user", 12
	}, nil) // slowLine + 1
	_, _, traceErrLine, _ := runtime.Caller(0)
	l.Trace(ctx, time.Now().Add(-10*time.Millisecond), func() (string, int64) {
		return "SELECT broken", 0
	}, errors.New("syntax error")) // traceErrLine + 1

	entries := cap.Entries()
	require.Len(t, entries, 6)

	// 1. Info
	require.Equal(t, "INFO", entries[0][logger.FieldLevel])
	require.Equal(t, "gorm", entries[0][logger.FieldComponent])
	require.Equal(t, "db.info", entries[0][logger.FieldEvent])
	require.Equal(t, "test info: arg", entries[0][logger.FieldMessage])

	// 2. Warn：真实 WARN 级别、无 [WARN] 文本前缀、caller 指向真实调用点
	require.Equal(t, "WARN", entries[1][logger.FieldLevel])
	require.Equal(t, "gorm", entries[1][logger.FieldComponent])
	require.Equal(t, "db.warn", entries[1][logger.FieldEvent])
	require.Equal(t, "test warn: arg", entries[1][logger.FieldMessage])
	require.NotContains(t, entries[1][logger.FieldMessage], "[WARN]")
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", warnLine+1), entries[1][logger.FieldCaller])

	// 3. Error
	require.Equal(t, "ERROR", entries[2][logger.FieldLevel])
	require.Equal(t, "db.error", entries[2][logger.FieldEvent])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", errLine+1), entries[2][logger.FieldCaller])

	// 4. Trace 正常查询
	require.Equal(t, "INFO", entries[3][logger.FieldLevel])
	require.Equal(t, "gorm", entries[3][logger.FieldComponent])
	require.Equal(t, "db.query", entries[3][logger.FieldEvent])
	require.Equal(t, "SELECT 1", entries[3][logger.FieldSQL])
	require.Equal(t, float64(1), entries[3][logger.FieldRows])
	require.Contains(t, entries[3], logger.FieldDurationMs)

	// 5. Trace 慢查询：真实 WARN 级别 + slow_threshold_ms + 真实 caller
	require.Equal(t, "WARN", entries[4][logger.FieldLevel])
	require.Equal(t, "gorm", entries[4][logger.FieldComponent])
	require.Equal(t, "db.slow_query", entries[4][logger.FieldEvent])
	require.Equal(t, float64(100), entries[4][logger.FieldSlowThresholdMs])
	require.Equal(t, float64(12), entries[4][logger.FieldRows])
	require.Equal(t, "SELECT * FROM blade_user", entries[4][logger.FieldSQL])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", slowLine+1), entries[4][logger.FieldCaller])

	// 6. Trace 查询错误
	require.Equal(t, "ERROR", entries[5][logger.FieldLevel])
	require.Equal(t, "gorm", entries[5][logger.FieldComponent])
	require.Equal(t, "db.error", entries[5][logger.FieldEvent])
	require.Equal(t, "syntax error", entries[5][logger.FieldError])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", traceErrLine+1), entries[5][logger.FieldCaller])

	// 7. 通过真实 GORM DB.Exec 调用时，caller 仍跳过 gorm.io/gorm 与 database/logger.go 指向业务调用点
	cap.Reset()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: NewGormLogger(100*time.Millisecond, gormlogger.Error)})
	require.NoError(t, err)
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })

	_, _, execLine, _ := runtime.Caller(0)
	err = db.WithContext(ctx).Exec("SELECT * FROM non_existent_table_for_caller_check").Error // execLine + 1
	require.Error(t, err)
	execEntry := cap.Last()
	require.NotNil(t, execEntry)
	require.Equal(t, "ERROR", execEntry[logger.FieldLevel])
	require.Equal(t, "db.error", execEntry[logger.FieldEvent])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", execLine+1), execEntry[logger.FieldCaller])
}

type sampleTracedEntity struct {
	ID   int64  `gorm:"primaryKey"`
	Name string `gorm:"size:64"`
}

func (sampleTracedEntity) TableName() string {
	return "blade_traced_entity"
}

func TestTracingPlugin_OTelSpanAndMetrics(t *testing.T) {
	tp, err := trace.InitTracer(trace.Config{ServiceName: "test-gorm-tracing"})
	require.NoError(t, err)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.Use(NewTracingPlugin()))
	require.NoError(t, db.AutoMigrate(&sampleTracedEntity{}))

	parentCtx, parentSpan := trace.StartSpan(context.Background(), "http.handler")
	defer parentSpan.End()

	require.NoError(t, db.WithContext(parentCtx).Create(&sampleTracedEntity{ID: 101, Name: "trace-item"}).Error)

	var found sampleTracedEntity
	require.NoError(t, db.WithContext(parentCtx).First(&found, 101).Error)
	assert.Equal(t, "trace-item", found.Name)

	// 验证 Prometheus 已采集到 blade_traced_entity 的 create 与 query 指标
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	metrics.MetricsHandler()(rec, req)
	body := rec.Body.String()
	assert.Contains(t, body, `blade_db_queries_total{operation="create",status="OK",table="blade_traced_entity"} 1`)
	assert.Contains(t, body, `blade_db_queries_total{operation="query",status="OK",table="blade_traced_entity"} 1`)

	// 验证 WithSkipTracing 跳过 Span 创建但仍正常记录 Prometheus 指标
	skipCtx := WithSkipTracing(parentCtx)
	var skippedFound sampleTracedEntity
	require.NoError(t, db.WithContext(skipCtx).First(&skippedFound, 101).Error)
	assert.Equal(t, "trace-item", skippedFound.Name)

	rec2 := httptest.NewRecorder()
	metrics.MetricsHandler()(rec2, req)
	assert.Contains(t, rec2.Body.String(), `blade_db_queries_total{operation="query",status="OK",table="blade_traced_entity"} 2`)
}

func TestGormLogger_WarnSkipsFcAndPreservesCallerAndSensitive(t *testing.T) {
	cap := logger.CaptureForTest(t)
	l := NewGormLogger(100*time.Millisecond, gormlogger.Warn)
	ctx := context.Background()

	// 1. Warn 级别下的快查询：短路返回，不调用 fc() 也不输出日志
	fcCalled := false
	l.Trace(ctx, time.Now().Add(-10*time.Millisecond), func() (string, int64) {
		fcCalled = true
		return "SELECT 1", 1
	}, nil)
	require.False(t, fcCalled, "Warn 级别快查询不得触发 fc()")
	require.Empty(t, cap.Entries())

	// 2. Warn 级别下的 ErrRecordNotFound 快查询：置 nil 后短路返回，不调用 fc()
	l.Trace(ctx, time.Now().Add(-10*time.Millisecond), func() (string, int64) {
		fcCalled = true
		return "SELECT * FROM blade_user WHERE id = 1", 0
	}, gorm.ErrRecordNotFound)
	require.False(t, fcCalled, "ErrRecordNotFound 快查询不得触发 fc()")
	require.Empty(t, cap.Entries())

	// 3. Warn 级别下的慢查询：触发 fc()，输出 WARN 与精确调用行号
	_, _, slowLine, _ := runtime.Caller(0)
	l.Trace(ctx, time.Now().Add(-200*time.Millisecond), func() (string, int64) {
		fcCalled = true
		return "SELECT * FROM blade_order", 7
	}, nil) // slowLine + 1
	require.True(t, fcCalled)
	slowEntry := cap.Last()
	require.NotNil(t, slowEntry)
	require.Equal(t, "WARN", slowEntry[logger.FieldLevel])
	require.Equal(t, "db.slow_query", slowEntry[logger.FieldEvent])
	require.Equal(t, "SELECT * FROM blade_order", slowEntry[logger.FieldSQL])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", slowLine+1), slowEntry[logger.FieldCaller])

	// 4. Warn 级别下的错误查询：触发 fc()，输出 ERROR 与精确调用行号
	cap.Reset()
	fcCalled = false
	_, _, errLine, _ := runtime.Caller(0)
	l.Trace(ctx, time.Now().Add(-5*time.Millisecond), func() (string, int64) {
		fcCalled = true
		return "UPDATE blade_order SET status = 1", 0
	}, errors.New("db error")) // errLine + 1
	require.True(t, fcCalled)
	errEntry := cap.Last()
	require.NotNil(t, errEntry)
	require.Equal(t, "ERROR", errEntry[logger.FieldLevel])
	require.Equal(t, "db.error", errEntry[logger.FieldEvent])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", errLine+1), errEntry[logger.FieldCaller])

	// 5. 敏感上下文慢/错查询：不触发 fc()，保留脱敏与精确行号
	cap.Reset()
	fcCalled = false
	sensCtx := WithSensitiveSQL(ctx)
	_, _, sensSlowLine, _ := runtime.Caller(0)
	l.Trace(sensCtx, time.Now().Add(-200*time.Millisecond), func() (string, int64) {
		fcCalled = true
		return "SELECT secret FROM card", 1
	}, nil) // sensSlowLine + 1
	require.False(t, fcCalled, "敏感 SQL 不得调用 fc()")
	sensEntry := cap.Last()
	require.NotNil(t, sensEntry)
	require.Equal(t, "[sensitive SQL]", sensEntry[logger.FieldSQL])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", sensSlowLine+1), sensEntry[logger.FieldCaller])

	cap.Reset()
	_, _, sensErrLine, _ := runtime.Caller(0)
	l.Trace(sensCtx, time.Now().Add(-5*time.Millisecond), func() (string, int64) {
		fcCalled = true
		return "SELECT secret FROM card", 0
	}, errors.New("raw sensitive error")) // sensErrLine + 1
	require.False(t, fcCalled)
	sensErrEntry := cap.Last()
	require.NotNil(t, sensErrEntry)
	require.Equal(t, "[sensitive SQL]", sensErrEntry[logger.FieldSQL])
	require.Equal(t, "sensitive database operation failed", sensErrEntry[logger.FieldError])
	require.Equal(t, fmt.Sprintf("database/database_test.go:%d", sensErrLine+1), sensErrEntry[logger.FieldCaller])
}

func TestGormLogger_InfoAddSourceCallerResolution(t *testing.T) {
	ctx := context.Background()

	t.Run("add_source_true_points_to_business_caller", func(t *testing.T) {
		cap := logger.CaptureForTest(t, logger.WithCaptureAddSource(true))
		l := NewGormLogger(100*time.Millisecond, gormlogger.Info)

		_, _, infoLine, _ := runtime.Caller(0)
		l.Info(ctx, "info msg: %s", "ok") // infoLine + 1

		_, _, traceLine, _ := runtime.Caller(0)
		l.Trace(ctx, time.Now().Add(-5*time.Millisecond), func() (string, int64) {
			return "SELECT 42", 1
		}, nil) // traceLine + 1

		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: l})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = sqlDB.Close() })

		_, _, execLine, _ := runtime.Caller(0)
		require.NoError(t, db.WithContext(ctx).Exec("SELECT 1").Error) // execLine + 1

		entries := cap.Entries()
		require.Len(t, entries, 3)

		require.Equal(t, "INFO", entries[0][logger.FieldLevel])
		require.Equal(t, "db.info", entries[0][logger.FieldEvent])
		require.Equal(t, fmt.Sprintf("database/database_test.go:%d", infoLine+1), entries[0][logger.FieldCaller])

		require.Equal(t, "INFO", entries[1][logger.FieldLevel])
		require.Equal(t, "db.query", entries[1][logger.FieldEvent])
		require.Equal(t, fmt.Sprintf("database/database_test.go:%d", traceLine+1), entries[1][logger.FieldCaller])

		require.Equal(t, "INFO", entries[2][logger.FieldLevel])
		require.Equal(t, "db.query", entries[2][logger.FieldEvent])
		require.Equal(t, fmt.Sprintf("database/database_test.go:%d", execLine+1), entries[2][logger.FieldCaller])

		for _, entry := range entries {
			caller, _ := entry[logger.FieldCaller].(string)
			require.NotContains(t, caller, "database/logger.go")
		}
	})

	t.Run("add_source_false_omits_caller_for_info", func(t *testing.T) {
		cap := logger.CaptureForTest(t, logger.WithCaptureAddSource(false))
		l := NewGormLogger(100*time.Millisecond, gormlogger.Info)

		l.Info(ctx, "info without caller")
		l.Trace(ctx, time.Now().Add(-5*time.Millisecond), func() (string, int64) {
			return "SELECT 42", 1
		}, nil)

		entries := cap.Entries()
		require.Len(t, entries, 2)
		require.NotContains(t, entries[0], logger.FieldCaller)
		require.NotContains(t, entries[1], logger.FieldCaller)
	})
}
