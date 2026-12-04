// Package servicefulfillment 验证持久履约任务空闲轮询不产生误报日志或无意义追踪 Span。
package servicefulfillment

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/tenant"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestWorkerIdlePollDoesNotLogErrorOrCreateSpan 验证空闲轮询不打错误/SQL日志、不建 Span、不抬高 Error 日志级别，且真实异常仍可记录并脱敏。
func TestWorkerIdlePollDoesNotLogErrorOrCreateSpan(t *testing.T) {
	var output bytes.Buffer
	prevLog := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	defer logx.SetWriter(prevLog)

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer func() {
		otel.SetTracerProvider(prevProvider)
		_ = provider.Shutdown(context.Background())
	}()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: database.NewGormLogger(0, gormlogger.Info),
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := db.DB()
	pool.SetMaxOpenConns(1)
	defer pool.Close()

	for _, plugin := range []gorm.Plugin{
		tenant.NewTenantPlugin(),
		database.NewAuditPlugin(),
		database.NewDataScopePlugin(),
		database.NewTracingPlugin(),
	} {
		if err := db.Use(plugin); err != nil {
			t.Fatal(err)
		}
	}

	ddl := `CREATE TABLE blade_commerce_fulfillment_task (
		id INTEGER PRIMARY KEY,
		order_id INTEGER NOT NULL,
		buyer_id INTEGER NOT NULL,
		provider_code TEXT NOT NULL,
		version_id TEXT NOT NULL,
		quantity INTEGER NOT NULL,
		display_json TEXT NOT NULL,
		state INTEGER NOT NULL DEFAULT 0,
		resource_id TEXT NOT NULL DEFAULT '',
		failure_code TEXT NOT NULL DEFAULT '',
		next_attempt DATETIME,
		lease_token INTEGER NOT NULL DEFAULT 0,
		tenant_id TEXT NOT NULL,
		create_time DATETIME NOT NULL,
		update_time DATETIME NOT NULL
	)`
	if err := db.Exec(ddl).Error; err != nil {
		t.Fatal(err)
	}

	output.Reset()
	beforeSpans := len(recorder.Ended())
	found, err := Worker{DB: db, Tenant: "shop"}.DispatchOne(context.Background())
	if err != nil {
		t.Fatalf("unexpected error on empty queue poll: %v", err)
	}
	if found {
		t.Fatal("expected found=false on empty queue")
	}
	logged := output.String()
	if strings.Contains(logged, "[GORM-ERR]") || strings.Contains(logged, "sensitive database operation failed") || strings.Contains(logged, "[GORM-SQL]") {
		t.Fatalf("unexpected log output on idle poll: %s", logged)
	}
	if len(recorder.Ended()) != beforeSpans {
		t.Fatalf("expected 0 new spans on idle poll, got %d", len(recorder.Ended())-beforeSpans)
	}

	// 模拟 commerce-api.yaml 中 DB.LogLevel=error 配置，确认不会把 Error 级别错误抬高到 Warn（如误报慢查询）。
	output.Reset()
	beforeSpans = len(recorder.Ended())
	errorDB := db.Session(&gorm.Session{
		Logger: database.NewGormLogger(time.Nanosecond, gormlogger.Error),
	})
	found, err = Worker{DB: errorDB, Tenant: "shop"}.DispatchOne(context.Background())
	if err != nil {
		t.Fatalf("unexpected error with error logger on empty queue: %v", err)
	}
	if found {
		t.Fatal("expected found=false on empty queue with error logger")
	}
	logged = output.String()
	if strings.Contains(logged, "[GORM-ERR]") || strings.Contains(logged, "sensitive database operation failed") || strings.Contains(logged, "[GORM-SLOW]") || strings.Contains(logged, "[GORM-SQL]") {
		t.Fatalf("unexpected log output with error logger on idle poll: %s", logged)
	}
	if len(recorder.Ended()) != beforeSpans {
		t.Fatalf("expected 0 new spans on idle poll with error logger, got %d", len(recorder.Ended())-beforeSpans)
	}

	// 删除表后应返回真实数据库错误，且错误日志按敏感 SQL 脱敏输出。
	if err := db.Exec("DROP TABLE blade_commerce_fulfillment_task").Error; err != nil {
		t.Fatal(err)
	}
	output.Reset()
	found, err = Worker{DB: errorDB, Tenant: "shop"}.DispatchOne(context.Background())
	if err == nil {
		t.Fatal("expected real database error after dropping table")
	}
	if found {
		t.Fatal("expected found=false on query failure")
	}
	logged = output.String()
	if !strings.Contains(logged, "[GORM-ERR]") || !strings.Contains(logged, "sensitive database operation failed") {
		t.Fatalf("expected sanitized GORM error log on real failure, got: %s", logged)
	}
	if strings.Contains(logged, "blade_commerce_fulfillment_task") {
		t.Fatalf("real SQL table name leaked in error log: %s", logged)
	}
}
