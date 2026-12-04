// Package database 验证日志和链路在失败 SQL 中也不泄漏敏感字面量。
package database

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// TestSensitiveSQLHidesStatementsAndDriverErrors 验证对应边界的成功、拒绝或恢复行为。
func TestSensitiveSQLHidesStatementsAndDriverErrors(t *testing.T) {
	var output bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	defer logx.SetWriter(previous)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	oldProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(oldProvider)
	defer provider.Shutdown(context.Background())
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: NewGormLogger(0, gormlogger.Info)})
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := db.DB()
	defer pool.Close()
	if err := db.Use(NewTracingPlugin()); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	marker := "synthetic_private_fingerprint"
	err = db.WithContext(WithSensitiveSQL(context.Background())).Exec("INSERT INTO " + marker + " VALUES ('private-card')").Error
	if err == nil || !strings.Contains(err.Error(), marker) {
		t.Fatal("caller must retain the original driver error", err)
	}
	if strings.Contains(output.String(), marker) || strings.Contains(output.String(), "private-card") || !strings.Contains(output.String(), "sensitive database operation failed") {
		t.Fatal(output.String())
	}
	spans := recorder.Ended()
	if len(spans) == 0 {
		t.Fatal("sensitive operations must retain tracing")
	}
	for _, span := range spans {
		if strings.Contains(span.Status().Description, marker) {
			t.Fatal("span status leaked driver error")
		}
		for _, event := range span.Events() {
			for _, attribute := range event.Attributes {
				if strings.Contains(attribute.Value.AsString(), marker) {
					t.Fatal("span event leaked driver error")
				}
			}
		}
	}
}

// TestSensitiveSQLRecordNotFoundDoesNotLogError 验证查无记录在敏感与普通上下文下均不输出错误日志，且不泄露敏感 SQL。
func TestSensitiveSQLRecordNotFoundDoesNotLogError(t *testing.T) {
	var output bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	defer logx.SetWriter(previous)

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: NewGormLogger(0, gormlogger.Error)})
	if err != nil {
		t.Fatal(err)
	}
	pool, _ := db.DB()
	defer pool.Close()
	if err := db.Use(NewTracingPlugin()); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("CREATE TABLE t_sensitive_nf (id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatal(err)
	}

	output.Reset()
	var row struct {
		ID int64
	}
	err = db.WithContext(WithSensitiveSQL(context.Background())).Table("t_sensitive_nf").Where("id = ?", 999).Take(&row).Error
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound with sensitive context, got %v", err)
	}
	err = db.WithContext(context.Background()).Table("t_sensitive_nf").Where("id = ?", 999).Take(&row).Error
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound with plain context, got %v", err)
	}
	if strings.Contains(output.String(), "[GORM-ERR]") || strings.Contains(output.String(), "sensitive database operation failed") {
		t.Fatalf("unexpected error log for ErrRecordNotFound: %s", output.String())
	}

	output.Reset()
	infoDB := db.Session(&gorm.Session{Logger: NewGormLogger(0, gormlogger.Info)})
	err = infoDB.WithContext(WithSensitiveSQL(context.Background())).Table("t_sensitive_nf").Where("id = ?", 999).Take(&row).Error
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("expected ErrRecordNotFound in info logger, got %v", err)
	}
	logged := output.String()
	if strings.Contains(logged, "[GORM-ERR]") || strings.Contains(logged, "sensitive database operation failed") {
		t.Fatalf("unexpected error log in info logger for ErrRecordNotFound: %s", logged)
	}
	if strings.Contains(logged, "t_sensitive_nf") || strings.Contains(logged, "999") {
		t.Fatalf("sensitive SQL leaked in info log: %s", logged)
	}
	if !strings.Contains(logged, "[GORM-SQL]") || !strings.Contains(logged, "[sensitive SQL]") {
		t.Fatalf("expected sanitized info SQL log, got: %s", logged)
	}
}
