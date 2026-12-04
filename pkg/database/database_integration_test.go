//go:build integration

package database

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/gorm"
)

// TestIntegrationDatabaseDrivers 用隔离的真实数据库验证共享初始化与插件行为。
func TestIntegrationDatabaseDrivers(t *testing.T) {
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BLADE_TEST_POSTGRES_DSN is required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := InitGorm(Config{Driver: DriverPostgres, DSN: dsn, LogLevel: "error", MaxOpenConns: 4, MaxIdleConns: 2})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	require.Equal(t, 4, pool.Stats().MaxOpenConnections)
	checker := health.NewChecker()
	checker.Register("database", pool.PingContext)
	status, err := checker.Check(ctx)
	require.NoError(t, err)
	require.Equal(t, health.StatusUp, status.Status)

	const probeTable = "blade_database_driver_test"
	probe := db.WithContext(ctx).Table(probeTable)
	require.False(t, probe.Migrator().HasTable(probeTable), "使用专用测试数据库")
	require.NoError(t, probe.AutoMigrate(&auditBusinessRecord{}))
	needsDrop := true
	defer func() {
		if needsDrop {
			_ = db.Migrator().DropTable(probeTable)
		}
	}()
	const ownerID = int64(9007199254740993)
	require.NoError(t, probe.Exec("INSERT INTO blade_database_driver_test (id, tenant_id, title, create_user) VALUES (?, ?, ?, ?)",
		1, "000002", "historical row", ownerID).Error)
	request := tenant.WithTenant(ctx, "000001")
	request = jwt.WithClaims(request, &jwt.BladeClaims{TenantID: "000001", UserID: ownerID, DeptID: 21})
	own := auditBusinessRecord{ID: 2, Title: "new row"}
	require.NoError(t, probe.WithContext(request).Create(&own).Error)
	require.Equal(t, "000001", own.TenantID)
	require.Equal(t, snowflake.ID(ownerID), own.CreateUser)
	require.Equal(t, snowflake.ID(21), own.CreateDept)
	require.False(t, own.CreateTime.IsZero())
	var stored []auditBusinessRecord
	allowed := WithDataScope(request, DataScope{Type: DataScopeSelf, UserID: ownerID})
	require.NoError(t, probe.WithContext(allowed).Find(&stored).Error)
	require.Len(t, stored, 1)
	require.Equal(t, own.ID, stored[0].ID)
	require.Equal(t, snowflake.ID(ownerID), stored[0].CreateUser)
	denied := WithDataScope(request, DataScope{Type: DataScopeSelf, UserID: ownerID - 1})
	require.NoError(t, probe.WithContext(denied).Find(&stored).Error)
	require.Empty(t, stored)

	checkSensitiveDuplicate(t, probe.WithContext(request))
	checkTransactionErrors(t, probe, DriverPostgres)
	require.NoError(t, db.Migrator().DropTable(probeTable))
	needsDrop = false
	require.NoError(t, pool.Close())
	status, err = checker.Check(ctx)
	require.Error(t, err)
	require.Equal(t, health.StatusDown, status.Status)
}

func checkSensitiveDuplicate(t *testing.T, db *gorm.DB) {
	t.Helper()
	var logs bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&logs))
	defer logx.SetWriter(previous)
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	defer provider.Shutdown(context.Background())
	oldProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(oldProvider)
	const marker = "driver_test_private_value"
	err := db.WithContext(WithSensitiveSQL(db.Statement.Context)).Create(&auditBusinessRecord{ID: 2, Title: marker}).Error
	require.Equal(t, ErrorDuplicateKey, ClassifyError(err))
	require.Contains(t, logs.String(), "sensitive database operation failed")
	require.NotContains(t, logs.String(), marker)
	require.NotEmpty(t, spans.Ended())
	for _, span := range spans.Ended() {
		require.Equal(t, "sensitive database operation failed", span.Status().Description)
	}
}

func checkTransactionErrors(t *testing.T, db *gorm.DB, driver string) {
	t.Helper()
	const touch = "UPDATE blade_database_driver_test SET title = title WHERE id = ?"
	first, second := db.Begin(), db.Begin()
	require.NoError(t, first.Error)
	defer first.Rollback()
	require.NoError(t, second.Error)
	defer second.Rollback()
	require.NoError(t, first.Exec(touch, 1).Error)
	err := second.Exec("SELECT id FROM blade_database_driver_test WHERE id = 1 FOR UPDATE NOWAIT").Error
	require.Equal(t, ErrorLockUnavailable, ClassifyError(err))
	require.NoError(t, first.Rollback().Error)
	require.NoError(t, second.Rollback().Error)

	first, second = db.Begin(), db.Begin()
	require.NoError(t, first.Error)
	defer first.Rollback()
	require.NoError(t, second.Error)
	defer second.Rollback()
	require.NoError(t, first.Exec(touch, 1).Error)
	require.NoError(t, second.Exec(touch, 2).Error)
	done := make(chan ErrorKind, 2)
	update := func(tx *gorm.DB, id int) {
		err := tx.Exec(touch, id).Error
		_ = tx.Rollback().Error
		done <- ClassifyError(err)
	}
	go update(first, 2)
	go update(second, 1)
	require.ElementsMatch(t, []ErrorKind{ErrorOther, ErrorDeadlock}, []ErrorKind{<-done, <-done})
	if driver == DriverPostgres {
		tx := db.Begin(&sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		require.NoError(t, tx.Error)
		defer tx.Rollback()
		var id int64
		require.NoError(t, tx.Raw("SELECT id FROM blade_database_driver_test WHERE id = 1").Scan(&id).Error)
		require.NoError(t, db.Exec("UPDATE blade_database_driver_test SET title = 'changed' WHERE id = 1").Error)
		require.Equal(t, ErrorSerialization, ClassifyError(tx.Exec(touch, 1).Error))
	}
}
