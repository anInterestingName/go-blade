//go:build integration

package migrateverify

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/stretchr/testify/require"
)

// TestIntegrationApplyAndVerifyPostgreSQLAndRiverSchemas 在真实隔离 PostgreSQL 空库上端到端验证
// 常规业务迁移 + 4 个 River 独立 Schema 幂等迁移 + public 零约束红线校验。
func TestIntegrationApplyAndVerifyPostgreSQLAndRiverSchemas(t *testing.T) {
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BLADE_TEST_POSTGRES_DSN is required")
	}

	target, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, target.Scheme)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	adminPool, err := database.OpenPGXPool(ctx, database.Config{
		Driver: database.DriverPostgres,
		DSN:    dsn,
	}, database.WithPGXMaxConns(2), database.WithPGXMinConns(1))
	require.NoError(t, err)

	dbName := "blade_migrate_river_" + strings.ToLower(rand.Text())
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
		EnableAudit:  &disabled,
		EnableTenant: &disabled,
		LogLevel:     "silent",
	}
	db, err := database.InitGorm(cfg)
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)

	pgxPool, err := database.OpenPGXPool(ctx, cfg)
	require.NoError(t, err)

	t.Cleanup(func() {
		pgxPool.Close()
		_ = sqlDB.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer dropCancel()
		_, _ = adminPool.Exec(dropCtx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
		adminPool.Close()
	})

	// 1. 常规业务全量 SQL 迁移与核心表校验（含 000001~000025）
	require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))

	// 1.1 校验 000025 后台定时清理所需的 4 条复合/部分索引均已就绪
	expectedIndexes := []string{
		"idx_outbox_sent_updated",
		"idx_log_api_created_id",
		"idx_log_error_created_id",
		"idx_mail_delivery_log_created_id",
	}
	var existingIndexes []string
	require.NoError(t, db.WithContext(ctx).Raw(`
SELECT indexname
FROM pg_catalog.pg_indexes
WHERE schemaname = current_schema() AND indexname IN ?`, expectedIndexes).Scan(&existingIndexes).Error)
	require.ElementsMatch(t, expectedIndexes, existingIndexes, "000025 后台清理索引必须全部存在")

	// 2. River 4 Schema 幂等迁移（连续跑两轮）与表可用性 + public 零约束红线校验
	require.NoError(t, ApplyAndVerifyRiverSchemas(ctx, db, pgxPool, job.DefaultRiverSchemas...))
	require.NoError(t, ApplyAndVerifyRiverSchemas(ctx, db, pgxPool, job.DefaultRiverSchemas...))
}
