package migrateverify

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/migration"
	"github.com/stretchr/testify/require"
)

// TestBE09Migration_000036_StaticAndRedlines 静态校验 000036 迁移脚本满足零外键/CHECK/触发器/生成列红线、
// 无 CONCURRENTLY/显式事务控制、不触碰 8 项 RequiredLogIndexes，且包含全部 5 项清理/查询索引与 reconciled_at 列及索引。
func TestBE09Migration_000036_StaticAndRedlines(t *testing.T) {
	upRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000036_be09_cleanup_and_reconcile.up.sql"))
	require.NoError(t, err)
	upBody := stripSQLComments(string(upRaw))
	upUpper := strings.ToUpper(upBody)

	downRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000036_be09_cleanup_and_reconcile.down.sql"))
	require.NoError(t, err)
	downBody := stripSQLComments(string(downRaw))
	downUpper := strings.ToUpper(downBody)

	for _, body := range []struct {
		name  string
		raw   string
		upper string
	}{
		{name: "up", raw: upBody, upper: upUpper},
		{name: "down", raw: downBody, upper: downUpper},
	} {
		for _, forbidden := range []string{
			"FOREIGN KEY",
			"REFERENCES",
			"TRIGGER",
			"FUNCTION",
			"PROCEDURE",
			"GENERATED ALWAYS",
			"CONCURRENTLY",
			"BEGIN;",
			"COMMIT;",
		} {
			require.NotContains(t, body.upper, forbidden, "000036 %s 不得包含禁止语法: %s", body.name, forbidden)
		}
		require.False(t, forbiddenCheckWordRe.MatchString(body.raw), "000036 %s 不得包含 CHECK 约束", body.name)
		for _, protected := range RequiredLogIndexes {
			require.NotContains(t, body.raw, "DROP INDEX IF EXISTS "+protected, "000036 %s 不得删除受保护日志/清理索引: %s", body.name, protected)
			require.NotContains(t, body.raw, "DROP INDEX "+protected, "000036 %s 不得删除受保护日志/清理索引: %s", body.name, protected)
		}
	}

	for _, required := range []string{
		"CREATE INDEX IF NOT EXISTS idx_auth_email_code_expires",
		"ON blade_auth_email_code (expires_at)",
		"CREATE INDEX IF NOT EXISTS idx_auth_email_rate_expires",
		"ON blade_auth_email_rate (expires_at)",
		"CREATE INDEX IF NOT EXISTS idx_report_design_session_expires",
		"ON blade_report_design_session (expires_at)",
		"CREATE INDEX IF NOT EXISTS ix_desk_inbox_cleanup",
		"ON blade_desk_inbox (create_time, id)",
		"WHERE is_deleted = 0 AND is_read = true AND action_status <> 'OPEN'",
		"CREATE INDEX IF NOT EXISTS idx_user_role_ids_gin",
		"ON blade_user USING GIN (string_to_array(role_id, ','))",
		"WHERE is_deleted = 0 AND role_id <> ''",
		"ALTER TABLE blade_commerce_payment_order",
		"ADD COLUMN IF NOT EXISTS reconciled_at timestamp(3) without time zone",
		"ALTER TABLE blade_commerce_payment_refund",
		"CREATE INDEX IF NOT EXISTS ix_c_payment_order_unreconciled",
		"CREATE INDEX IF NOT EXISTS ix_c_payment_order_reconcile_recheck",
		"CREATE INDEX IF NOT EXISTS ix_c_payment_refund_unreconciled",
		"CREATE INDEX IF NOT EXISTS ix_c_payment_refund_reconcile_recheck",
	} {
		require.Contains(t, upBody, required, "000036 up 迁移缺少必要语句: %s", required)
	}

	for _, requiredDown := range []string{
		"DROP INDEX IF EXISTS ix_c_payment_refund_reconcile_recheck",
		"DROP INDEX IF EXISTS ix_c_payment_refund_unreconciled",
		"DROP INDEX IF EXISTS ix_c_payment_order_reconcile_recheck",
		"DROP INDEX IF EXISTS ix_c_payment_order_unreconciled",
		"DROP COLUMN IF EXISTS reconciled_at",
		"DROP INDEX IF EXISTS idx_user_role_ids_gin",
		"DROP INDEX IF EXISTS ix_desk_inbox_cleanup",
		"DROP INDEX IF EXISTS idx_report_design_session_expires",
		"DROP INDEX IF EXISTS idx_auth_email_rate_expires",
		"DROP INDEX IF EXISTS idx_auth_email_code_expires",
	} {
		require.Contains(t, downBody, requiredDown, "000036 down 迁移缺少必要语句: %s", requiredDown)
	}
}

// TestBE09Migration_000036_PostgreSQLUpgradeAndFresh 在真实 PG 上验证：
// 1) 从 000035 增量升级至 000036，验证 5 项清理/查询索引、reconciled_at 列类型与默认 NULL、对账部分索引、down 回滚与幂等性；
// 2) 全新空库从 000001 一致执行到 000036，验证全表、全架构红线与 8 项 RequiredLogIndexes。
func TestBE09Migration_000036_PostgreSQLUpgradeAndFresh(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	upRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000036_be09_cleanup_and_reconcile.up.sql"))
	require.NoError(t, err)
	downRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000036_be09_cleanup_and_reconcile.down.sql"))
	require.NoError(t, err)

	t.Run("upgrade_000035_to_000036_and_rollback", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo35FS := buildMigrationFSUpTo(t, migrationsDir(), "000035")
		applied, applyErr := migration.NewRunner(db, upTo35FS).Up(ctx)
		require.NoError(t, applyErr)
		require.NotEmpty(t, applied)

		now := time.Date(2026, 12, 10, 4, 0, 0, 0, time.UTC)

		// 种子数据：用户、支付单、退款单
		require.NoError(t, db.Exec(`
			INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, create_time, update_time, status, is_deleted)
			VALUES (960001, 'shop', 'alice36', 'hash', 'Alice36', '1001,1002', ?, ?, 1, 0)
		`, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_order
				(id, recharge_id, merchant_id, channel, merchant_revision, credential_version, method, terminal, merchant_order_no, channel_trade_no, state, paid_at, expires_at, tenant_id, create_time, update_time)
			VALUES
				(960301, 960101, 960401, 'EPAY', 1, 1, 'ALIPAY', 'DESKTOP', 'MORD960301', 'TR960301', 'PAID', ?, ?, 'shop', ?, ?)
		`, now, now.Add(time.Hour), now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_refund
				(id, payment_id, merchant_id, request_id, reason, merchant_refund_no, channel_refund_no, state, refunded_at, tenant_id, create_time, update_time)
			VALUES
				(960501, 960301, 960401, 'rreq_960501_123456', '测试退款', 'R960501', 'CR960501', 'SUCCEEDED', ?, 'shop', ?, ?)
		`, now, now, now).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))
		require.NoError(t, VerifyLogIndexesExist(ctx, db))

		// 1. reconciled_at 默认为 NULL，且列类型与 paid_at / refunded_at 精确一致（timestamp(3) without time zone）
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_commerce_payment_order WHERE id = 960301 AND reconciled_at IS NULL`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_commerce_payment_refund WHERE id = 960501 AND reconciled_at IS NULL`)
		assertPGCount(t, db, 2, `
			SELECT count(*)
			FROM information_schema.columns
			WHERE table_schema = current_schema()
			  AND (
				(table_name = 'blade_commerce_payment_order' AND column_name = 'reconciled_at')
				OR (table_name = 'blade_commerce_payment_refund' AND column_name = 'reconciled_at')
			  )
			  AND data_type = 'timestamp without time zone'
			  AND datetime_precision = 3
			  AND is_nullable = 'YES'`)

		// 2. 全部 9 个新索引均存在且有效
		expectedIndexes := []string{
			"idx_auth_email_code_expires",
			"idx_auth_email_rate_expires",
			"idx_report_design_session_expires",
			"ix_desk_inbox_cleanup",
			"idx_user_role_ids_gin",
			"ix_c_payment_order_unreconciled",
			"ix_c_payment_order_reconcile_recheck",
			"ix_c_payment_refund_unreconciled",
			"ix_c_payment_refund_reconcile_recheck",
		}
		assertPGCount(t, db, len(expectedIndexes), `
			SELECT count(*)
			FROM pg_catalog.pg_indexes
			WHERE schemaname = current_schema()
			  AND indexname IN ?`, expectedIndexes)

		// 3. 验证 blade_user GIN 表达式查询正常命中数据
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_user WHERE is_deleted = 0 AND role_id <> '' AND string_to_array(role_id, ',') @> ARRAY['1002']::text[]`)

		// 4. 验证幂等重跑 up SQL 与 down 回滚再重应用
		require.NoError(t, db.Exec(string(upRaw)).Error)
		require.NoError(t, db.Exec(string(downRaw)).Error)
		assertPGCount(t, db, 0, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname IN ?`, expectedIndexes)
		assertPGCount(t, db, 0, `
			SELECT count(*)
			FROM information_schema.columns
			WHERE table_schema = current_schema()
			  AND table_name IN ('blade_commerce_payment_order', 'blade_commerce_payment_refund')
			  AND column_name = 'reconciled_at'`)
		require.NoError(t, db.Exec(string(upRaw)).Error)
		assertPGCount(t, db, len(expectedIndexes), `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname IN ?`, expectedIndexes)
	})

	t.Run("fresh_000001_to_000036", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))
		require.NoError(t, VerifyLogIndexesExist(ctx, db))
	})
}
