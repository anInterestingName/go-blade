package migrateverify

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-blade/pkg/migration"
	"github.com/stretchr/testify/require"
)

// TestBE09Migration_000037_StaticAndRedlines 静态校验 000037 迁移脚本遵守零禁止 DDL 红线、
// 不触碰 8 项受保护日志索引，且包含 role_id 空白清洗与列序修正后的对账复核部分索引。
func TestBE09Migration_000037_StaticAndRedlines(t *testing.T) {
	upRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000037_be09_index_and_role_whitespace_fix.up.sql"))
	require.NoError(t, err)
	upBody := stripSQLComments(string(upRaw))
	upUpper := strings.ToUpper(upBody)

	downRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000037_be09_index_and_role_whitespace_fix.down.sql"))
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
			require.NotContains(t, body.upper, forbidden, "000037 %s 不得包含禁止语法: %s", body.name, forbidden)
		}
		require.False(t, forbiddenCheckWordRe.MatchString(body.raw), "000037 %s 不得包含 CHECK 约束", body.name)
		for _, protected := range RequiredLogIndexes {
			require.NotContains(t, body.raw, "DROP INDEX IF EXISTS "+protected, "000037 %s 不得删除受保护日志索引: %s", body.name, protected)
			require.NotContains(t, body.raw, "DROP INDEX "+protected, "000037 %s 不得删除受保护日志索引: %s", body.name, protected)
		}
	}

	for _, required := range []string{
		"UPDATE blade_user",
		`btrim(elem, E' \t\r\n\f\v')`,
		`string_to_array(role_id COLLATE "C", ',')`,
		`WHERE role_id COLLATE "C" ~ '[[:space:]]'`,
		"DROP INDEX IF EXISTS ix_c_payment_order_reconcile_recheck",
		"ON blade_commerce_payment_order (tenant_id, merchant_id, paid_at, reconciled_at, id)",
		"DROP INDEX IF EXISTS ix_c_payment_refund_reconcile_recheck",
		"ON blade_commerce_payment_refund (tenant_id, merchant_id, refunded_at, reconciled_at, id)",
		"CREATE INDEX IF NOT EXISTS idx_user_tenant_update_time_id",
		"ON blade_user (tenant_id, update_time, id)",
	} {
		require.Contains(t, upBody, required, "000037 up 迁移缺少必要语句: %s", required)
	}

	for _, requiredDown := range []string{
		"DROP INDEX IF EXISTS idx_user_tenant_update_time_id",
		"DROP INDEX IF EXISTS ix_c_payment_refund_reconcile_recheck",
		"ON blade_commerce_payment_refund (tenant_id, merchant_id, reconciled_at, refunded_at, id)",
		"DROP INDEX IF EXISTS ix_c_payment_order_reconcile_recheck",
		"ON blade_commerce_payment_order (tenant_id, merchant_id, reconciled_at, paid_at, id)",
	} {
		require.Contains(t, downBody, requiredDown, "000037 down 迁移缺少必要语句: %s", requiredDown)
	}
}

// TestBE09Migration_000037_PostgreSQLUpgradeFreshAndExplain 在真实 PostgreSQL 上验证：
// 1) 000036 -> 000037 升级清洗 role_id 历史空白、重建列序修正后的对账复核索引、down 回滚与幂等性；
// 2) 全新空库 000001 -> latest 全量迁移、红线校验与真实生产 SQL EXPLAIN (FORMAT JSON) 索引命中。
func TestBE09Migration_000037_PostgreSQLUpgradeFreshAndExplain(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	upRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000037_be09_index_and_role_whitespace_fix.up.sql"))
	require.NoError(t, err)
	downRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000037_be09_index_and_role_whitespace_fix.down.sql"))
	require.NoError(t, err)

	t.Run("upgrade_000036_to_000037_and_rollback", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo36FS := buildMigrationFSUpTo(t, migrationsDir(), "000036")
		applied, applyErr := migration.NewRunner(db, upTo36FS).Up(ctx)
		require.NoError(t, applyErr)
		require.NotEmpty(t, applied)

		now := time.Date(2026, 12, 10, 5, 0, 0, 0, time.UTC)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, create_time, update_time, status, is_deleted)
			VALUES (970001, 'shop', 'dirty_role_user', 'hash', 'DirtyRole', ?, ?, ?, 1, 0)
		`, " \t1001,\n 1002 \t, ", now, now).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))
		require.NoError(t, VerifyLogIndexesExist(ctx, db))

		var cleanedRoleID string
		require.NoError(t, db.Raw(`SELECT role_id FROM blade_user WHERE id = 970001`).Scan(&cleanedRoleID).Error)
		require.Equal(t, "1001,1002", cleanedRoleID)

		var orderDef, refundDef, userUpdateDef string
		require.NoError(t, db.Raw(`SELECT indexdef FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname = 'ix_c_payment_order_reconcile_recheck'`).Scan(&orderDef).Error)
		require.Contains(t, orderDef, "(tenant_id, merchant_id, paid_at, reconciled_at, id)")
		require.NoError(t, db.Raw(`SELECT indexdef FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname = 'ix_c_payment_refund_reconcile_recheck'`).Scan(&refundDef).Error)
		require.Contains(t, refundDef, "(tenant_id, merchant_id, refunded_at, reconciled_at, id)")
		require.NoError(t, db.Raw(`SELECT indexdef FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname = 'idx_user_tenant_update_time_id'`).Scan(&userUpdateDef).Error)
		require.Contains(t, userUpdateDef, "(tenant_id, update_time, id)")

		// 幂等重跑与回滚还原验证。
		require.NoError(t, db.Exec(string(upRaw)).Error)
		require.NoError(t, db.Exec(string(downRaw)).Error)
		require.NoError(t, db.Raw(`SELECT indexdef FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname = 'ix_c_payment_order_reconcile_recheck'`).Scan(&orderDef).Error)
		require.Contains(t, orderDef, "(tenant_id, merchant_id, reconciled_at, paid_at, id)")
		var userIdxCount int64
		require.NoError(t, db.Raw(`SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname = 'idx_user_tenant_update_time_id'`).Scan(&userIdxCount).Error)
		require.Zero(t, userIdxCount)
		require.NoError(t, db.Exec(string(upRaw)).Error)
	})

	t.Run("fresh_and_production_sql_explain", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))
		require.NoError(t, VerifyLogIndexesExist(ctx, db))

		now := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
		oldTime := now.Add(-40 * 24 * time.Hour)
		oldReconciled := now.Add(-39 * 24 * time.Hour)
		recentPaid := now.Add(-2 * time.Hour)
		recentWindowPaid := now.Add(-1 * time.Hour)
		recentReconciled := now.Add(-10 * time.Minute)
		stalePaid := now.Add(-30 * time.Hour)
		staleRecheck := now.Add(-25 * time.Hour)

		require.NoError(t, db.Exec(`
			INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, create_time, update_time, status, is_deleted)
			SELECT 971000 + g, 'shop', 'noise37_' || g, 'hash', 'Noise37', (10000 + g)::text || ',' || (20000 + g)::text, ?, ?, 1, 0
			FROM generate_series(1, 2000) AS g
		`, now, oldTime).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_user (id, tenant_id, account, password, name, role_id, create_time, update_time, status, is_deleted)
			VALUES (970101, 'shop', 'alice37', 'hash', 'Alice37', '1001,1002', ?, ?, 1, 0)
		`, now, now).Error)

		require.NoError(t, db.Exec(`
			INSERT INTO blade_desk_inbox (id, recipient_user_id, event_type, biz_type, biz_id, title, action_status, is_read, channel_mask, tenant_id, create_time, update_time, status, is_deleted)
			SELECT 972000 + g, 970101, 'PAYMENT_REFUND_RESULT', 'PAYMENT_REFUND', 972000 + g, 'open', 'OPEN', false, 1, 'shop', ?, ?, 1, 0
			FROM generate_series(1, 500) AS g
		`, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_desk_inbox (id, recipient_user_id, event_type, biz_type, biz_id, title, action_status, is_read, channel_mask, tenant_id, create_time, update_time, status, is_deleted)
			VALUES (970201, 970101, 'PAYMENT_REFUND_RESULT', 'PAYMENT_REFUND', 970501, 'done', 'HANDLED', true, 1, 'shop', ?, ?, 1, 0)
		`, oldTime, oldTime).Error)

		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_order
				(id, recharge_id, merchant_id, channel, merchant_revision, credential_version, method, terminal, merchant_order_no, channel_trade_no, state, paid_at, reconciled_at, expires_at, tenant_id, create_time, update_time)
			SELECT 973000 + g, 973000 + g, 970401, 'EPAYV2', 1, 1, 'ALIPAY', 'DESKTOP', 'MOLD' || g, 'TROLD' || g, 'PAID', ?, ?, ?, 'shop', ?, ?
			FROM generate_series(1, 2000) AS g
		`, oldTime, oldReconciled, oldTime.Add(time.Hour), now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_order
				(id, recharge_id, merchant_id, channel, merchant_revision, credential_version, method, terminal, merchant_order_no, channel_trade_no, state, paid_at, reconciled_at, expires_at, tenant_id, create_time, update_time)
			SELECT 976000 + g, 976000 + g, 970401, 'EPAYV2', 1, 1, 'ALIPAY', 'DESKTOP', 'MREC' || g, 'TRREC' || g, 'PAID', ?, ?, ?, 'shop', ?, ?
			FROM generate_series(1, 20) AS g
		`, recentWindowPaid, recentReconciled, recentWindowPaid.Add(time.Hour), now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_order
				(id, recharge_id, merchant_id, channel, merchant_revision, credential_version, method, terminal, merchant_order_no, channel_trade_no, state, paid_at, reconciled_at, expires_at, tenant_id, create_time, update_time)
			VALUES
				(970301, 970101, 970401, 'EPAYV2', 1, 1, 'ALIPAY', 'DESKTOP', 'MORD970301', 'TR970301', 'PAID', ?, NULL, ?, 'shop', ?, ?),
				(970302, 970102, 970401, 'EPAYV2', 1, 1, 'ALIPAY', 'DESKTOP', 'MORD970302', 'TR970302', 'PAID', ?, ?, ?, 'shop', ?, ?)
		`, recentPaid, recentPaid.Add(time.Hour), now, now, stalePaid, staleRecheck, stalePaid.Add(time.Hour), now, now).Error)

		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_refund
				(id, payment_id, merchant_id, request_id, reason, merchant_refund_no, channel_refund_no, state, refunded_at, reconciled_at, tenant_id, create_time, update_time)
			SELECT 977000 + g, 973000 + g, 970401, 'rreq_old_' || g || '_123456', '退款old', 'ROLD' || g, 'CROLD' || g, 'SUCCEEDED', ?, ?, 'shop', ?, ?
			FROM generate_series(1, 2000) AS g
		`, oldTime, oldReconciled, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_refund
				(id, payment_id, merchant_id, request_id, reason, merchant_refund_no, channel_refund_no, state, refunded_at, reconciled_at, tenant_id, create_time, update_time)
			SELECT 980000 + g, 976000 + g, 970401, 'rreq_rec_' || g || '_123456', '退款rec', 'RREC' || g, 'CRREC' || g, 'SUCCEEDED', ?, ?, 'shop', ?, ?
			FROM generate_series(1, 20) AS g
		`, recentWindowPaid, recentReconciled, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_payment_refund
				(id, payment_id, merchant_id, request_id, reason, merchant_refund_no, channel_refund_no, state, refunded_at, reconciled_at, tenant_id, create_time, update_time)
			VALUES
				(970501, 970301, 970401, 'rreq_970501_123456', '退款1', 'R970501', 'CR970501', 'SUCCEEDED', ?, NULL, 'shop', ?, ?),
				(970502, 970302, 970401, 'rreq_970502_123456', '退款2', 'R970502', 'CR970502', 'SUCCEEDED', ?, ?, 'shop', ?, ?)
		`, recentPaid, now, now, stalePaid, staleRecheck, now, now).Error)

		for _, vacuumSQL := range []string{
			`VACUUM ANALYZE blade_user`,
			`VACUUM ANALYZE blade_desk_inbox`,
			`VACUUM ANALYZE blade_commerce_payment_order`,
			`VACUUM ANALYZE blade_commerce_payment_refund`,
		} {
			require.NoError(t, db.Exec(vacuumSQL).Error)
		}

		since := now.Add(-7 * 24 * time.Hour)
		recheckBefore := now.Add(-24 * time.Hour)

		explainHits := []struct {
			name    string
			sql     string
			args    []any
			indexes []string
		}{
			{
				name:    "system_role_delete_gin",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id FROM blade_user WHERE is_deleted = 0 AND role_id <> '' AND string_to_array(role_id, ',') && ARRAY['1002']::text[] LIMIT 1`,
				indexes: []string{"idx_user_role_ids_gin"},
			},
			{
				name:    "system_notification_recipients_gin",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id FROM blade_user WHERE tenant_id = 'shop' AND status = 1 AND is_deleted = 0 AND role_id <> '' AND string_to_array(role_id, ',') && ARRAY['1001','1002']::text[]`,
				indexes: []string{"idx_user_role_ids_gin"},
			},
			{
				name:    "desk_inbox_cleanup",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id FROM blade_desk_inbox WHERE is_deleted = 0 AND is_read = true AND action_status <> 'OPEN' AND create_time <= ? ORDER BY create_time ASC, id ASC LIMIT 500`,
				args:    []any{now.Add(-30 * 24 * time.Hour)},
				indexes: []string{"ix_desk_inbox_cleanup"},
			},
			{
				name:    "payment_order_unreconciled",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id FROM blade_commerce_payment_order WHERE tenant_id = 'shop' AND merchant_id = 970401 AND paid_at >= ? AND state = 'PAID' AND reconciled_at IS NULL AND id > 0 ORDER BY id ASC LIMIT 100`,
				args:    []any{since},
				indexes: []string{"ix_c_payment_order_unreconciled"},
			},
			{
				name:    "payment_order_reconcile_recheck",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id FROM blade_commerce_payment_order WHERE tenant_id = 'shop' AND merchant_id = 970401 AND paid_at >= ? AND state = 'PAID' AND reconciled_at IS NOT NULL AND reconciled_at <= ? AND id > 0 ORDER BY id ASC LIMIT 100`,
				args:    []any{since, recheckBefore},
				indexes: []string{"ix_c_payment_order_reconcile_recheck"},
			},
			{
				name:    "payment_refund_unreconciled",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id FROM blade_commerce_payment_refund WHERE tenant_id = 'shop' AND merchant_id = 970401 AND state = 'SUCCEEDED' AND refunded_at >= ? AND reconciled_at IS NULL AND id > 0 ORDER BY id ASC LIMIT 100`,
				args:    []any{since},
				indexes: []string{"ix_c_payment_refund_unreconciled"},
			},
			{
				name:    "payment_refund_reconcile_recheck",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id FROM blade_commerce_payment_refund WHERE tenant_id = 'shop' AND merchant_id = 970401 AND state = 'SUCCEEDED' AND refunded_at >= ? AND reconciled_at IS NOT NULL AND reconciled_at <= ? AND id > 0 ORDER BY id ASC LIMIT 100`,
				args:    []any{since, recheckBefore},
				indexes: []string{"ix_c_payment_refund_reconcile_recheck"},
			},
			{
				name:    "system_commerce_users_incremental",
				sql:     `EXPLAIN (FORMAT JSON) SELECT id, dept_id, account, name, status FROM blade_user WHERE tenant_id = 'shop' AND is_deleted = 0 AND update_time >= ? AND id > 0 ORDER BY id ASC LIMIT 101`,
				args:    []any{since},
				indexes: []string{"idx_user_tenant_update_time_id"},
			},
		}

		for _, tc := range explainHits {
			t.Run(tc.name, func(t *testing.T) {
				tx := db.Begin()
				require.NoError(t, tx.Error)
				defer func() { _ = tx.Rollback().Error }()
				require.NoError(t, tx.Exec(`SET LOCAL enable_seqscan = off`).Error)

				var planJSON string
				require.NoError(t, tx.Raw(tc.sql, tc.args...).Scan(&planJSON).Error, fmt.Sprintf("explain %s failed", tc.name))
				for _, idx := range tc.indexes {
					require.Contains(t, planJSON, idx, "生产 SQL %s 的执行计划必须命中索引 %s\nplan=%s", tc.name, idx, planJSON)
				}
			})
		}
	})
}
