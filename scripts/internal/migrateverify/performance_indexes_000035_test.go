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

func stripSQLComments(raw string) string {
	var lines []string
	for _, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		lines = append(lines, trimmed)
	}
	return strings.Join(lines, "\n")
}

// TestPerformanceIndexesMigration_000035_StaticAndRedlines 静态校验 000035 迁移脚本遵守零外键/CHECK/触发器/生成列红线、
// 无事务冲突关键字（CONCURRENTLY/BEGIN/COMMIT），且未误删 8 项 RequiredLogIndexes。
func TestPerformanceIndexesMigration_000035_StaticAndRedlines(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(migrationsDir(), "000035_performance_indexes_and_cleanup.up.sql"))
	require.NoError(t, err)
	sqlBody := stripSQLComments(string(raw))
	upperBody := strings.ToUpper(sqlBody)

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
		require.NotContains(t, upperBody, forbidden, "000035 迁移不得包含禁止语法: %s", forbidden)
	}
	require.False(t, forbiddenCheckWordRe.MatchString(sqlBody), "000035 迁移不得包含 CHECK 约束")

	// 严禁触碰任何一项 RequiredLogIndexes
	for _, protected := range RequiredLogIndexes {
		require.NotContains(t, sqlBody, "DROP INDEX IF EXISTS "+protected, "000035 不得删除受保护日志/清理索引: %s", protected)
	}

	// 验证 46 个 *_padspace、13 个 idx_*_is_deleted 与 2 个 blade_log_usual 冗余索引均有显式清理，且 3 个无孪生 rtrim 索引安全重建
	for _, required := range []string{
		"DROP INDEX IF EXISTS uk_user_active_account_padspace",
		"DROP INDEX IF EXISTS blade_report_design_session_pkey_padspace",
		"DROP INDEX IF EXISTS idx_top_menu_is_deleted",
		"DROP INDEX IF EXISTS idx_log_usual_tenant_time",
		"DROP INDEX IF EXISTS idx_log_usual_level",
		"ALTER INDEX uq_c_asset_entry_payment_source_new RENAME TO uq_c_asset_entry_payment_source",
		"ALTER INDEX uq_c_card_hash_live_new RENAME TO uq_c_card_hash_live",
		"ALTER INDEX uq_c_settlement_entry_active_new RENAME TO uq_c_settlement_entry_active",
		"ADD COLUMN IF NOT EXISTS cancel_next_attempt",
		"CREATE INDEX IF NOT EXISTS idx_dict_code_c_sort_id",
		"code COLLATE \"C\"",
		"CREATE INDEX IF NOT EXISTS ix_desk_inbox_open_recipient",
		"CREATE INDEX IF NOT EXISTS idx_vpn_sub_cancel_due",
	} {
		require.Contains(t, sqlBody, required, "000035 迁移缺少必要语句: %s", required)
	}
}

// TestPerformanceIndexesMigration_000035_PostgreSQLUpgradeAndCleanup 在真实 PG 上验证从 000034 升级至 000035：
// 存量尾随空格清洗、cancel_next_attempt 回填、61 个冗余索引清理、3 个无孪生部分唯一索引去 rtrim 重建与 8 项日志索引完整。
func TestPerformanceIndexesMigration_000035_PostgreSQLUpgradeAndCleanup(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	db := openIsolatedPGDB(t, dsn)
	ctx := t.Context()

	upTo34FS := buildMigrationFSUpTo(t, migrationsDir(), "000034")
	applied, err := migration.NewRunner(db, upTo34FS).Up(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, applied)

	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	// 插入带尾随空格的历史租户与账号，及处于 cancel_state=1 的 VPN 订阅行
	require.NoError(t, db.Exec(`
		INSERT INTO blade_user (id, tenant_id, account, password, name, create_time, update_time, status, is_deleted)
		VALUES (950001, 'shop ', 'alice35  ', 'hash', 'Alice', ?, ?, 1, 0)
	`, now, now).Error)
	require.NoError(t, db.Exec(`
		INSERT INTO blade_vpn_subscription
			(id, source, request_id, order_id, owner_user_id, owner_dept_id, version_id, cancel_state, next_attempt, tenant_id, create_time, update_time, status, is_deleted)
		VALUES
			(950101, 'commerce ', 'req_950101 ', 950201, 22, 0, 1, 1, ?, 'shop ', ?, ?, 5, 0)
	`, now.Add(time.Minute), now, now).Error)

	// 执行 000035 增量迁移并校验全套红线与日志索引
	require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
	require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))
	require.NoError(t, VerifyLogIndexesExist(ctx, db))

	// 1. 历史尾随空格已被清洗
	assertPGCount(t, db, 1, `SELECT count(*) FROM blade_user WHERE id = 950001 AND tenant_id COLLATE "C" = 'shop' AND account COLLATE "C" = 'alice35'`)
	assertPGCount(t, db, 1, `SELECT count(*) FROM blade_vpn_subscription WHERE id = 950101 AND tenant_id COLLATE "C" = 'shop' AND source COLLATE "C" = 'commerce' AND request_id COLLATE "C" = 'req_950101'`)

	// 2. VPN cancel_next_attempt 已回填且原 next_attempt 已置空
	assertPGCount(t, db, 1, `SELECT count(*) FROM blade_vpn_subscription WHERE id = 950101 AND cancel_next_attempt IS NOT NULL AND next_attempt IS NULL`)

	// 3. 61 个冗余索引确认已全部移除，49 个含 rtrim( 的索引归零
	assertPGCount(t, db, 0, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND (indexname LIKE '%_padspace' OR indexname LIKE 'idx_%_is_deleted' OR indexname IN ('idx_log_usual_tenant_time', 'idx_log_usual_level') OR indexdef ILIKE '%rtrim(%')`)

	// 4. 3 个无孪生部分唯一索引保留原名且不包含 rtrim
	assertPGCount(t, db, 3, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname IN ('uq_c_asset_entry_payment_source', 'uq_c_card_hash_live', 'uq_c_settlement_entry_active') AND indexdef NOT ILIKE '%rtrim(%'`)

	// 5. 新增核心索引就绪（含 blade_dict COLLATE "C"）
	assertPGCount(t, db, 1, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname = 'idx_dict_code_c_sort_id' AND indexdef LIKE '%COLLATE "C"%'`)
}
