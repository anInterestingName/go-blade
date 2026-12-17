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

// TestVPNFreezeMigration_000039_StaticAndRedlines 静态校验 000039 迁移脚本符合 AGENTS.md §3.5.5 架构红线
// （零外键、零业务 CHECK、零触发器、零生成列、零 DROP、不触碰商城表），
// 且完整声明 blade_vpn_account 冻结列、局部索引、vpn:account:delete 按钮菜单与默认管理员最小授权，
// 同时验证 down 脚本按逆序安全回滚。
func TestVPNFreezeMigration_000039_StaticAndRedlines(t *testing.T) {
	upRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000039_vpn_account_freeze_revoke_and_delete.up.sql"))
	require.NoError(t, err)
	upContent := string(upRaw)
	upBody := stripSQLComments(upContent)
	upUpper := strings.ToUpper(upBody)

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
		"BLADE_COMMERCE_",
	} {
		require.NotContains(t, upUpper, forbidden, "000039 up 迁移不得包含禁止语法或触碰商城表: %s", forbidden)
	}
	require.False(t, forbiddenCheckWordRe.MatchString(upBody), "000039 up 迁移不得包含 CHECK 约束")
	require.False(t, forbiddenDropWordRe.MatchString(upBody), "000039 up 迁移不得包含 DROP 语句")
	require.NotContains(t, strings.ToUpper(upContent), "BLADE_COMMERCE_", "000039 up 迁移全文不得触碰商城表")

	// 不得新建任何数据表，仅向 blade_vpn_account 追加冻结列和局部索引
	require.Empty(t, createTableRe.FindAllStringSubmatch(upBody, -1), "000039 不应新建表")

	var createdIndexes []string
	for _, match := range createIndexRe.FindAllStringSubmatch(upBody, -1) {
		createdIndexes = append(createdIndexes, match[1])
	}
	require.Equal(t, []string{"idx_vpn_account_frozen"}, createdIndexes)

	for _, required := range []string{
		"ALTER TABLE blade_vpn_account",
		"ADD COLUMN IF NOT EXISTS frozen smallint NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS freeze_reason varchar(255) NOT NULL DEFAULT ''",
		"ON blade_vpn_account (tenant_id, frozen, id DESC)",
		"WHERE is_deleted = 0",
		"1123598815738681530",
		"1123598815738681302",
		"'vpn_account_delete'",
		"'删除账户'",
		"'vpn:account:delete'",
		"1123598817738900000",
		"1123598816738675201",
		"ON CONFLICT (id) DO NOTHING",
		"WHERE NOT EXISTS",
	} {
		require.Contains(t, upBody, required, "000039 up 迁移缺少必要逻辑或标识: %s", required)
	}

	// 验证 down 脚本存在并按逆序回滚
	downRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000039_vpn_account_freeze_revoke_and_delete.down.sql"))
	require.NoError(t, err)
	downBody := stripSQLComments(string(downRaw))
	for _, rollbackTarget := range []string{
		"DELETE FROM blade_role_menu",
		"DELETE FROM blade_menu",
		"1123598815738681530",
		"DROP INDEX IF EXISTS idx_vpn_account_frozen",
		"ALTER TABLE blade_vpn_account",
		"DROP COLUMN IF EXISTS freeze_reason",
		"DROP COLUMN IF EXISTS frozen",
	} {
		require.Contains(t, downBody, rollbackTarget, "000039 down 迁移缺少回滚语句: %s", rollbackTarget)
	}
}

// TestVPNFreezeMigration_000039_PostgreSQL 在真实 PostgreSQL 18 环境中验证：
// 1) 从零空库初始化至 000039、列默认值/status 不变、部分索引、菜单授权与架构红线；
// 2) 从 000038 增量升级至 000039、存量行兼容、幂等重跑及 .down.sql 回滚再升级。
func TestVPNFreezeMigration_000039_PostgreSQL(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	const (
		menuVPNAccounts      int64 = 1123598815738681302
		menuVPNAccountDelete int64 = 1123598815738681530
		roleAdmin            int64 = 1123598816738675201
		roleUser             int64 = 1123598816738675202
	)

	upRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000039_vpn_account_freeze_revoke_and_delete.up.sql"))
	require.NoError(t, err)
	upSQL := string(upRaw)

	downRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000039_vpn_account_freeze_revoke_and_delete.down.sql"))
	require.NoError(t, err)
	downSQL := string(downRaw)

	t.Run("空库从零初始化至000039与红线验证", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyCoreTablesExist(ctx, db))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		assertPGCount(t, db, 1, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND tablename = 'blade_vpn_account' AND indexname = 'idx_vpn_account_frozen'`)
		assertPGCount(t, db, 2, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_vpn_account' AND column_name IN ('frozen', 'freeze_reason')`)
		assertPGCount(t, db, 2, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_vpn_account_operation' AND ((column_name = 'prev_frozen' AND is_nullable = 'YES') OR (column_name = 'prev_freeze_reason' AND is_nullable = 'NO'))`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_vpn_account' AND column_name = 'status' AND column_default LIKE '1%'`)

		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND code = 'vpn_account_delete' AND action = 'vpn:account:delete' AND category = 2 AND sort = 8 AND is_deleted = 0`, menuVPNAccountDelete, menuVPNAccounts)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuVPNAccountDelete)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleUser, menuVPNAccountDelete)
	})

	t.Run("从000038增量升级至000039_存量行兼容幂等及回滚再升级", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo38FS := buildMigrationFSUpTo(t, migrationsDir(), "000038")
		applied, applyErr := migration.NewRunner(db, upTo38FS).Up(ctx)
		require.NoError(t, applyErr)
		require.NotEmpty(t, applied)

		now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_vpn_account
				(id, panel_key, username, remote_created_at, owner_user_id, owner_dept_id, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(990001, 'hk', 'legacy_vpn_user', '2026-12-01T00:00:00Z', 8801, 0, '000000', ?, ?, 1, 0)
		`, now, now).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_vpn_account WHERE id = 990001 AND status = 1 AND frozen = 0 AND freeze_reason = ''`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuVPNAccountDelete)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleUser, menuVPNAccountDelete)

		// 幂等重跑 000039
		var beforeRoleMenus int
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_role_menu`).Scan(&beforeRoleMenus).Error)
		require.NoError(t, db.Exec(upSQL).Error)
		assertPGCount(t, db, beforeRoleMenus, `SELECT count(*) FROM blade_role_menu`)

		// 回滚并重新升级
		require.NoError(t, db.Exec(downSQL).Error)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE menu_id = ?`, menuVPNAccountDelete)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_menu WHERE id = ?`, menuVPNAccountDelete)
		assertPGCount(t, db, 0, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND tablename = 'blade_vpn_account' AND indexname = 'idx_vpn_account_frozen'`)
		assertPGCount(t, db, 0, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_vpn_account' AND column_name IN ('frozen', 'freeze_reason')`)
		assertPGCount(t, db, 0, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_vpn_account_operation' AND column_name IN ('prev_frozen', 'prev_freeze_reason')`)

		require.NoError(t, db.Exec(upSQL).Error)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_vpn_account WHERE id = 990001 AND status = 1 AND frozen = 0 AND freeze_reason = ''`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND action = 'vpn:account:delete' AND is_deleted = 0`, menuVPNAccountDelete)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuVPNAccountDelete)
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))
	})
}
