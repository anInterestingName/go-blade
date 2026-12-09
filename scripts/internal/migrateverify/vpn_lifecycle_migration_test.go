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

// TestVPNLifecycleMigration_000034_StaticAndRedlines 静态校验 000034 迁移脚本符合 AGENTS.md §3.5.5 架构红线
// （零外键、零业务 CHECK、零触发器、零生成列），且完整声明 tier、生命周期字段、索引、授权收回与引号报价表。
func TestVPNLifecycleMigration_000034_StaticAndRedlines(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(migrationsDir(), "000034_vpn_plan_tier_and_lifecycle.up.sql"))
	require.NoError(t, err)
	content := string(raw)

	var sqlLines []string
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		sqlLines = append(sqlLines, trimmed)
	}
	sqlBody := strings.Join(sqlLines, "\n")
	upperBody := strings.ToUpper(sqlBody)

	for _, forbidden := range []string{
		"FOREIGN KEY",
		"REFERENCES",
		"TRIGGER",
		"FUNCTION",
		"PROCEDURE",
		"GENERATED ALWAYS",
	} {
		require.NotContains(t, upperBody, forbidden, "000034 迁移不得包含禁止语法: %s", forbidden)
	}
	require.False(t, forbiddenCheckWordRe.MatchString(sqlBody), "000034 迁移不得包含 CHECK 约束")

	var createdTables []string
	for _, match := range createTableRe.FindAllStringSubmatch(sqlBody, -1) {
		createdTables = append(createdTables, match[1])
	}
	require.Equal(t, []string{"blade_commerce_upgrade_quote"}, createdTables)

	var createdIndexes []string
	for _, match := range createIndexRe.FindAllStringSubmatch(sqlBody, -1) {
		createdIndexes = append(createdIndexes, match[1])
	}
	require.Equal(t, []string{
		"idx_vpn_plan_tier",
		"idx_vpn_sub_source_change",
		"idx_vpn_sub_pending_downgrade",
		"idx_vpn_sub_cancel_state",
		"ix_c_order_credit_source",
		"ix_c_order_credit_sub",
		"uq_c_settlement_entry_active",
		"uq_c_upgrade_quote_token",
		"ix_c_upgrade_quote_buyer",
		"ix_c_upgrade_quote_expired_cleanup",
	}, createdIndexes)

	for _, required := range []string{
		"1123598815738681304",
		"'vpn_account_bind'",
		"ADD COLUMN IF NOT EXISTS tier integer NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS plan_tier integer NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS change_type varchar(16)",
		"ADD COLUMN IF NOT EXISTS cancel_state smallint NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS reset_state smallint NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS reset_pre_offset bigint NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS original_points bigint NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS upgrade_credit_locked boolean NOT NULL DEFAULT false",
		"ADD COLUMN IF NOT EXISTS quote_expires_at timestamp(3) without time zone NULL DEFAULT NULL",
		"ALTER COLUMN asset_entry_id DROP NOT NULL",
		"CREATE TABLE IF NOT EXISTS blade_commerce_upgrade_quote",
		"ix_c_upgrade_quote_expired_cleanup",
		"WHERE consumed_order_id IS NULL",
	} {
		require.Contains(t, sqlBody, required, "000034 迁移缺少必要逻辑: %s", required)
	}
}

// TestVPNLifecycleMigration_000034_PostgreSQLUpgradeAndBackfill 在真实 PostgreSQL 上验证从 000033 增量升级至 000034 的回填、
// 授权收回、0 实付结算部分唯一索引及幂等性与架构红线。
func TestVPNLifecycleMigration_000034_PostgreSQLUpgradeAndBackfill(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	migRaw000034, err := os.ReadFile(filepath.Join(migrationsDir(), "000034_vpn_plan_tier_and_lifecycle.up.sql"))
	require.NoError(t, err)
	migSQL000034 := string(migRaw000034)

	t.Run("存量从000033升级至000034_回填与红线及幂等", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo33FS := buildMigrationFSUpTo(t, migrationsDir(), "000033")
		applied, applyErr := migration.NewRunner(db, upTo33FS).Up(ctx)
		require.NoError(t, applyErr)
		require.NotEmpty(t, applied)

		now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

		// 1. 插入历史主订阅（无 renewal_subscription_id）与直接续期订阅（renewal_subscription_id IS NOT NULL）
		require.NoError(t, db.Exec(`
			INSERT INTO blade_vpn_subscription
				(id, source, request_id, order_id, owner_user_id, owner_dept_id, version_id, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(880001, 'commerce', 'req_sub_root', 770001, 22, 0, 1, 'shop', ?, ?, 5, 0)
		`, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_vpn_subscription
				(id, source, request_id, order_id, owner_user_id, owner_dept_id, version_id, renewal_subscription_id, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(880002, 'commerce', 'req_sub_ren', 770002, 22, 0, 1, 880001, 'shop', ?, ?, 5, 0)
		`, now, now).Error)

		// 2. 插入历史商城订单与直付单验证 original_points 回填
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_order
				(id, order_no, buyer_id, settlement_method, unit, total_points, completed_time, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(770001, 'P770001', 22, 'POINTS', 'POINT', 180, ?, 'shop', ?, ?, 1, 0)
		`, now, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_direct_purchase
				(id, recharge_id, buyer_id, product_id, sku_id, sale_revision, delivery_type, product_name, sku_name, quantity,
				 unit_points, total_points, cash_points, cash_amount_fen, cash_method, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(660001, 660101, 22, 10, 11, 1, 'SERVICE', 'VPN', '基础版', 1, 180, 180, 180, 180, 'WECHAT', 'shop', ?, ?, 1, 0)
		`, now, now).Error)

		// 3. 插入存量 vpn_account_bind 角色菜单关联验证 000034 收权但保留菜单本体
		var roleMenusBefore int64
		require.NoError(t, db.Raw(`
			SELECT count(*)
			FROM blade_role_menu rm
			JOIN blade_menu m ON m.id = rm.menu_id
			WHERE m.id = 1123598815738681304 OR m.code = 'vpn_account_bind'`).Scan(&roleMenusBefore).Error)
		if roleMenusBefore == 0 {
			require.NoError(t, db.Exec(`
				INSERT INTO blade_role_menu (id, role_id, menu_id)
				VALUES (1123598817738999901, 1123598816738675201, 1123598815738681304)
				ON CONFLICT (id) DO NOTHING`).Error)
		}

		// 执行全量升级至 000034 + 红线验证
		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		// 校验授权收回但菜单行保留
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu rm JOIN blade_menu m ON m.id = rm.menu_id WHERE m.id = 1123598815738681304 OR m.code = 'vpn_account_bind'`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = 1123598815738681304 OR code = 'vpn_account_bind'`)

		// 校验 change_type 回填：主订阅 activate、续期 renew
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_vpn_subscription WHERE id = 880001 AND change_type = 'activate'`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_vpn_subscription WHERE id = 880002 AND change_type = 'renew'`)

		// 校验 original_points 回填
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_commerce_order WHERE id = 770001 AND original_points = 180`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_commerce_direct_purchase WHERE id = 660001 AND original_points = 180`)

		// 校验 0 实付结算允许插入多条 asset_entry_id IS NULL 且对非空 asset_entry_id 保持唯一
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_settlement (id, order_id, asset_entry_id, method, unit, amount, tenant_id, create_time)
			VALUES
				(550001, 770001, NULL, 'POINTS', 'POINT', 0, 'shop', ?),
				(550002, 770002, NULL, 'POINTS', 'POINT', 0, 'shop', ?)
		`, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_commerce_settlement (id, order_id, asset_entry_id, method, unit, amount, tenant_id, create_time)
			VALUES (550003, 770003, 991001, 'POINTS', 'POINT', 100, 'shop', ?)
		`, now).Error)
		require.Error(t, db.Exec(`
			INSERT INTO blade_commerce_settlement (id, order_id, asset_entry_id, method, unit, amount, tenant_id, create_time)
			VALUES (550004, 770004, 991001, 'POINTS', 'POINT', 100, 'shop', ?)
		`, now).Error, "非空 asset_entry_id 仍须保持部分唯一约束")

		// 校验升级报价表与全部 3 个索引存在
		assertPGCount(t, db, 3, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND tablename = 'blade_commerce_upgrade_quote' AND indexname IN ('uq_c_upgrade_quote_token', 'ix_c_upgrade_quote_buyer', 'ix_c_upgrade_quote_expired_cleanup')`)

		// 幂等重跑 000034 不得报错
		require.NoError(t, db.Exec(migSQL000034).Error)
	})
}
