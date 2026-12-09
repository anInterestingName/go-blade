package migrateverify

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/go-blade/pkg/migration"
	"github.com/stretchr/testify/require"
)

var forbiddenCheckWordRe = regexp.MustCompile(`(?i)\bCHECK\b`)

// TestSystemSettingsMigration_000033_StaticAndRedlines 静态校验 000033 迁移脚本满足 AGENTS.md §3.5.5
// 架构红线（零外键、零业务 CHECK、零触发器、零生成列、零 DROP、不触碰商城表），
// 且完整声明 blade_system_setting_doc、account.registerUser 迁移、新增/迁入菜单号段与幂等授权迁移。
func TestSystemSettingsMigration_000033_StaticAndRedlines(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(migrationsDir(), "000033_system_settings_center.up.sql"))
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
		"ALTER TABLE",
		"BLADE_COMMERCE_",
	} {
		require.NotContains(t, upperBody, forbidden, "000033 迁移不得包含禁止语法或触碰商城表: %s", forbidden)
	}
	require.False(t, forbiddenCheckWordRe.MatchString(sqlBody), "000033 迁移不得包含 CHECK 约束")
	require.False(t, forbiddenDropWordRe.MatchString(sqlBody), "000033 迁移不得包含 DROP 语句")
	require.NotContains(t, strings.ToUpper(content), "BLADE_COMMERCE_", "000033 迁移全文不得触碰商城表")

	// 校验仅新建 blade_system_setting_doc 表与 uk_system_setting_doc_tenant_group 部分唯一索引
	var createdTables []string
	for _, match := range createTableRe.FindAllStringSubmatch(sqlBody, -1) {
		createdTables = append(createdTables, match[1])
	}
	require.Equal(t, []string{"blade_system_setting_doc"}, createdTables)

	var createdIndexes []string
	for _, match := range createIndexRe.FindAllStringSubmatch(sqlBody, -1) {
		createdIndexes = append(createdIndexes, match[1])
	}
	require.Equal(t, []string{"uk_system_setting_doc_tenant_group"}, createdIndexes)

	for _, required := range []string{
		// 新建表与索引核心字段
		"blade_system_setting_doc",
		"group_key varchar(64)",
		"payload_json jsonb NOT NULL",
		"lock_version bigint NOT NULL DEFAULT 1",
		"tenant_id varchar(12)",
		"uk_system_setting_doc_tenant_group",
		"ON blade_system_setting_doc (tenant_id, group_key)",
		"WHERE is_deleted = 0",
		// 注册参数迁移
		"'settings.auth.register.enabled'",
		"'account.registeruser'",
		"1123598819738700000",
		// 新增菜单号段 1500..1512
		"1123598815738681500",
		"1123598815738681501",
		"1123598815738681502",
		"1123598815738681503",
		"1123598815738681504",
		"1123598815738681505",
		"1123598815738681506",
		"1123598815738681507",
		"1123598815738681508",
		"1123598815738681509",
		"1123598815738681510",
		"1123598815738681511",
		"1123598815738681512",
		"'system:settings:general:view'",
		"'system:settings:general:edit'",
		"'system:settings:security:view'",
		"'system:settings:security:edit'",
		"'system:settings:legal:view'",
		"'system:settings:legal:edit'",
		"'auth:settings:view'",
		"'auth:settings:edit'",
		// 既有节点迁入与收口
		"1123598815738681450",
		"1123598815738675377",
		"1123598815738675348",
		"1123598815738675333",
		"1123598815738675334",
		"1123598815738675206",
		"1123598815738681324",
		"1123598815738681325",
		"1123598815738681326",
		// 角色授权与顶栏幂等迁绑
		"1123598817738850000",
		"1123598818738850000",
		"GREATEST(",
		"row_number() OVER",
		"WHERE NOT EXISTS",
		"ON CONFLICT (id) DO NOTHING",
		"blade_role_menu",
		"blade_top_menu_setting",
	} {
		require.Contains(t, sqlBody, required, "000033 迁移缺少必要逻辑或标识: %s", required)
	}
}

// TestSystemSettingsMigration_000033_PostgreSQL 在真实 PostgreSQL 环境中验证
// 空库初始化至 000033、从 000032 增量升级（含参数迁移、自定义 VPN 子项保护、存量角色补齐、顶栏改绑与完全幂等）以及公共架构红线。
func TestSystemSettingsMigration_000033_PostgreSQL(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	const (
		menuSystemSettings int64 = 1123598815738681500
		menuSettingsFeat   int64 = 1123598815738681510
		menuMail           int64 = 1123598815738681450
		menuOSS            int64 = 1123598815738675377
		menuOSSList        int64 = 1123598815738675348
		menuOSSAdd         int64 = 1123598815738675333
		menuOSSDelete      int64 = 1123598815738675334
		menuParam          int64 = 1123598815738675206
		menuVPNSettings    int64 = 1123598815738681324
		menuVPNView        int64 = 1123598815738681325
		menuVPNEdit        int64 = 1123598815738681326
		roleAdmin          int64 = 1123598816738675201
	)

	migRaw000033, err := os.ReadFile(filepath.Join(migrationsDir(), "000033_system_settings_center.up.sql"))
	require.NoError(t, err)
	migSQL000033 := string(migRaw000033)

	t.Run("空库初始化至000033并满足红线", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		// 注册参数已迁移且旧键已逻辑删除
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_param WHERE tenant_id = '000000' AND param_key = 'settings.auth.register.enabled' AND param_value = 'false' AND lock_version = 1 AND is_deleted = 0`)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_param WHERE param_key = 'account.registerUser' AND is_deleted = 0`)

		// 系统设置顶级目录含 7 个有效二级菜单，1324 已下线
		assertPGCount(t, db, 7, `SELECT count(*) FROM blade_menu WHERE parent_id = ? AND category = 1 AND is_deleted = 0`, menuSystemSettings)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 5 AND name = '邮件服务'`, menuMail, menuSystemSettings)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 6`, menuOSS, menuSystemSettings)
		assertPGCount(t, db, 3, `SELECT count(*) FROM blade_menu WHERE id IN (?, ?, ?) AND parent_id = ?`, menuOSSList, menuOSSAdd, menuOSSDelete, menuOSS)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 7 AND name = '高级参数'`, menuParam, menuSystemSettings)
		assertPGCount(t, db, 2, `SELECT count(*) FROM blade_menu WHERE id IN (?, ?) AND parent_id = ?`, menuVPNView, menuVPNEdit, menuSettingsFeat)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND is_deleted = 1`, menuVPNSettings)

		// 超管拥有全部 13 个新增节点且已清理 1324
		assertPGCount(t, db, 13, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id BETWEEN 1123598815738681500 AND 1123598815738681512`, roleAdmin)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE menu_id = ?`, menuVPNSettings)

		// blade_system_setting_doc 部分唯一索引存在且仅约束 is_deleted = 0 有效行，软删除后允许重建
		assertPGCount(t, db, 1, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND tablename = 'blade_system_setting_doc' AND indexname = 'uk_system_setting_doc_tenant_group'`)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_system_setting_doc (id, group_key, payload_json, lock_version, tenant_id, status, is_deleted)
			VALUES (990001, 'general', '{"siteName":"A"}'::jsonb, 1, '000000', 1, 0)
		`).Error)
		require.Error(t, db.Exec(`
			INSERT INTO blade_system_setting_doc (id, group_key, payload_json, lock_version, tenant_id, status, is_deleted)
			VALUES (990002, 'general', '{"siteName":"B"}'::jsonb, 1, '000000', 1, 0)
		`).Error, "同一租户同一设置组不得存在两条有效记录")
		require.NoError(t, db.Exec(`UPDATE blade_system_setting_doc SET is_deleted = 1 WHERE id = 990001`).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_system_setting_doc (id, group_key, payload_json, lock_version, tenant_id, status, is_deleted)
			VALUES (990003, 'general', '{"siteName":"C"}'::jsonb, 1, '000000', 1, 0)
		`).Error)

		// 重跑 000033 完全幂等
		var beforeRoleMenus, beforeParams int
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_role_menu`).Scan(&beforeRoleMenus).Error)
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_param`).Scan(&beforeParams).Error)
		require.NoError(t, db.Exec(migSQL000033).Error)
		assertPGCount(t, db, beforeRoleMenus, `SELECT count(*) FROM blade_role_menu`)
		assertPGCount(t, db, beforeParams, `SELECT count(*) FROM blade_param`)
	})

	t.Run("存量从000032升级_多租户参数与存量角色及顶栏兼容", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo32FS := buildMigrationFSUpTo(t, migrationsDir(), "000032")
		applied, applyErr := migration.NewRunner(db, upTo32FS).Up(ctx)
		require.NoError(t, applyErr)
		require.NotEmpty(t, applied)

		const (
			roleVPNOps int64 = 1123598816738675911
			roleMailOp int64 = 1123598816738675912
			topMenuID  int64 = 1123598818738675911
		)
		// 为租户 100001 写入启用态 account.registerUser = 'true'
		require.NoError(t, db.Exec(`
			INSERT INTO blade_param (id, tenant_id, param_name, param_key, param_value, remark, lock_version, status, is_deleted)
			VALUES (1123598819738699001, '100001', '是否开放自助注册', 'account.registerUser', 'true', '', 0, 1, 0)
		`).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_role (id, tenant_id, role_name, role_alias, sort, status, is_deleted) VALUES
				(?, '000000', 'VPN运营', 'vpn_ops', 20, 1, 0),
				(?, '000000', '邮件运维', 'mail_ops', 21, 1, 0)
		`, roleVPNOps, roleMailOp).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES
				(1123598817738840001, ?, ?),
				(1123598817738840002, ?, ?),
				(1123598817738840003, ?, ?)
		`, roleVPNOps, menuVPNSettings, roleVPNOps, menuVPNView, roleMailOp, menuMail).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu (id, tenant_id, code, name, source, path, sort, status, is_deleted)
			VALUES (?, '000000', 'sys_top', '系统分组', 'el-icon-Setting', '', 1, 1, 0)
		`, topMenuID).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id)
			VALUES (1123598818738840001, '000000', ?, ?)
		`, topMenuID, menuVPNSettings).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		// 多租户 100001 注册开关原值 'true' 正确迁移
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_param WHERE tenant_id = '100001' AND param_key = 'settings.auth.register.enabled' AND param_value = 'true' AND lock_version = 1 AND is_deleted = 0`)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_param WHERE tenant_id = '100001' AND param_key = 'account.registerUser' AND is_deleted = 0`)

		// VPN 运营角色自动补齐 1500 + 1510 并移除下线的 1324；邮件运维角色仅补齐 1500（不越权补齐 1510）
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleVPNOps, menuSystemSettings)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleVPNOps, menuSettingsFeat)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleVPNOps, menuVPNSettings)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleMailOp, menuSystemSettings)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleMailOp, menuSettingsFeat)

		// 顶栏已补绑 1500 与 1510，并清理 1324
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE top_menu_id = ? AND menu_id = ?`, topMenuID, menuSystemSettings)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE top_menu_id = ? AND menu_id = ?`, topMenuID, menuSettingsFeat)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_top_menu_setting WHERE top_menu_id = ? AND menu_id = ?`, topMenuID, menuVPNSettings)

		// 在已升级库上再次执行 000033 必须完全幂等
		var totalRoleMenusBefore, totalTopSettingsBefore, totalParamsBefore int
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_role_menu`).Scan(&totalRoleMenusBefore).Error)
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_top_menu_setting`).Scan(&totalTopSettingsBefore).Error)
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_param`).Scan(&totalParamsBefore).Error)
		require.NoError(t, db.Exec(migSQL000033).Error)
		assertPGCount(t, db, totalRoleMenusBefore, `SELECT count(*) FROM blade_role_menu`)
		assertPGCount(t, db, totalTopSettingsBefore, `SELECT count(*) FROM blade_top_menu_setting`)
		assertPGCount(t, db, totalParamsBefore, `SELECT count(*) FROM blade_param`)
	})

	t.Run("存量从000032升级_自定义VPN子项保护与已存在目标参数不覆盖", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo32FS := buildMigrationFSUpTo(t, migrationsDir(), "000032")
		_, applyErr := migration.NewRunner(db, upTo32FS).Up(ctx)
		require.NoError(t, applyErr)

		const (
			customVPNChild int64 = 1123598815738681991
			topMenuOldSys  int64 = 1123598818738675912
			menuSystemOld  int64 = 1123598815738675200
			menuResOld     int64 = 1123598815738675376
		)
		// 在原 /vpn/settings (1324) 下挂载自定义子节点，验证 000033 不会误下线 1324
		require.NoError(t, db.Exec(`
			INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted)
			VALUES (?, ?, 'vpnCustomExt', '自定义VPN扩展', '', '/vpn/custom-ext', 'views/vpn/custom', '', 9, 1, '', 1, 0)
		`, customVPNChild, menuVPNSettings).Error)
		// 租户 100002 同时存在已迁移的 settings.auth.register.enabled = 'false' 与旧 account.registerUser = 'true'，不得覆写已存在的目标键
		require.NoError(t, db.Exec(`
			INSERT INTO blade_param (id, tenant_id, param_name, param_key, param_value, remark, lock_version, status, is_deleted) VALUES
				(1123598819738699011, '100002', '允许访客自助注册', 'settings.auth.register.enabled', 'false', '', 3, 1, 0),
				(1123598819738699012, '100002', '历史注册开关', 'account.registerUser', 'true', '', 0, 1, 0)
		`).Error)
		// 顶栏绑定旧父目录 200（系统管理）与 376（资源管理）
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu (id, tenant_id, code, name, source, path, sort, status, is_deleted)
			VALUES (?, '000000', 'legacy_sys_top', '平台治理', 'el-icon-Setting', '', 2, 1, 0)
		`, topMenuOldSys).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id) VALUES
				(1123598818738840011, '000000', ?, ?),
				(1123598818738840012, '000000', ?, ?)
		`, topMenuOldSys, menuSystemOld, topMenuOldSys, menuResOld).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		// 1324 因存在自定义有效子节点保持 is_deleted = 0，1325/1326 仍迁至 1510
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND is_deleted = 0`, menuVPNSettings)
		assertPGCount(t, db, 2, `SELECT count(*) FROM blade_menu WHERE id IN (?, ?) AND parent_id = ?`, menuVPNView, menuVPNEdit, menuSettingsFeat)
		// 租户 100002 既有 settings.auth.register.enabled = 'false' (lock_version=3) 保持不变，旧键被软删
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_param WHERE tenant_id = '100002' AND param_key = 'settings.auth.register.enabled' AND param_value = 'false' AND lock_version = 3 AND is_deleted = 0`)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_param WHERE tenant_id = '100002' AND param_key = 'account.registerUser' AND is_deleted = 0`)
		// 顶栏旧目录 200/376 已幂等补绑 1500、1450、206、377
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE top_menu_id = ? AND menu_id = ?`, topMenuOldSys, menuSystemSettings)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE top_menu_id = ? AND menu_id = ?`, topMenuOldSys, menuMail)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE top_menu_id = ? AND menu_id = ?`, topMenuOldSys, menuParam)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE top_menu_id = ? AND menu_id = ?`, topMenuOldSys, menuOSS)
	})
}
