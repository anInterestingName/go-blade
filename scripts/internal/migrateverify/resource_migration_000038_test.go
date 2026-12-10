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

// TestResourceMigration_000038_StaticAndRedlines 静态校验 000038 迁移脚本满足 AGENTS.md §3.5.5
// 架构红线（零外键、零业务 CHECK、零触发器、零生成列、零 DROP、不触碰商城表），
// 且完整声明 blade_oss/blade_attach 增量列、blade_attach_upload_session、部分索引与菜单授权号段。
func TestResourceMigration_000038_StaticAndRedlines(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(migrationsDir(), "000038_resource_presign_and_attach_crud.up.sql"))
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
		"BLADE_COMMERCE_",
	} {
		require.NotContains(t, upperBody, forbidden, "000038 迁移不得包含禁止语法或触碰商城表: %s", forbidden)
	}
	require.False(t, forbiddenCheckWordRe.MatchString(sqlBody), "000038 迁移不得包含 CHECK 约束")
	require.False(t, forbiddenDropWordRe.MatchString(sqlBody), "000038 迁移不得包含 DROP 语句")
	require.NotContains(t, strings.ToUpper(content), "BLADE_COMMERCE_", "000038 迁移全文不得触碰商城表")

	// 校验仅新建 blade_attach_upload_session 一张表
	var createdTables []string
	for _, match := range createTableRe.FindAllStringSubmatch(sqlBody, -1) {
		createdTables = append(createdTables, match[1])
	}
	require.Equal(t, []string{"blade_attach_upload_session"}, createdTables)

	// 校验新建的三条部分索引
	var createdIndexes []string
	for _, match := range createIndexRe.FindAllStringSubmatch(sqlBody, -1) {
		createdIndexes = append(createdIndexes, match[1])
	}
	require.Equal(t, []string{
		"idx_attach_tenant_status_id",
		"ux_attach_upload_session_key",
		"idx_attach_upload_session_pending",
	}, createdIndexes)

	for _, required := range []string{
		// blade_oss 增量列
		"ALTER TABLE blade_oss",
		"ADD COLUMN IF NOT EXISTS public_endpoint varchar(255) COLLATE \"C\" NOT NULL DEFAULT ''",
		"ADD COLUMN IF NOT EXISTS use_path_style smallint NOT NULL DEFAULT 1",
		"ADD COLUMN IF NOT EXISTS max_file_size bigint NOT NULL DEFAULT 0",
		// blade_attach 增量列与索引
		"ALTER TABLE blade_attach",
		"ADD COLUMN IF NOT EXISTS remark varchar(500) NOT NULL DEFAULT ''",
		"ON blade_attach (tenant_id, status, id DESC)",
		"WHERE is_deleted = 0",
		// blade_attach_upload_session 核心列与部分索引
		"object_key varchar(255) COLLATE \"C\" NOT NULL",
		"original_name varchar(255) NOT NULL",
		"declared_size bigint NOT NULL DEFAULT 0",
		"storage_config_id bigint NOT NULL DEFAULT 0",
		"storage_fingerprint varchar(64) COLLATE \"C\" NOT NULL DEFAULT ''",
		"attach_id bigint NOT NULL DEFAULT 0",
		"expires_at timestamp(3) without time zone NOT NULL",
		"completed_at timestamp(3) without time zone",
		"ON blade_attach_upload_session (tenant_id, object_key)",
		"ON blade_attach_upload_session (status, expires_at)",
		"WHERE status = 1 AND is_deleted = 0",
		// 菜单与管理员最小授权号段
		"1123598815738681520",
		"1123598815738681521",
		"1123598815738675378",
		"1123598815738675332",
		"1123598815738675200",
		"'attach:add'",
		"'attach:edit'",
		"1123598817738900000",
		"1123598816738675201",
		"ON CONFLICT (id) DO NOTHING",
		"WHERE NOT EXISTS",
	} {
		require.Contains(t, sqlBody, required, "000038 迁移缺少必要逻辑或标识: %s", required)
	}

	// 校验 down 脚本覆盖回滚目标
	downRaw, err := os.ReadFile(filepath.Join(migrationsDir(), "000038_resource_presign_and_attach_crud.down.sql"))
	require.NoError(t, err)
	downBody := string(downRaw)
	for _, rollbackTarget := range []string{
		"DROP INDEX IF EXISTS idx_attach_upload_session_pending",
		"DROP INDEX IF EXISTS ux_attach_upload_session_key",
		"DROP TABLE IF EXISTS blade_attach_upload_session",
		"DROP INDEX IF EXISTS idx_attach_tenant_status_id",
		"DROP COLUMN IF EXISTS remark",
		"DROP COLUMN IF EXISTS max_file_size",
		"DROP COLUMN IF EXISTS use_path_style",
		"DROP COLUMN IF EXISTS public_endpoint",
		"1123598815738681520",
		"1123598815738681521",
		"1123598815738675332",
		"1123598815738675200",
	} {
		require.Contains(t, downBody, rollbackTarget, "000038 down 迁移缺少回滚语句: %s", rollbackTarget)
	}
}

// TestResourceMigration_000038_PostgreSQL 在真实 PostgreSQL 18 环境中验证：
// 1) 从零空库初始化至 000038、部分唯一索引软删复用与架构红线；
// 2) 从 000037 存量增量升级至 000038、历史行默认值、菜单与管理员最小授权、幂等重跑及 .down.sql 回滚再升级。
func TestResourceMigration_000038_PostgreSQL(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	const (
		menuAttachRoot   int64 = 1123598815738675378
		menuAttachAdd    int64 = 1123598815738681520
		menuAttachEdit   int64 = 1123598815738681521
		menuAttachDelete int64 = 1123598815738675332
		roleAdmin        int64 = 1123598816738675201
		roleUser         int64 = 1123598816738675202
	)

	migRaw000038, err := os.ReadFile(filepath.Join(migrationsDir(), "000038_resource_presign_and_attach_crud.up.sql"))
	require.NoError(t, err)
	migSQL000038 := string(migRaw000038)

	downRaw000038, err := os.ReadFile(filepath.Join(migrationsDir(), "000038_resource_presign_and_attach_crud.down.sql"))
	require.NoError(t, err)
	downSQL000038 := string(downRaw000038)

	t.Run("空库从零初始化至000038与部分唯一索引及红线", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyCoreTablesExist(ctx, db))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		// 校验新增索引与列存在
		assertPGCount(t, db, 1, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND tablename = 'blade_attach' AND indexname = 'idx_attach_tenant_status_id'`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND tablename = 'blade_attach_upload_session' AND indexname = 'ux_attach_upload_session_key'`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND tablename = 'blade_attach_upload_session' AND indexname = 'idx_attach_upload_session_pending'`)
		assertPGCount(t, db, 3, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_oss' AND column_name IN ('public_endpoint', 'use_path_style', 'max_file_size')`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_attach' AND column_name = 'remark'`)

		// 校验 ux_attach_upload_session_key 部分唯一索引：有效记录冲突拒绝，软删后允许重建
		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_attach_upload_session
				(id, object_key, original_name, declared_size, expires_at, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(980001, '000000/20261210/key1.png', 'key1.png', 128, ?, '000000', ?, ?, 1, 0)
		`, now.Add(time.Hour), now, now).Error)
		require.Error(t, db.Exec(`
			INSERT INTO blade_attach_upload_session
				(id, object_key, original_name, declared_size, expires_at, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(980002, '000000/20261210/key1.png', 'key1.png', 128, ?, '000000', ?, ?, 1, 0)
		`, now.Add(time.Hour), now, now).Error, "同一租户同一 object_key 不得存在两条未删除会话")
		require.NoError(t, db.Exec(`UPDATE blade_attach_upload_session SET is_deleted = 1 WHERE id = 980001`).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_attach_upload_session
				(id, object_key, original_name, declared_size, expires_at, tenant_id, create_time, update_time, status, is_deleted)
			VALUES
				(980003, '000000/20261210/key1.png', 'key1.png', 128, ?, '000000', ?, ?, 1, 0)
		`, now.Add(time.Hour), now, now).Error)

		// 菜单与管理员最小授权校验
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND action = 'attach:add' AND is_deleted = 0`, menuAttachAdd, menuAttachRoot)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND action = 'attach:edit' AND is_deleted = 0`, menuAttachEdit, menuAttachRoot)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 4 AND is_deleted = 0`, menuAttachDelete, menuAttachRoot)
		assertPGCount(t, db, 2, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?)`, roleAdmin, menuAttachAdd, menuAttachEdit)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?)`, roleUser, menuAttachAdd, menuAttachEdit)
	})

	t.Run("从000037增量升级至000038_历史行兼容幂等及回滚再升级", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo37FS := buildMigrationFSUpTo(t, migrationsDir(), "000037")
		applied, applyErr := migration.NewRunner(db, upTo37FS).Up(ctx)
		require.NoError(t, applyErr)
		require.NotEmpty(t, applied)

		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_oss (id, tenant_id, category, oss_code, endpoint, bucket_name, region, status, is_deleted, create_time, update_time)
			VALUES (981001, '000000', 'minio', 'legacy-minio', 'http://127.0.0.1:9000', 'blade', 'us-east-1', 2, 0, ?, ?)
		`, now, now).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_attach (id, tenant_id, name, original_name, extension, attach_size, content_type, status, is_deleted, create_time, update_time)
			VALUES (981002, '000000', '000000/legacy/a.png', 'a.png', 'png', 256, 'image/png', 1, 0, ?, ?)
		`, now, now).Error)

		var commerceColsBefore int64
		require.NoError(t, db.Raw(`SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name LIKE 'blade_commerce_%'`).Scan(&commerceColsBefore).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		// 历史记录获得安全默认值，且商城表列结构未受影响
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_oss WHERE id = 981001 AND public_endpoint = '' AND use_path_style = 1 AND max_file_size = 0`)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_attach WHERE id = 981002 AND remark = ''`)
		assertPGCount(t, db, int(commerceColsBefore), `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name LIKE 'blade_commerce_%'`)

		// 菜单号段与 attach:delete 收口校验
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND action = 'attach:add' AND is_deleted = 0`, menuAttachAdd, menuAttachRoot)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND action = 'attach:edit' AND is_deleted = 0`, menuAttachEdit, menuAttachRoot)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 4 AND is_deleted = 0`, menuAttachDelete, menuAttachRoot)

		// 管理员获授 1520/1521，普通用户不自动扩权
		assertPGCount(t, db, 2, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?)`, roleAdmin, menuAttachAdd, menuAttachEdit)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?)`, roleUser, menuAttachAdd, menuAttachEdit)

		// 幂等重跑 000038
		var beforeRoleMenus int
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_role_menu`).Scan(&beforeRoleMenus).Error)
		require.NoError(t, db.Exec(migSQL000038).Error)
		assertPGCount(t, db, beforeRoleMenus, `SELECT count(*) FROM blade_role_menu`)

		// 回滚后验证清理干净（含 attach:delete 还原原 parent_id=1123598815738675200, sort=9），再重新升级并验证红线
		require.NoError(t, db.Exec(downSQL000038).Error)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_menu WHERE id IN (?, ?)`, menuAttachAdd, menuAttachEdit)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 9 AND is_deleted = 0`, menuAttachDelete, int64(1123598815738675200))
		assertPGCount(t, db, 0, `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'blade_attach_upload_session'`)
		assertPGCount(t, db, 0, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_oss' AND column_name IN ('public_endpoint', 'use_path_style', 'max_file_size')`)
		assertPGCount(t, db, 0, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_attach' AND column_name = 'remark'`)

		require.NoError(t, db.Exec(migSQL000038).Error)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 4 AND is_deleted = 0`, menuAttachDelete, menuAttachRoot)
		require.NoError(t, VerifyCoreTablesExist(ctx, db))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))
	})
}
