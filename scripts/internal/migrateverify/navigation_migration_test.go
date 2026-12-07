package migrateverify

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/migration"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

var forbiddenDropWordRe = regexp.MustCompile(`(?i)\bDROP\b`)

// TestNavigationMigration_000031_StaticAndRedlines 静态校验 000031 迁移脚本满足纯幂等 DML 约束、
// 不包含禁止 DDL/触发器/外键/CHECK 语法且不触碰商城表，并完整包含预期 ID 与幂等条件。
func TestNavigationMigration_000031_StaticAndRedlines(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(migrationsDir(), "000031_navigation_notice_and_workbench.up.sql"))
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
		"CHECK",
		"TRIGGER",
		"FUNCTION",
		"PROCEDURE",
		"GENERATED ALWAYS",
		"ALTER TABLE",
		"CREATE TABLE",
		"BLADE_COMMERCE_",
	} {
		require.NotContains(t, upperBody, forbidden, "000031 迁移不得包含禁止语法或触碰商城表: %s", forbidden)
	}
	require.False(t, forbiddenDropWordRe.MatchString(sqlBody), "000031 迁移不得包含 DROP 语句")
	require.NotContains(t, strings.ToUpper(content), "BLADE_COMMERCE_", "000031 迁移全文不得触碰商城表")

	for _, required := range []string{
		"1123598815738675100",
		"1123598815738675101",
		"1123598815738675200",
		"1123598815738675313",
		"1123598815738675329",
		"1123598815738675330",
		"1123598817738810000",
		"1123598817738820000",
		"1123598818738810000",
		"'notice:add'",
		"'notice:delete'",
		"parent_id = 1123598815738675200",
		"sort = 12",
		"parent_id <> 1123598815738675200 OR sort <> 12",
		"WHERE NOT EXISTS",
		"GREATEST(",
		"row_number() OVER",
		"blade_role_menu",
		"blade_top_menu_setting",
	} {
		require.Contains(t, sqlBody, required, "000031 迁移缺少必要逻辑或标识: %s", required)
	}
}

// TestNavigationMigration_000031_PostgreSQL 在真实 PostgreSQL（通过 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN 提供）中验证
// 空库初始化至 000031、从 000030 增量升级（含默认种子、自定义 /desk 子项保护、写权限补齐、纯读者清理、
// 顶部菜单改绑与重复执行幂等）以及公共架构红线。
func TestNavigationMigration_000031_PostgreSQL(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("BLADE_TEST_POSTGRES_DSN"))
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("BLADE_TEST_PG_DSN"))
	}
	if dsn == "" {
		t.Skip("需要具备创建隔离测试库权限的 BLADE_TEST_POSTGRES_DSN 或 BLADE_TEST_PG_DSN")
	}

	const (
		menuDesk       int64 = 1123598815738675100
		menuNotice     int64 = 1123598815738675101
		menuSystem     int64 = 1123598815738675200
		menuNoticeView int64 = 1123598815738675313
		menuNoticeAdd  int64 = 1123598815738675329
		menuNoticeDel  int64 = 1123598815738675330
		roleAdmin      int64 = 1123598816738675201
		roleUser       int64 = 1123598816738675202
	)

	migRaw000031, err := os.ReadFile(filepath.Join(migrationsDir(), "000031_navigation_notice_and_workbench.up.sql"))
	require.NoError(t, err)
	migSQL000031 := string(migRaw000031)

	t.Run("空库初始化至000031并满足红线", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		var notice struct {
			ParentID  int64  `gorm:"column:parent_id"`
			Sort      int    `gorm:"column:sort"`
			Path      string `gorm:"column:path"`
			Component string `gorm:"column:component"`
			Code      string `gorm:"column:code"`
			Name      string `gorm:"column:name"`
			IsDeleted int    `gorm:"column:is_deleted"`
		}
		require.NoError(t, db.Raw(`SELECT parent_id, sort, path, component, code, name, is_deleted FROM blade_menu WHERE id = ?`, menuNotice).Scan(&notice).Error)
		require.Equal(t, menuSystem, notice.ParentID)
		require.Equal(t, 12, notice.Sort)
		require.Equal(t, "/desk/notice", notice.Path)
		require.Equal(t, "views/desk/notice", notice.Component)
		require.Equal(t, "notice", notice.Code)
		require.Equal(t, "通知公告", notice.Name)
		require.Equal(t, 0, notice.IsDeleted)

		var deskDeleted int
		require.NoError(t, db.Raw(`SELECT is_deleted FROM blade_menu WHERE id = ?`, menuDesk).Scan(&deskDeleted).Error)
		require.Equal(t, 1, deskDeleted)

		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuSystem)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuNotice)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuDesk)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?, ?)`, roleUser, menuDesk, menuNotice, menuNoticeView)

		// 重跑 000031 幂等
		require.NoError(t, db.Exec(migSQL000031).Error)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuNotice)
	})

	t.Run("存量从000030升级_默认种子与写权限补齐及纯读者清理及顶栏改绑", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo30FS := buildMigrationFSUpTo(t, migrationsDir(), "000030")
		applied, applyErr := migration.NewRunner(db, upTo30FS).Up(ctx)
		require.NoError(t, applyErr)
		require.NotEmpty(t, applied)

		const (
			roleWriterByID     int64 = 1123598816738675901
			roleWriterByAction int64 = 1123598816738675902
			rolePureReader     int64 = 1123598816738675903
			customAddBtnID     int64 = 1123598815738675991
			topMenuID          int64 = 1123598818738675901
		)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_role (id, tenant_id, role_name, role_alias, sort, status, is_deleted) VALUES
				(?, '000000', '公告编辑者', 'notice_writer_id', 10, 1, 0),
				(?, '000000', '自定义公告按钮编辑者', 'notice_writer_action', 11, 1, 0),
				(?, '000000', '纯公告读者', 'notice_reader', 12, 1, 0)
		`, roleWriterByID, roleWriterByAction, rolePureReader).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted)
			VALUES (?, ?, 'custom_notice_add', '自定义公告新增', '', '', '', '', 4, 2, 'notice:add', 1, 0)
		`, customAddBtnID, menuNotice).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES
				(1123598817738800001, ?, ?),
				(1123598817738800002, ?, ?),
				(1123598817738800003, ?, ?),
				(1123598817738800004, ?, ?),
				(1123598817738800005, ?, ?)
		`,
			roleWriterByID, menuNoticeAdd,
			roleWriterByAction, customAddBtnID,
			rolePureReader, menuDesk,
			rolePureReader, menuNotice,
			rolePureReader, menuNoticeView,
		).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu (id, tenant_id, code, name, source, path, sort, status, is_deleted)
			VALUES (?, '000000', 'workbench_top', '工作台分组', 'el-icon-monitor', '', 1, 1, 0)
		`, topMenuID).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id)
			VALUES (1123598818738800001, '000000', ?, ?)
		`, topMenuID, menuDesk).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 12 AND is_deleted = 0`, menuNotice, menuSystem)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND is_deleted = 1`, menuDesk)

		// 两个写权限角色均补齐 200 与 101
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleWriterByID, menuSystem)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleWriterByID, menuNotice)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleWriterByAction, menuSystem)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleWriterByAction, menuNotice)

		// 纯读者及默认 user 角色均清理 100/101/313；管理角色保留 200/101/313 与写权限
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?, ?)`, rolePureReader, menuDesk, menuNotice, menuNoticeView)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?, ?)`, roleUser, menuDesk, menuNotice, menuNoticeView)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuSystem)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuNotice)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleAdmin, menuNoticeView)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleWriterByID, menuNoticeAdd)

		// 顶栏配置改绑至 101 并删除 100
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE tenant_id = '000000' AND top_menu_id = ? AND menu_id = ?`, topMenuID, menuNotice)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_top_menu_setting WHERE tenant_id = '000000' AND top_menu_id = ? AND menu_id = ?`, topMenuID, menuDesk)

		var totalRoleMenusBefore, totalTopSettingsBefore int
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_role_menu`).Scan(&totalRoleMenusBefore).Error)
		require.NoError(t, db.Raw(`SELECT count(*) FROM blade_top_menu_setting`).Scan(&totalTopSettingsBefore).Error)

		// 重跑 000031 验证完全幂等
		require.NoError(t, db.Exec(migSQL000031).Error)
		assertPGCount(t, db, totalRoleMenusBefore, `SELECT count(*) FROM blade_role_menu`)
		assertPGCount(t, db, totalTopSettingsBefore, `SELECT count(*) FROM blade_top_menu_setting`)
	})

	t.Run("存量从000030升级_自定义desk子菜单保护", func(t *testing.T) {
		db := openIsolatedPGDB(t, dsn)
		ctx := t.Context()

		upTo30FS := buildMigrationFSUpTo(t, migrationsDir(), "000030")
		_, applyErr := migration.NewRunner(db, upTo30FS).Up(ctx)
		require.NoError(t, applyErr)

		const (
			customDeskChildID int64 = 1123598815738675992
			roleCustomDesk    int64 = 1123598816738675904
			rolePureReader    int64 = 1123598816738675905
			topMenuID         int64 = 1123598818738675902
		)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_menu (id, parent_id, code, name, alias, path, component, icon, sort, category, action, status, is_deleted)
			VALUES (?, ?, 'deskCustom', '自定义工作台页面', '', '/desk/custom', 'views/desk/custom', 'el-icon-Grid', 2, 1, '', 1, 0)
		`, customDeskChildID, menuDesk).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_role (id, tenant_id, role_name, role_alias, sort, status, is_deleted) VALUES
				(?, '000000', '自定义工作台角色', 'custom_desk_role', 13, 1, 0),
				(?, '000000', '纯公告读者', 'pure_reader_2', 14, 1, 0)
		`, roleCustomDesk, rolePureReader).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_role_menu (id, role_id, menu_id) VALUES
				(1123598817738800011, ?, ?),
				(1123598817738800012, ?, ?),
				(1123598817738800013, ?, ?),
				(1123598817738800014, ?, ?),
				(1123598817738800015, ?, ?)
		`,
			roleCustomDesk, menuDesk,
			roleCustomDesk, customDeskChildID,
			rolePureReader, menuDesk,
			rolePureReader, menuNotice,
			rolePureReader, menuNoticeView,
		).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu (id, tenant_id, code, name, source, path, sort, status, is_deleted)
			VALUES (?, '000000', 'custom_desk_top', '工作台', 'el-icon-monitor', '', 1, 1, 0)
		`, topMenuID).Error)
		require.NoError(t, db.Exec(`
			INSERT INTO blade_top_menu_setting (id, tenant_id, top_menu_id, menu_id)
			VALUES (1123598818738800002, '000000', ?, ?)
		`, topMenuID, menuDesk).Error)

		require.NoError(t, ApplyAndVerifyPostgreSQL(ctx, db, migrationsDir()))
		require.NoError(t, VerifyPublicArchitectureRedlines(ctx, db))

		// /desk 目录因仍有自定义子菜单而保持有效，notice 正常迁入 /system
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND is_deleted = 0`, menuDesk)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_menu WHERE id = ? AND parent_id = ? AND sort = 12 AND is_deleted = 0`, menuNotice, menuSystem)

		// 持有自定义子菜单的角色保留 100，纯读者角色仍清理 100/101/313
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id = ?`, roleCustomDesk, menuDesk)
		assertPGCount(t, db, 0, `SELECT count(*) FROM blade_role_menu WHERE role_id = ? AND menu_id IN (?, ?, ?)`, rolePureReader, menuDesk, menuNotice, menuNoticeView)

		// 顶栏补齐 101 的同时保留 100（因 100 仍有效）
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE tenant_id = '000000' AND top_menu_id = ? AND menu_id = ?`, topMenuID, menuDesk)
		assertPGCount(t, db, 1, `SELECT count(*) FROM blade_top_menu_setting WHERE tenant_id = '000000' AND top_menu_id = ? AND menu_id = ?`, topMenuID, menuNotice)

		// 重跑 000031 幂等
		require.NoError(t, db.Exec(migSQL000031).Error)
		assertPGCount(t, db, 2, `SELECT count(*) FROM blade_top_menu_setting WHERE tenant_id = '000000' AND top_menu_id = ?`, topMenuID)
	})
}

func buildMigrationFSUpTo(t *testing.T, dir, maxVersion string) fstest.MapFS {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	fsys := make(fstest.MapFS)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		version, _, ok := strings.Cut(entry.Name(), "_")
		if !ok || version > maxVersion {
			continue
		}
		raw, readErr := os.ReadFile(filepath.Join(dir, entry.Name()))
		require.NoError(t, readErr)
		fsys[entry.Name()] = &fstest.MapFile{Data: raw}
	}
	return fsys
}

func openIsolatedPGDB(t *testing.T, dsn string) *gorm.DB {
	t.Helper()
	target, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, target.Scheme)

	admin, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: dsn, LogLevel: "silent"})
	require.NoError(t, err)
	adminPool, err := admin.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = adminPool.Close() })

	dbName := "blade_nav_mig_" + strings.ToLower(rand.Text())
	require.NoError(t, admin.Exec("CREATE DATABASE "+dbName+" TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'").Error)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = admin.WithContext(ctx).Exec("DROP DATABASE " + dbName).Error
	})

	target.Path, target.RawPath = "/"+dbName, ""
	q := target.Query()
	q.Del("dbname")
	q.Del("database")
	q.Set("TimeZone", "UTC")
	target.RawQuery = q.Encode()

	db, err := database.InitGorm(database.Config{Driver: database.DriverPostgres, DSN: target.String(), LogLevel: "silent"})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	return db
}

func assertPGCount(t *testing.T, db *gorm.DB, expected int, query string, args ...any) {
	t.Helper()
	var actual int
	require.NoError(t, db.Raw(query, args...).Scan(&actual).Error)
	require.Equal(t, expected, actual, query)
}
