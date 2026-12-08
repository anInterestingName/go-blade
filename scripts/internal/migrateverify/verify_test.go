package migrateverify

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/go-blade/pkg/job"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type fakeDialector struct {
	gorm.Dialector
	name string
}

func (f fakeDialector) Name() string { return f.name }

var (
	createTableRe = regexp.MustCompile(`(?im)^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z0-9_]+)\s*\(`)
	createIndexRe = regexp.MustCompile(`(?im)^\s*CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z0-9_]+)\s+ON\s+`)
)

func migrationsDir() string {
	return filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
}

// TestCoreTableInventory_MatchesPostgreSQLMigrations 确保各服务表清单完整覆盖迁移目录中声明的全部业务表。
func TestCoreTableInventory_MatchesPostgreSQLMigrations(t *testing.T) {
	for _, svc := range []string{"system", "auth", "desk", "resource", "ai", "vpn", "commerce"} {
		require.NotEmpty(t, ServiceTables[svc], "service %s table inventory must not be empty", svc)
	}

	entries, err := os.ReadDir(migrationsDir())
	require.NoError(t, err)

	sqlTables := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		raw, readErr := os.ReadFile(filepath.Join(migrationsDir(), entry.Name()))
		require.NoError(t, readErr)
		for _, match := range createTableRe.FindAllStringSubmatch(string(raw), -1) {
			sqlTables[match[1]] = struct{}{}
		}
	}
	require.NotEmpty(t, sqlTables)

	var expectedFromSQL []string
	for name := range sqlTables {
		expectedFromSQL = append(expectedFromSQL, name)
	}
	sort.Strings(expectedFromSQL)

	actual := AllCoreTables()
	require.True(t, slices.Equal(expectedFromSQL, actual),
		"ServiceTables mismatch vs PostgreSQL migrations:\nSQL only: %v\nInventory only: %v",
		diffSlices(expectedFromSQL, actual), diffSlices(actual, expectedFromSQL))
}

func diffSlices(a, b []string) []string {
	setB := make(map[string]struct{}, len(b))
	for _, item := range b {
		setB[item] = struct{}{}
	}
	var diff []string
	for _, item := range a {
		if _, ok := setB[item]; !ok {
			diff = append(diff, item)
		}
	}
	return diff
}

// TestBaselineChecksums_MatchRepositoryFiles 验证 000001 与 000002 基线校验和与仓库 SQL 完全一致。
func TestBaselineChecksums_MatchRepositoryFiles(t *testing.T) {
	files := map[string]string{
		"000001": "000001_base_schema.up.sql",
		"000002": "000002_reference_seed.up.sql",
	}
	for version, filename := range files {
		raw, err := os.ReadFile(filepath.Join(migrationsDir(), filename))
		require.NoError(t, err)
		got := fmt.Sprintf("%x", sha256.Sum256(raw))
		require.Equal(t, BaselineChecksums[version], got, "baseline %s checksum mismatch", filename)
	}
}

// TestApplyAndVerifyPostgreSQL_RejectsNilOrNonPostgres 验证非 PostgreSQL 连接或 nil 会话 Fail-Closed 拒绝。
func TestApplyAndVerifyPostgreSQL_RejectsNilOrNonPostgres(t *testing.T) {
	require.ErrorContains(t, ApplyAndVerifyPostgreSQL(context.Background(), nil, migrationsDir()), "PostgreSQL")
	require.ErrorContains(t, VerifyCoreTablesExist(context.Background(), nil), "PostgreSQL")
	require.ErrorContains(t, VerifyLogIndexesExist(context.Background(), nil), "PostgreSQL")

	nonPG := &gorm.DB{Config: &gorm.Config{Dialector: fakeDialector{name: "sqlite"}}}
	require.ErrorContains(t, ApplyAndVerifyPostgreSQL(context.Background(), nonPG, migrationsDir()), "PostgreSQL")
	require.ErrorContains(t, VerifyCoreTablesExist(context.Background(), nonPG), "PostgreSQL")
	require.ErrorContains(t, VerifyLogIndexesExist(context.Background(), nonPG), "PostgreSQL")
	require.ErrorContains(t, VerifyRiverSchemasExist(context.Background(), nil), "PostgreSQL")
	require.ErrorContains(t, VerifyRiverSchemasExist(context.Background(), nonPG), "PostgreSQL")
	require.ErrorContains(t, VerifyPublicArchitectureRedlines(context.Background(), nil), "PostgreSQL")
	require.ErrorContains(t, VerifyPublicArchitectureRedlines(context.Background(), nonPG), "PostgreSQL")
	require.ErrorContains(t, ApplyAndVerifyRiverSchemas(context.Background(), nonPG, nil), "PostgreSQL")

	pgStub := &gorm.DB{Config: &gorm.Config{Dialector: fakeDialector{name: "postgres"}}}
	require.ErrorIs(t, VerifyRiverSchemasExist(context.Background(), pgStub, "public"), job.ErrInvalidRiverSchema)
	require.ErrorIs(t, VerifyRiverSchemasExist(context.Background(), pgStub, "river;drop"), job.ErrInvalidRiverSchema)
	require.ErrorContains(t, ApplyAndVerifyRiverSchemas(context.Background(), pgStub, nil), "pgx pool")
}

// TestLogSystemHardeningMigration_000030_IndexesAndRedlines 验证 000030 增量迁移仅创建预期 4 条日志索引，
// 满足 AGENTS.md §3.5.5 零外键/CHECK/触发器/生成列及不触碰商城表红线，且全部 RequiredLogIndexes 均在迁移脚本中声明。
func TestLogSystemHardeningMigration_000030_IndexesAndRedlines(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(migrationsDir(), "000030_log_system_hardening.up.sql"))
	require.NoError(t, err)
	content := string(raw)

	// 去除注释行后校验语句内容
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
		"DROP ",
		"BLADE_COMMERCE_",
	} {
		require.NotContains(t, upperBody, forbidden, "000030 迁移不得包含禁止语法或触碰商城表: %s", forbidden)
	}

	var createdIn000030 []string
	for _, match := range createIndexRe.FindAllStringSubmatch(sqlBody, -1) {
		createdIn000030 = append(createdIn000030, match[1])
	}
	require.ElementsMatch(t, []string{
		"idx_log_usual_create_time_id",
		"idx_log_api_tenant_id_desc",
		"idx_log_error_tenant_id_desc",
		"idx_log_usual_tenant_time_id_desc",
	}, createdIn000030)

	// 确认 RequiredLogIndexes 全部在迁移目录的 .up.sql 中声明
	entries, err := os.ReadDir(migrationsDir())
	require.NoError(t, err)
	allIndexes := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}
		data, readErr := os.ReadFile(filepath.Join(migrationsDir(), entry.Name()))
		require.NoError(t, readErr)
		for _, match := range createIndexRe.FindAllStringSubmatch(string(data), -1) {
			allIndexes[match[1]] = struct{}{}
		}
	}
	for _, idx := range RequiredLogIndexes {
		_, ok := allIndexes[idx]
		require.True(t, ok, "RequiredLogIndexes 中的索引 %s 未在迁移脚本中声明", idx)
	}
}

// TestBrowserSessionGraceWindowMigration_000032_Redlines 验证 000032 迁移仅向 blade_auth_browser_session
// 添加 prev_credential_digest 与 grace_until 两列，满足 AGENTS.md §3.5.5 零禁止 DDL 红线。
func TestBrowserSessionGraceWindowMigration_000032_Redlines(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(migrationsDir(), "000032_browser_session_grace_window.up.sql"))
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
		"DROP ",
		"BLADE_COMMERCE_",
	} {
		require.NotContains(t, upperBody, forbidden, "000032 迁移不得包含禁止语法或触碰商城表: %s", forbidden)
	}

	alterTableRe := regexp.MustCompile(`(?i)\bALTER\s+TABLE\s+([a-z0-9_]+)`)
	matches := alterTableRe.FindAllStringSubmatch(sqlBody, -1)
	require.Len(t, matches, 1, "000032 迁移应只修改一张表")
	require.Equal(t, "blade_auth_browser_session", strings.ToLower(matches[0][1]))
	require.NotContains(t, upperBody, "CREATE TABLE")
	require.Contains(t, sqlBody, "prev_credential_digest")
	require.Contains(t, sqlBody, "grace_until")
}
