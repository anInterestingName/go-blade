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

var createTableRe = regexp.MustCompile(`(?im)^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z0-9_]+)\s*\(`)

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

	nonPG := &gorm.DB{Config: &gorm.Config{Dialector: fakeDialector{name: "sqlite"}}}
	require.ErrorContains(t, ApplyAndVerifyPostgreSQL(context.Background(), nonPG, migrationsDir()), "PostgreSQL")
	require.ErrorContains(t, VerifyCoreTablesExist(context.Background(), nonPG), "PostgreSQL")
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
