//go:build integration

// Package server 验证 PostgreSQL 上的数据字典双语迁移及读写。
package server

import (
	"os"
	"path/filepath"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestIntegrationDictTranslationCache 验证真实 PostgreSQL 精确匹配和 Redis 多副本失效。
func TestIntegrationDictTranslationCache(t *testing.T) {
	redisAddr := os.Getenv("BLADE_TEST_REDIS_ADDR")
	if redisAddr == "" {
		t.Skip("需要 BLADE_TEST_REDIS_ADDR")
	}
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, dir)
	verifyDictGroupCache(t, db, redisAddr)
	verifyDictSlowBackfill(t, redisAddr)
}

// TestIntegrationDictBilingualMigration 对比空库与存量升级，并验证中英文独立写入。
func TestIntegrationDictBilingualMigration(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	prior := t.TempDir()
	for _, name := range []string{"000001_base_schema.up.sql", "000002_reference_seed.up.sql"} {
		content, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(prior, name), content, 0600))
	}
	fresh := testkit.PostgreSQLDatabase(t, dir)
	upgraded := testkit.PostgreSQLDatabase(t, prior)
	// 历史自定义记录可与内置字典使用同一个编码及键值。
	require.NoError(t, upgraded.Exec("INSERT INTO blade_dict (id, code, dict_key, dict_value) VALUES (90001, 'notice', '1', '自定义')").Error)
	_, err := migration.NewRunner(upgraded, os.DirFS(dir)).Up(t.Context())
	require.NoError(t, err)

	const columnSQL = "SELECT data_type, character_maximum_length, is_nullable, column_default, collation_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'blade_dict' AND column_name = 'dict_value_en'"
	for _, db := range []*gorm.DB{fresh, upgraded} {
		var typ, nullable, defaultValue, collation string
		var width int
		require.NoError(t, db.Raw(columnSQL).Row().Scan(&typ, &width, &nullable, &defaultValue, &collation))
		require.Equal(t, "character varying", typ)
		require.Equal(t, 255, width)
		require.Equal(t, "NO", nullable)
		require.Equal(t, "''::character varying", defaultValue)
		require.Equal(t, "blade_ci_ai", collation)
	}

	type label struct {
		ID          int64
		DictValue   string
		DictValueEn string
	}
	var expected, actual []label
	readSeeds := "SELECT id, dict_value, dict_value_en FROM blade_dict WHERE id BETWEEN 1123598814738675100 AND 1123598814738675604 ORDER BY id"
	require.NoError(t, fresh.Raw(readSeeds).Scan(&expected).Error)
	require.NoError(t, upgraded.Raw(readSeeds).Scan(&actual).Error)
	require.Len(t, actual, 27)
	require.Equal(t, expected, actual)
	for _, row := range actual {
		require.NotEmpty(t, row.DictValueEn)
	}

	var custom model.Dict
	require.NoError(t, upgraded.First(&custom, 90001).Error)
	require.Equal(t, "自定义", custom.DictValue)
	require.Empty(t, custom.DictValueEn)

	server := NewSystemServer(&svc.ServiceContext{DB: upgraded})
	ctx := i18n.WithLocale(t.Context(), i18n.LocaleEN)
	english := " Custom Notice "
	saved, err := server.SaveDict(ctx, &systemv1.SaveDictRequest{Code: "custom_notice", DictValue: "测试通知", DictValueEn: &english})
	require.NoError(t, err)
	records, err := server.ListDicts(ctx, &systemv1.ListDictsRequest{DictValue: "custom notice"})
	require.NoError(t, err)
	require.Len(t, records.GetRecords(), 1)
	require.Equal(t, "测试通知", records.GetRecords()[0].GetDictValue())
	require.Equal(t, "Custom Notice", records.GetRecords()[0].GetDictValueEn())

	update := &systemv1.SaveDictRequest{Id: saved.Id, Code: "custom_notice", DictValue: "更新后的通知"}
	_, err = server.SaveDict(ctx, update)
	require.NoError(t, err)
	var persisted model.Dict
	require.NoError(t, upgraded.First(&persisted, saved.Id).Error)
	require.Equal(t, "Custom Notice", persisted.DictValueEn)
	empty := ""
	update.DictValueEn = &empty
	_, err = server.SaveDict(ctx, update)
	require.NoError(t, err)
	require.NoError(t, upgraded.First(&persisted, saved.Id).Error)
	require.Equal(t, "更新后的通知", persisted.DictValue)
	require.Empty(t, persisted.DictValueEn)
}
