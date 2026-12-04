//go:build integration

// Package schema 验证 PostgreSQL 资料归属的默认值和数据库约束。
package schema

import (
	"path/filepath"
	"testing"

	"github.com/go-blade/pkg/migration/testkit"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLResourceCommercePrivateMigration 验证资料历史默认值和私有资料约束。
func TestPostgreSQLResourceCommercePrivateMigration(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	db := testkit.PostgreSQLDatabase(t, dir)
	require.NoError(t, db.Exec("INSERT INTO blade_attach(id,tenant_id,name,original_name) VALUES (1,'shop','synthetic-key','synthetic.txt')").Error)

	var purpose, version, hash string
	err := db.Raw("SELECT purpose,resource_version,rtrim(content_sha256) FROM blade_attach WHERE id=1").Row().Scan(&purpose, &version, &hash)
	require.NoError(t, err)
	require.Equal(t, "general", purpose)
	require.Empty(t, version)
	require.Empty(t, hash)
	require.Error(t, db.Exec("UPDATE blade_attach SET purpose='commerce_private' WHERE id=1").Error)
	require.True(t, db.Migrator().HasIndex("blade_attach", "ix_attach_purpose"))
	require.True(t, db.Migrator().HasIndex("blade_attach", "idx_attach_storage_config"))
}
