//go:build integration

// Package test 验证 PostgreSQL 上的标签分类、关联和租户权限。
package test

import (
	"path/filepath"
	"testing"

	"github.com/go-blade/pkg/migration/testkit"
)

// TestPostgreSQLSystemTags 覆盖真实数据库的标签树和分类约束。
func TestPostgreSQLSystemTags(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	t.Run("分类和树查询", func(t *testing.T) {
		exerciseTagTreeWorkflow(t, testkit.PostgreSQLDatabase(t, dir))
	})
	t.Run("深度和父节点限制", func(t *testing.T) {
		exerciseTagTreeConstraints(t, testkit.PostgreSQLDatabase(t, dir))
	})
}
