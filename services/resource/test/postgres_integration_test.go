//go:build integration

// Package test 验证 PostgreSQL 上的附件与存储配置流程。
package test

import (
	"path/filepath"
	"testing"

	"github.com/go-blade/pkg/migration/testkit"
)

// TestPostgreSQLResourceWorkflow 验证真实 gRPC 访问、租户隔离和逻辑删除。
func TestPostgreSQLResourceWorkflow(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseResourceWorkflow(t, testkit.PostgreSQLDatabase(t, dir))
}
