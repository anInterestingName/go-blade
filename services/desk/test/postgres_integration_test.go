//go:build integration

// Package test 验证 PostgreSQL 版本化结构上的公告服务。
package test

import (
	"path/filepath"
	"testing"

	"github.com/go-blade/pkg/migration/testkit"
)

// TestPostgreSQLDeskNotices 验证公告、租户隔离及事务消息。
func TestPostgreSQLDeskNotices(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseNoticeWorkflow(t, testkit.PostgreSQLDatabase(t, dir))
}
