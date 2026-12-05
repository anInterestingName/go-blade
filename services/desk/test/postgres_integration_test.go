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

// TestPostgreSQLDeskInbox 验证 PostgreSQL 真实约束下的定向收件箱、订阅偏好、幂等插入、批量消红点与 Outbox 事务一致。
func TestPostgreSQLDeskInbox(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseInboxWorkflow(t, testkit.PostgreSQLDatabase(t, dir))
}
