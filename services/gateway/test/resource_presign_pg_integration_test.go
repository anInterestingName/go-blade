//go:build integration

package test

import (
	"path/filepath"
	"testing"

	"github.com/go-blade/pkg/migration/testkit"
)

// TestGateway_ResourcePresign_PostgresIntegration 在真实 PostgreSQL 18 + Mock S3 上验证
// Gateway -> Resource 预签名直传、补偿删除、Abort、改名与预签名下载、停用 48507 与 commerce_private 隔离全链路。
func TestGateway_ResourcePresign_PostgresIntegration(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	exerciseResourcePresignGatewayE2E(t, testkit.PostgreSQLDatabase(t, dir))
}
