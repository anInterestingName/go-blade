//go:build integration

package database

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIntegrationOpenPGXPool 验证独立 PGX 连接池在真实 PostgreSQL 上的默认参数与查询连通性。
func TestIntegrationOpenPGXPool(t *testing.T) {
	dsn := os.Getenv("BLADE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BLADE_TEST_POSTGRES_DSN is required")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	pool, err := OpenPGXPool(ctx, Config{
		Driver:          DriverPostgres,
		DSN:             dsn,
		ConnMaxLifetime: 30 * time.Minute,
	}, WithPGXMaxConns(4), WithPGXMinConns(1))
	require.NoError(t, err)
	defer pool.Close()

	assert.Equal(t, int32(4), pool.Config().MaxConns)
	assert.Equal(t, int32(1), pool.Config().MinConns)
	assert.Equal(t, 30*time.Minute, pool.Config().MaxConnLifetime)
	assert.Equal(t, DefaultPGXPoolHealthCheckPeriod, pool.Config().HealthCheckPeriod)

	var one int
	require.NoError(t, pool.QueryRow(ctx, "SELECT 1").Scan(&one))
	assert.Equal(t, 1, one)
}
