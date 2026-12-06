package database

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildPGXPoolConfig_DefaultsAndOptions(t *testing.T) {
	const sampleDSN = "postgres://demo_user:super_secret_pwd@127.0.0.1:5433/blade_demo?sslmode=disable"

	poolCfg, err := buildPGXPoolConfig(Config{
		Driver: DriverPostgres,
		DSN:    sampleDSN,
	})
	require.NoError(t, err)
	assert.Equal(t, DefaultPGXPoolMaxConns, poolCfg.MaxConns)
	assert.Equal(t, DefaultPGXPoolMinConns, poolCfg.MinConns)
	assert.Equal(t, time.Hour, poolCfg.MaxConnLifetime)
	assert.Equal(t, DefaultPGXPoolHealthCheckPeriod, poolCfg.HealthCheckPeriod)

	customCfg, err := buildPGXPoolConfig(
		Config{
			Driver:          DriverPostgres,
			DSN:             sampleDSN,
			ConnMaxLifetime: 20 * time.Minute,
		},
		WithPGXMaxConns(4),
		WithPGXMinConns(6), // 大于 MaxConns 时应被钳制为 MaxConns
		WithPGXMaxConnIdleTime(5*time.Minute),
		WithPGXHealthCheckPeriod(45*time.Second),
	)
	require.NoError(t, err)
	assert.Equal(t, int32(4), customCfg.MaxConns)
	assert.Equal(t, int32(4), customCfg.MinConns)
	assert.Equal(t, 20*time.Minute, customCfg.MaxConnLifetime)
	assert.Equal(t, 5*time.Minute, customCfg.MaxConnIdleTime)
	assert.Equal(t, 45*time.Second, customCfg.HealthCheckPeriod)

	overrideLifetimeCfg, err := buildPGXPoolConfig(
		Config{
			Driver:          DriverPostgres,
			DSN:             sampleDSN,
			ConnMaxLifetime: 20 * time.Minute,
		},
		WithPGXMinConns(0),
		WithPGXMaxConnLifetime(15*time.Minute),
	)
	require.NoError(t, err)
	assert.Equal(t, int32(0), overrideLifetimeCfg.MinConns)
	assert.Equal(t, 15*time.Minute, overrideLifetimeCfg.MaxConnLifetime)
}

func TestOpenPGXPool_SanitizesErrorsAndRejectsInvalidConfig(t *testing.T) {
	const secretUser = "pg_secret_user_987"
	const secretPass = "pg_secret_pass_xyz987"
	const secretHost = "127.0.0.1:1"

	cases := []struct {
		name string
		cfg  Config
	}{
		{
			name: "unsupported driver",
			cfg: Config{
				Driver: "mysql",
				DSN:    "postgres://" + secretUser + ":" + secretPass + "@" + secretHost + "/blade_demo",
			},
		},
		{
			name: "empty dsn",
			cfg: Config{
				Driver: DriverPostgres,
				DSN:    "   ",
			},
		},
		{
			name: "malformed dsn with credentials",
			cfg: Config{
				Driver: DriverPostgres,
				DSN:    "postgres://" + secretUser + ":" + secretPass + "@[invalid-host]/",
			},
		},
		{
			name: "unreachable host with credentials",
			cfg: Config{
				Driver: DriverPostgres,
				DSN:    "postgres://" + secretUser + ":" + secretPass + "@" + secretHost + "/blade_demo?sslmode=disable&connect_timeout=1",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			pool, err := OpenPGXPool(ctx, tc.cfg)
			require.Nil(t, pool)
			require.Error(t, err)
			msg := err.Error()
			assert.NotContains(t, msg, secretUser, "错误信息严禁包含数据库用户名")
			assert.NotContains(t, msg, secretPass, "错误信息严禁包含数据库密码")
			assert.NotContains(t, msg, secretHost, "错误信息严禁包含数据库主机端口")
			assert.NotContains(t, msg, "postgres://", "错误信息严禁包含原始 DSN")
		})
	}
}
