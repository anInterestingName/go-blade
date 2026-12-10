package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
)

// TestConfig_LoadAllEnvironmentYAMLs 验证嵌入式 BaseServiceConfig/RPCServiceConfig 能无损反序列化全套环境 YAML。
func TestConfig_LoadAllEnvironmentYAMLs(t *testing.T) {
	t.Setenv(pkgconfig.EnvDatabaseDSN, "postgres://blade:secret@127.0.0.1:5432/blade?sslmode=disable")
	t.Setenv(pkgconfig.EnvJWTAccessSecret, "test-jwt-access-secret-at-least-32bytes")
	t.Setenv("AUTH_CLIENT_SECRET_KEY", "test-auth-client-secret-at-least-32b")
	root := filepath.Join("..", "..", "..", "..", "deploy", "nacos")
	for _, tc := range []struct {
		env, profile, bootstrap string
	}{
		{"compose", "dev", "bootstrap-dev.yaml"},
		{"dev", "dev", "bootstrap-dev.yaml"},
		{"prod", "prod", "bootstrap-prod.yaml"},
	} {
		t.Run(tc.env, func(t *testing.T) {
			commonRaw, err := os.ReadFile(filepath.Join(root, tc.env, "blade-common-"+tc.profile+".yaml"))
			require.NoError(t, err)
			svcRaw, err := os.ReadFile(filepath.Join(root, tc.env, "auth-api-"+tc.profile+".yaml"))
			require.NoError(t, err)
			client := pkgconfig.NewMemoryNacosClient(map[string]string{
				"DEFAULT_GROUP:blade-common-" + tc.profile + ".yaml": string(commonRaw),
				"DEFAULT_GROUP:auth-api-" + tc.profile + ".yaml":     string(svcRaw),
			})
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "auth", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "auth-api", cfg.Name)
			require.Equal(t, "0.0.0.0:9001", cfg.RpcServer.ListenOn)
			require.Equal(t, "nacos:///service-system", cfg.Upstreams.System.Target)
			require.NotEmpty(t, cfg.Auth.AccessSecret)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
			require.Equal(t, "river_auth", cfg.River.EffectiveSchema())
			require.Equal(t, int32(8), cfg.River.MaxConns)
			require.Equal(t, int32(1), cfg.River.MinConns)
			require.Equal(t, 4, cfg.River.EffectiveMaxWorkers())
			require.NotNil(t, cfg.Auth.EmailFlowCleanup.Enabled)
			require.True(t, cfg.Auth.EmailFlowCleanup.IsEnabled())
			require.Equal(t, time.Hour, cfg.Auth.EmailFlowCleanup.Interval())
			require.Equal(t, 500, cfg.Auth.EmailFlowCleanup.EffectiveBatchSize())
			require.Equal(t, 20, cfg.Auth.EmailFlowCleanup.EffectiveMaxBatches())
			require.Equal(t, time.Hour, cfg.Auth.EmailFlowCleanup.GracePeriod())
			require.NotNil(t, cfg.Auth.BrowserSessionGraceSeconds)
			require.EqualValues(t, 30, *cfg.Auth.BrowserSessionGraceSeconds)
			require.EqualValues(t, 30, cfg.Auth.EffectiveBrowserSessionGraceSeconds())
		})
	}

	t.Run("local_etc_auth_yaml", func(t *testing.T) {
		var localCfg Config
		require.NoError(t, conf.Load(filepath.Join("..", "..", "etc", "auth.yaml"), &localCfg))
		require.Equal(t, "auth-api", localCfg.Name)
		require.Equal(t, "river_auth", localCfg.River.EffectiveSchema())
		require.Equal(t, int32(8), localCfg.River.MaxConns)
		require.Equal(t, int32(1), localCfg.River.MinConns)
		require.Equal(t, 4, localCfg.River.EffectiveMaxWorkers())
		require.NotNil(t, localCfg.Auth.EmailFlowCleanup.Enabled)
		require.True(t, localCfg.Auth.EmailFlowCleanup.IsEnabled())
		require.Equal(t, time.Hour, localCfg.Auth.EmailFlowCleanup.Interval())
		require.Equal(t, time.Hour, localCfg.Auth.EmailFlowCleanup.GracePeriod())
		require.NotNil(t, localCfg.Auth.BrowserSessionGraceSeconds)
		require.EqualValues(t, 30, *localCfg.Auth.BrowserSessionGraceSeconds)
		require.EqualValues(t, 30, localCfg.Auth.EffectiveBrowserSessionGraceSeconds())
	})
}

// TestAuthConfig_EffectiveBrowserSessionGraceSeconds 验证浏览器会话旧凭据宽限秒数的默认值、禁用与上限收敛。
func TestAuthConfig_EffectiveBrowserSessionGraceSeconds(t *testing.T) {
	int64Ptr := func(v int64) *int64 { return &v }

	require.EqualValues(t, 30, (AuthConfig{}).EffectiveBrowserSessionGraceSeconds())
	require.EqualValues(t, 0, (AuthConfig{BrowserSessionGraceSeconds: int64Ptr(0)}).EffectiveBrowserSessionGraceSeconds())
	require.EqualValues(t, 0, (AuthConfig{BrowserSessionGraceSeconds: int64Ptr(-5)}).EffectiveBrowserSessionGraceSeconds())
	require.EqualValues(t, 15, (AuthConfig{BrowserSessionGraceSeconds: int64Ptr(15)}).EffectiveBrowserSessionGraceSeconds())
	require.EqualValues(t, 30, (AuthConfig{BrowserSessionGraceSeconds: int64Ptr(30)}).EffectiveBrowserSessionGraceSeconds())
	require.EqualValues(t, 60, (AuthConfig{BrowserSessionGraceSeconds: int64Ptr(60)}).EffectiveBrowserSessionGraceSeconds())
	require.EqualValues(t, 60, (AuthConfig{BrowserSessionGraceSeconds: int64Ptr(61)}).EffectiveBrowserSessionGraceSeconds())
	require.EqualValues(t, 60, (AuthConfig{BrowserSessionGraceSeconds: int64Ptr(300)}).EffectiveBrowserSessionGraceSeconds())
}

// TestEmailFlowCleanupConfig_DefaultsAndOverrides 验证邮箱流水清理默认参数与自定义覆写。
func TestEmailFlowCleanupConfig_DefaultsAndOverrides(t *testing.T) {
	var zero EmailFlowCleanupConfig
	require.True(t, zero.IsEnabled())
	require.Equal(t, time.Hour, zero.Interval())
	require.Equal(t, 500, zero.EffectiveBatchSize())
	require.Equal(t, 20, zero.EffectiveMaxBatches())
	require.Equal(t, time.Hour, zero.GracePeriod())

	disabled := false
	negGrace := int64(-10)
	custom := EmailFlowCleanupConfig{
		Enabled:            &disabled,
		IntervalSeconds:    1800,
		BatchSize:          99999,
		MaxBatchesPerRun:   5,
		GracePeriodSeconds: &negGrace,
	}
	require.False(t, custom.IsEnabled())
	require.Equal(t, 30*time.Minute, custom.Interval())
	require.Equal(t, 5000, custom.EffectiveBatchSize())
	require.Equal(t, 5, custom.EffectiveMaxBatches())
	require.Equal(t, time.Duration(0), custom.GracePeriod())

	var zeroCode EmailCodeCleanupConfig
	require.True(t, zeroCode.IsEnabled())
	require.Equal(t, time.Hour, zeroCode.Interval())
	require.Equal(t, 500, zeroCode.EffectiveBatchSize())
	require.Equal(t, 20, zeroCode.EffectiveMaxBatches())
	require.Equal(t, time.Hour, zeroCode.GracePeriod())

	var zeroRate EmailRateCleanupConfig
	require.True(t, zeroRate.IsEnabled())
	require.Equal(t, time.Hour, zeroRate.Interval())
	require.Equal(t, 500, zeroRate.EffectiveBatchSize())
	require.Equal(t, 20, zeroRate.EffectiveMaxBatches())
	require.Equal(t, time.Hour, zeroRate.GracePeriod())
}

// TestRiverConfig_DefaultsAndOverrides 验证零配置默认回退与自定义 River Schema/连接池参数生效。
func TestRiverConfig_DefaultsAndOverrides(t *testing.T) {
	var zero RiverConfig
	require.Equal(t, "river_auth", zero.EffectiveSchema())
	require.Equal(t, 4, zero.EffectiveMaxWorkers())
	require.Empty(t, zero.PGXPoolOptions())

	custom := RiverConfig{
		Schema:     "river_auth_custom",
		MaxConns:   6,
		MinConns:   2,
		MaxWorkers: 8,
	}
	require.Equal(t, "river_auth_custom", custom.EffectiveSchema())
	require.Equal(t, 8, custom.EffectiveMaxWorkers())
	require.Len(t, custom.PGXPoolOptions(), 2)
}
