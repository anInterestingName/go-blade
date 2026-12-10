package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/job"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
)

// TestConfig_LoadAllEnvironmentYAMLs 验证嵌入式 BaseServiceConfig/RPCServiceConfig 能无损反序列化全套环境 YAML。
func TestConfig_LoadAllEnvironmentYAMLs(t *testing.T) {
	t.Setenv(pkgconfig.EnvDatabaseDSN, "postgres://blade:secret@127.0.0.1:5432/blade?sslmode=disable")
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
			svcRaw, err := os.ReadFile(filepath.Join(root, tc.env, "desk-api-"+tc.profile+".yaml"))
			require.NoError(t, err)
			client := pkgconfig.NewMemoryNacosClient(map[string]string{
				"DEFAULT_GROUP:blade-common-" + tc.profile + ".yaml": string(commonRaw),
				"DEFAULT_GROUP:desk-api-" + tc.profile + ".yaml":     string(svcRaw),
			})
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "desk", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "desk-api", cfg.Name)
			require.Equal(t, "0.0.0.0:9003", cfg.RpcServer.ListenOn)
			require.Equal(t, "nacos:///service-system", cfg.Upstreams.System.Target)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
			require.NoError(t, cfg.Validate())
			require.Equal(t, job.RiverSchemaDesk, cfg.River.EffectiveSchema())
			require.Equal(t, int32(8), cfg.River.MaxConns)
			require.Equal(t, int32(1), cfg.River.MinConns)
			require.Equal(t, 4, cfg.River.EffectiveMaxWorkers())
			require.NotNil(t, cfg.OutboxCleanup.Enabled)
			require.False(t, cfg.OutboxCleanup.IsEnabled())
			require.Equal(t, 7*24*time.Hour, cfg.OutboxCleanup.Retention())
		})
	}

	t.Run("local_etc_desk_yaml", func(t *testing.T) {
		var localCfg Config
		require.NoError(t, conf.Load(filepath.Join("..", "..", "etc", "desk.yaml"), &localCfg))
		require.NoError(t, localCfg.Validate())
		require.Equal(t, job.RiverSchemaDesk, localCfg.River.EffectiveSchema())
		require.NotNil(t, localCfg.OutboxCleanup.Enabled)
		require.False(t, localCfg.OutboxCleanup.IsEnabled())
		require.Equal(t, 7*24*time.Hour, localCfg.OutboxCleanup.Retention())
	})
}

// TestDeskRiverAndOutboxCleanupConfig_DefaultsAndValidation 验证 desk 默认关闭发件箱清理、支持显式开启与 Schema 白名单校验。
func TestDeskRiverAndOutboxCleanupConfig_DefaultsAndValidation(t *testing.T) {
	var def Config
	require.NoError(t, def.Validate())
	require.Equal(t, job.RiverSchemaDesk, def.River.EffectiveSchema())
	require.Equal(t, job.DefaultRiverMaxWorkers, def.River.EffectiveMaxWorkers())
	require.Empty(t, def.River.PGXPoolOptions())
	require.False(t, def.OutboxCleanup.IsEnabled())
	require.Equal(t, time.Hour, def.OutboxCleanup.Interval())
	require.Equal(t, 7*24*time.Hour, def.OutboxCleanup.Retention())
	require.Equal(t, 500, def.OutboxCleanup.EffectiveBatchSize())
	require.Equal(t, 20, def.OutboxCleanup.EffectiveMaxBatches())
	require.Equal(t, 10*time.Minute, def.OutboxCleanup.AlertPendingAge())

	enabled := true
	custom := Config{
		River: RiverConfig{Schema: "river_desk_standalone", MaxConns: 6, MinConns: 2, MaxWorkers: 6},
		OutboxCleanup: OutboxCleanupConfig{
			Enabled:                &enabled,
			IntervalSeconds:        600,
			RetentionDays:          3,
			BatchSize:              8000,
			MaxBatchesPerRun:       10,
			AlertPendingAgeSeconds: 120,
		},
	}
	require.NoError(t, custom.Validate())
	require.Equal(t, "river_desk_standalone", custom.River.EffectiveSchema())
	require.Len(t, custom.River.PGXPoolOptions(), 2)
	require.Equal(t, 6, custom.River.EffectiveMaxWorkers())
	require.True(t, custom.OutboxCleanup.IsEnabled())
	require.Equal(t, 10*time.Minute, custom.OutboxCleanup.Interval())
	require.Equal(t, 3*24*time.Hour, custom.OutboxCleanup.Retention())
	require.Equal(t, 5000, custom.OutboxCleanup.EffectiveBatchSize())
	require.Equal(t, 10, custom.OutboxCleanup.EffectiveMaxBatches())
	require.Equal(t, 2*time.Minute, custom.OutboxCleanup.AlertPendingAge())
	mqCfg := custom.OutboxCleanup.ToMQConfig("desk")
	require.True(t, mqCfg.IsEnabled())
	require.Equal(t, "desk", mqCfg.EffectiveServiceName())

	bad := Config{River: RiverConfig{Schema: "public"}}
	require.Error(t, bad.Validate())

	require.True(t, def.ReportSessionCleanup.IsEnabled())
	require.Equal(t, time.Hour, def.ReportSessionCleanup.Interval())
	require.Equal(t, 500, def.ReportSessionCleanup.EffectiveBatchSize())
	require.Equal(t, 20, def.ReportSessionCleanup.EffectiveMaxBatches())
	require.Equal(t, time.Hour, def.ReportSessionCleanup.GracePeriod())

	require.True(t, def.InboxCleanup.IsEnabled())
	require.Equal(t, time.Hour, def.InboxCleanup.Interval())
	require.Equal(t, 30*24*time.Hour, def.InboxCleanup.Retention())
	require.Equal(t, 500, def.InboxCleanup.EffectiveBatchSize())
	require.Equal(t, 20, def.InboxCleanup.EffectiveMaxBatches())
}
