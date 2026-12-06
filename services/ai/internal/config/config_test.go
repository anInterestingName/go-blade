// Package config 验证 AI 服务复用标准上游环境变量配置。
package config

import (
	"os"
	"path/filepath"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestSystemUpstreamEnvironment(t *testing.T) {
	t.Setenv(pkgconfig.EnvUpstreamSystemTarget, "system.internal:9002")
	var cfg Config
	pkgconfig.ApplyEnvOverrides(&cfg)
	if cfg.Upstreams.System.Target != "system.internal:9002" {
		t.Fatalf("system upstream override was ignored: %q", cfg.Upstreams.System.Target)
	}
}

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
			svcRaw, err := os.ReadFile(filepath.Join(root, tc.env, "ai-api-"+tc.profile+".yaml"))
			require.NoError(t, err)
			client := pkgconfig.NewMemoryNacosClient(map[string]string{
				"DEFAULT_GROUP:blade-common-" + tc.profile + ".yaml": string(commonRaw),
				"DEFAULT_GROUP:ai-api-" + tc.profile + ".yaml":       string(svcRaw),
			})
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "ai", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "ai-api", cfg.Name)
			require.Equal(t, "0.0.0.0:9005", cfg.RpcServer.ListenOn)
			require.Equal(t, "nacos:///service-system", cfg.Upstreams.System.Target)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
		})
	}
}
