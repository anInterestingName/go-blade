package config

import (
	"os"
	"path/filepath"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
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
			svcRaw, err := os.ReadFile(filepath.Join(root, tc.env, "resource-api-"+tc.profile+".yaml"))
			require.NoError(t, err)
			client := pkgconfig.NewMemoryNacosClient(map[string]string{
				"DEFAULT_GROUP:blade-common-" + tc.profile + ".yaml": string(commonRaw),
				"DEFAULT_GROUP:resource-api-" + tc.profile + ".yaml": string(svcRaw),
			})
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "resource", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "resource-api", cfg.Name)
			require.Equal(t, "0.0.0.0:9004", cfg.RpcServer.ListenOn)
			require.NotEmpty(t, cfg.OSS.Driver)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
		})
	}
}
