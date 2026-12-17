package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/crypto"
	"github.com/go-blade/pkg/oss"
	"github.com/stretchr/testify/require"
)

// TestConfig_LoadAllEnvironmentYAMLs 验证嵌入式 BaseServiceConfig/RPCServiceConfig 能无损反序列化全套环境 YAML。
func TestConfig_LoadAllEnvironmentYAMLs(t *testing.T) {
	t.Setenv(pkgconfig.EnvDatabaseDSN, "postgres://blade:secret@127.0.0.1:5432/blade?sslmode=disable")
	t.Setenv(crypto.EnvMasterKey, "test-yaml-master-key")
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
			driver := strings.ToLower(strings.TrimSpace(cfg.OSS.Driver))
			require.True(t, driver == "" || driver == oss.DriverS3 || driver == oss.DriverMinIO, "active YAML must not use removed local/memory driver, got %q", cfg.OSS.Driver)
			require.Empty(t, strings.TrimSpace(cfg.CommerceDownloadKey))
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
		})
	}
}

func TestConfig_CryptoFailClosedAndEnvOverride(t *testing.T) {
	t.Setenv(pkgconfig.EnvAppEnv, "")
	t.Setenv(crypto.EnvMasterKey, "")

	// 未配置任何环境等级与主密钥时按 Fail-Closed 归入 prod 并拒绝启动
	var prodDefault Config
	profile, err := prodDefault.EffectiveProfile()
	require.NoError(t, err)
	require.Equal(t, pkgconfig.ProfileProd, profile)
	if !crypto.IsInitialized() {
		require.Error(t, prodDefault.Validate())
	}

	// test 环境未配置主密钥同样拒绝启动
	testCfg := Config{}
	testCfg.Mode = pkgconfig.ProfileTest
	profile, err = testCfg.EffectiveProfile()
	require.NoError(t, err)
	require.Equal(t, pkgconfig.ProfileTest, profile)
	if !crypto.IsInitialized() {
		require.Error(t, testCfg.Validate())
	}

	// 配置 CryptoMasterKey 后通过校验
	prodWithKey := Config{CryptoMasterKey: "config-master-key"}
	require.NoError(t, prodWithKey.Validate())
	require.Equal(t, "config-master-key", prodWithKey.ResolveCryptoMasterKey())

	// 环境变量 BLADE_CRYPTO_MASTER_KEY 覆盖配置项
	t.Setenv(crypto.EnvMasterKey, "env-override-master-key")
	require.Equal(t, "env-override-master-key", prodWithKey.ResolveCryptoMasterKey())

	// 显式 dev 环境可通过校验
	t.Setenv(crypto.EnvMasterKey, "")
	devCfg := Config{}
	devCfg.Mode = pkgconfig.ProfileDev
	profile, err = devCfg.EffectiveProfile()
	require.NoError(t, err)
	require.Equal(t, pkgconfig.ProfileDev, profile)
	require.NoError(t, devCfg.Validate())
}
