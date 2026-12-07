package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestValidateBrowserSession_ProdRequires32ByteCSRFSecret(t *testing.T) {
	nacosServer := []pkgconfig.ServerConfig{{IPAddr: "nacos.internal", Port: 8848, Scheme: "https"}}
	cases := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name:    "disabled_allows_empty_secret",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: false, Development: false, CSRFSecret: ""}},
			wantErr: false,
		},
		{
			name:    "local_mode_dev_allows_empty_secret_at_config_layer",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: true, CSRFSecret: ""}},
			wantErr: false,
		},
		{
			name: "nacos_dev_profile_allows_development_mode",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileDev, ServerConfigs: nacosServer}},
				BrowserSession:    BrowserSessionConfig{Enabled: true, Development: true, CSRFSecret: ""},
			},
			wantErr: false,
		},
		{
			name: "nacos_prod_profile_rejects_development_mode",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileProd, ServerConfigs: nacosServer}},
				BrowserSession:    BrowserSessionConfig{Enabled: true, Development: true, CSRFSecret: strings.Repeat("k", 32)},
			},
			wantErr: true,
		},
		{
			name: "nacos_test_profile_rejects_development_mode",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileTest, ServerConfigs: nacosServer}},
				BrowserSession:    BrowserSessionConfig{Enabled: true, Development: true, CSRFSecret: strings.Repeat("k", 32)},
			},
			wantErr: true,
		},
		{
			name:    "prod_missing_csrf_secret_fails_fast",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: false, CSRFSecret: ""}},
			wantErr: true,
		},
		{
			name:    "prod_short_csrf_secret_fails_fast",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: false, CSRFSecret: strings.Repeat("k", 31)}},
			wantErr: true,
		},
		{
			name:    "prod_32_byte_csrf_secret_succeeds",
			cfg:     Config{BrowserSession: BrowserSessionConfig{Enabled: true, Development: false, CSRFSecret: strings.Repeat("k", 32)}},
			wantErr: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.ValidateBrowserSession()
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestConfig_LoadAllEnvironmentYAMLs 验证嵌入式 BaseServiceConfig 能无损反序列化网关全套环境 YAML 并执行自动校验。
func TestConfig_LoadAllEnvironmentYAMLs(t *testing.T) {
	t.Setenv(pkgconfig.EnvJWTAccessSecret, "test-jwt-access-secret-at-least-32bytes")
	t.Setenv("BLADE_CSRF_SECRET", "test-csrf-secret-at-least-32-bytes-ok")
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
			svcRaw, err := os.ReadFile(filepath.Join(root, tc.env, "gateway-api-"+tc.profile+".yaml"))
			require.NoError(t, err)
			client := pkgconfig.NewMemoryNacosClient(map[string]string{
				"DEFAULT_GROUP:blade-common-" + tc.profile + ".yaml": string(commonRaw),
				"DEFAULT_GROUP:gateway-api-" + tc.profile + ".yaml":  string(svcRaw),
			})
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "gateway", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "gateway-api", cfg.Name)
			require.Equal(t, 8080, cfg.Port)
			require.Equal(t, "nacos:///service-auth", cfg.Upstreams.Auth.Target)
			require.Equal(t, "nacos:///service-system", cfg.Upstreams.System.Target)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
		})
	}
}

func TestConfig_LoggingValidationAndEnvOverrides(t *testing.T) {
	var valid Config
	valid.Logging = pkgconfig.LoggingConfig{Level: "warn", Format: "text", AddSource: true}
	require.NoError(t, valid.Validate())

	var badLevel Config
	badLevel.Logging = pkgconfig.LoggingConfig{Level: "trace"}
	require.Error(t, badLevel.Validate())

	var badFormat Config
	badFormat.Logging = pkgconfig.LoggingConfig{Format: "yaml"}
	require.Error(t, badFormat.Validate())

	t.Setenv(pkgconfig.EnvJWTAccessSecret, "test-jwt-access-secret-at-least-32bytes")
	t.Setenv("BLADE_CSRF_SECRET", "test-csrf-secret-at-least-32-bytes-ok")
	t.Setenv(pkgconfig.EnvLogLevel, "debug")
	t.Setenv(pkgconfig.EnvLogFormat, "text")

	root := filepath.Join("..", "..", "..", "..", "deploy", "nacos")
	commonRaw, err := os.ReadFile(filepath.Join(root, "dev", "blade-common-dev.yaml"))
	require.NoError(t, err)
	svcRaw, err := os.ReadFile(filepath.Join(root, "dev", "gateway-api-dev.yaml"))
	require.NoError(t, err)

	client := pkgconfig.NewMemoryNacosClient(map[string]string{
		"DEFAULT_GROUP:blade-common-dev.yaml": string(commonRaw),
		"DEFAULT_GROUP:gateway-api-dev.yaml":  string(svcRaw),
	})
	var cfg Config
	err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, "bootstrap-dev.yaml"), "nacos", "gateway", &cfg, pkgconfig.WithClient(client))
	require.NoError(t, err)
	require.Equal(t, "debug", cfg.Logging.Level)
	require.Equal(t, "text", cfg.Logging.Format)
}
