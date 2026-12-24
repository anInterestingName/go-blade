package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/rest"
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

func boolPtr(v bool) *bool {
	return &v
}

func restConfWithMode(mode string) rest.RestConf {
	return rest.RestConf{
		ServiceConf: service.ServiceConf{Mode: mode},
	}
}

func TestConfig_EnvironmentAndPublicEndpointsDefaults(t *testing.T) {
	nacosServers := []pkgconfig.ServerConfig{{IPAddr: "nacos.internal", Port: 8848}}

	cases := []struct {
		name         string
		cfg          Config
		wantProd     bool
		wantMetrics  bool
		wantOpenAPI  bool
		wantPing     bool
		wantDisabled []string
	}{
		{
			name:        "zero_value_local_unit_test",
			cfg:         Config{},
			wantProd:    false,
			wantMetrics: true,
			wantOpenAPI: true,
			wantPing:    true,
		},
		{
			name: "mode_dev",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					RestConf: restConfWithMode("dev"),
				},
			},
			wantProd:    false,
			wantMetrics: true,
			wantOpenAPI: true,
			wantPing:    true,
		},
		{
			name: "mode_test",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					RestConf: restConfWithMode("test"),
				},
			},
			wantProd:    false,
			wantMetrics: true,
			wantOpenAPI: true,
			wantPing:    true,
		},
		{
			name: "mode_pro_is_prod",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					RestConf: restConfWithMode("pro"),
				},
			},
			wantProd:     true,
			wantMetrics:  false,
			wantOpenAPI:  false,
			wantPing:     false,
			wantDisabled: []string{"/metrics", "/openapi.yaml", "/ping"},
		},
		{
			name: "mode_prod_is_prod",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					RestConf: restConfWithMode("PROD"),
				},
			},
			wantProd:     true,
			wantMetrics:  false,
			wantOpenAPI:  false,
			wantPing:     false,
			wantDisabled: []string{"/metrics", "/openapi.yaml", "/ping"},
		},
		{
			name: "nacos_dev_profile",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileDev, ServerConfigs: nacosServers},
				},
			},
			wantProd:    false,
			wantMetrics: true,
			wantOpenAPI: true,
			wantPing:    true,
		},
		{
			name: "nacos_test_profile",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileTest, ServerConfigs: nacosServers},
				},
			},
			wantProd:    false,
			wantMetrics: true,
			wantOpenAPI: true,
			wantPing:    true,
		},
		{
			name: "nacos_prod_profile",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileProd, ServerConfigs: nacosServers},
				},
			},
			wantProd:     true,
			wantMetrics:  false,
			wantOpenAPI:  false,
			wantPing:     false,
			wantDisabled: []string{"/metrics", "/openapi.yaml", "/ping"},
		},
		{
			name: "nacos_empty_profile_fail_closed_prod",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{ServerConfigs: nacosServers},
				},
			},
			wantProd:     true,
			wantMetrics:  false,
			wantOpenAPI:  false,
			wantPing:     false,
			wantDisabled: []string{"/metrics", "/openapi.yaml", "/ping"},
		},
		{
			name: "nacos_profile_prod_without_servers",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{Profile: "prod"},
				},
			},
			wantProd:     true,
			wantMetrics:  false,
			wantOpenAPI:  false,
			wantPing:     false,
			wantDisabled: []string{"/metrics", "/openapi.yaml", "/ping"},
		},
		{
			name: "prod_with_explicit_true_overrides",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileProd, ServerConfigs: nacosServers},
				},
				PublicEndpoints: PublicEndpointsConfig{
					ExposeMetrics: boolPtr(true),
					ExposeOpenAPI: boolPtr(false),
					ExposePing:    boolPtr(true),
				},
			},
			wantProd:     true,
			wantMetrics:  true,
			wantOpenAPI:  false,
			wantPing:     true,
			wantDisabled: []string{"/openapi.yaml"},
		},
		{
			name: "dev_with_explicit_false_overrides",
			cfg: Config{
				BaseServiceConfig: pkgconfig.BaseServiceConfig{
					Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileDev, ServerConfigs: nacosServers},
				},
				PublicEndpoints: PublicEndpointsConfig{
					ExposeMetrics: boolPtr(false),
					ExposeOpenAPI: boolPtr(true),
					ExposePing:    boolPtr(false),
				},
			},
			wantProd:     false,
			wantMetrics:  false,
			wantOpenAPI:  true,
			wantPing:     false,
			wantDisabled: []string{"/metrics", "/ping"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantProd, tc.cfg.IsProdEnvironment())
			require.Equal(t, tc.wantMetrics, tc.cfg.ShouldExposeMetrics())
			require.Equal(t, tc.wantOpenAPI, tc.cfg.ShouldExposeOpenAPI())
			require.Equal(t, tc.wantPing, tc.cfg.ShouldExposePing())
			require.Equal(t, tc.wantDisabled, tc.cfg.DisabledBuiltinEndpoints())
		})
	}
}

func TestConfig_PublicEndpointsEnvOverrides(t *testing.T) {
	t.Setenv(pkgconfig.EnvGatewayExposeMetrics, "true")
	t.Setenv(pkgconfig.EnvGatewayExposeOpenAPI, "false")
	t.Setenv(pkgconfig.EnvGatewayExposePing, "true")

	cfg := Config{
		BaseServiceConfig: pkgconfig.BaseServiceConfig{
			Nacos: pkgconfig.NacosConfig{Profile: pkgconfig.ProfileProd},
		},
	}
	pkgconfig.ApplyEnvOverrides(&cfg)

	require.True(t, cfg.IsProdEnvironment())
	require.True(t, cfg.ShouldExposeMetrics())
	require.False(t, cfg.ShouldExposeOpenAPI())
	require.True(t, cfg.ShouldExposePing())
	require.Equal(t, []string{"/openapi.yaml"}, cfg.DisabledBuiltinEndpoints())
}

// TestConfig_StrictNacosPublicEndpointsAndForeignSecretEnvIsolation 验证 Nacos 严格模式下网关端点覆写生效，
// 且同进程其他服务密钥变量与空串 REDIS_PASS 不会污染或报错。
func TestConfig_StrictNacosPublicEndpointsAndForeignSecretEnvIsolation(t *testing.T) {
	t.Setenv(pkgconfig.EnvAppEnv, "")
	t.Setenv(pkgconfig.EnvJWTAccessSecret, "test-jwt-access-secret-at-least-32bytes")
	t.Setenv("BLADE_CSRF_SECRET", "test-csrf-secret-at-least-32-bytes-ok")
	t.Setenv(pkgconfig.EnvDatabaseDSN, "postgres://foreign-service:pass@db/blade")
	t.Setenv("EMAIL_HMAC_SECRET", "foreign-email-hmac-secret-32-bytes")
	t.Setenv("REPORT_PASSWORD", "foreign-report-password")
	t.Setenv("AUTH_CLIENT_SECRET_KEY", "foreign-auth-client-secret-32-bytes")
	t.Setenv(pkgconfig.EnvHydraAdminURL, "http://foreign-hydra:4445")
	t.Setenv(pkgconfig.EnvRedisPass, "")
	t.Setenv(pkgconfig.EnvGatewayExposeMetrics, "true")
	t.Setenv(pkgconfig.EnvGatewayExposeOpenAPI, "false")
	t.Setenv(pkgconfig.EnvGatewayExposePing, "true")

	root := filepath.Join("..", "..", "..", "..", "deploy", "nacos")
	commonRaw, err := os.ReadFile(filepath.Join(root, "prod", "blade-common-prod.yaml"))
	require.NoError(t, err)
	svcRaw, err := os.ReadFile(filepath.Join(root, "prod", "gateway-api-prod.yaml"))
	require.NoError(t, err)
	client := pkgconfig.NewMemoryNacosClient(map[string]string{
		"DEFAULT_GROUP:blade-common-prod.yaml": string(commonRaw),
		"DEFAULT_GROUP:gateway-api-prod.yaml":  string(svcRaw),
	})

	var cfg Config
	err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, "bootstrap-prod.yaml"), "nacos", "gateway", &cfg, pkgconfig.WithClient(client))
	require.NoError(t, err)
	require.True(t, cfg.IsProdEnvironment())
	require.True(t, cfg.ShouldExposeMetrics())
	require.False(t, cfg.ShouldExposeOpenAPI())
	require.True(t, cfg.ShouldExposePing())
	require.Equal(t, []string{"/openapi.yaml"}, cfg.DisabledBuiltinEndpoints())
	require.Equal(t, "test-jwt-access-secret-at-least-32bytes", cfg.Auth.AccessSecret)
	require.Equal(t, "test-csrf-secret-at-least-32-bytes-ok", cfg.BrowserSession.CSRFSecret)
}
