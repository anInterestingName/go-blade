package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-blade/pkg/database"
)

const serviceBootstrap = `Name: test-api
Nacos:
  ServerConfigs:
    - IPAddr: bootstrap.example
      Port: 8848
  ClientConfig:
    NamespaceID: release-test
  Group: TEST
  DataID: explicit.yaml
  SharedConfigs: [common.yaml]
`

const sharedBootstrap = `Nacos:
  ServerConfigs:
    - IPAddr: bootstrap.example
      Port: 8848
`

// TestSharedServiceBootstrap 验证连接默认值、专属配置覆盖和共享配置监听。
func TestSharedServiceBootstrap(t *testing.T) {
	t.Setenv(EnvAppEnv, "")
	for _, tc := range []struct{ name, extra, profile, namespace, group string }{
		{"defaults", "", ProfileProd, ProfileProd, DefaultGroup},
		{"dev-explicit-namespace", "Profile: dev\n", ProfileDev, "dev-go", DefaultGroup},
		{"dev-auto-namespace", "Profile: dev\n", ProfileDev, ProfileDev, DefaultGroup},
		{"test-group", "Profile: test\n", ProfileTest, ProfileTest, "BACKEND"},
		{"custom", "", ProfileProd, "release-test", "BACKEND"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := newMockNacosClient()
			baseShared := tc.group + ":" + SharedServiceDataID
			profileShared := tc.group + ":" + SharedProfileDataID(tc.profile)
			specific := tc.group + ":" + ServiceProfileDataID("gateway", tc.profile)
			remote.configs[profileShared] = "Port: 8080\n"
			remote.configs[specific] = "Name: gateway-api\nPort: 9090\n"
			var cfg TestAppConfig
			content := tc.extra + sharedBootstrap
			if tc.name == "dev-explicit-namespace" {
				content += "  ClientConfig:\n    NamespaceID: dev-go\n"
			} else if tc.name == "test-group" {
				content += "  Group: BACKEND\n"
			} else if tc.name == "custom" {
				content += "  ClientConfig:\n    NamespaceID: release-test\n  Group: BACKEND\n"
			}
			file := writeServiceConfig(t, content)
			if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err != nil {
				t.Fatal(err)
			}
			if cfg.Port != 9090 || cfg.Nacos.ClientConfig.NamespaceID != tc.namespace || cfg.Nacos.Group != tc.group || cfg.Nacos.EffectiveProfile() != tc.profile {
				t.Fatalf("配置加载未使用解析后的环境或服务专属值: port=%d ns=%s group=%s profile=%s", cfg.Port, cfg.Nacos.ClientConfig.NamespaceID, cfg.Nacos.Group, cfg.Nacos.EffectiveProfile())
			}
			loader := NewLoader(WithClient(remote))
			defer loader.Close()
			if err := loader.ListenConfig(cfg.Nacos, func(_, _, _, _ string) {}); err != nil {
				t.Fatal(err)
			}
			if len(remote.listeners) != 3 || remote.listeners[baseShared] == nil || remote.listeners[profileShared] == nil || remote.listeners[specific] == nil {
				t.Fatalf("应监听三层配置（基础公共、环境公共、服务专属），实际 listeners=%v", remote.listeners)
			}
			delete(remote.configs, profileShared)
			if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err == nil || !strings.Contains(err.Error(), SharedProfileDataID(tc.profile)) {
				t.Fatalf("必选环境公共配置缺失后应报告 DataID，得到 %v", err)
			}
		})
	}
}

// TestProfilePrecedenceAndFailClosed 验证 Profile 优先级（APP_ENV > 引导文件 > 默认 prod）及非法值 Fail-Closed。
func TestProfilePrecedenceAndFailClosed(t *testing.T) {
	t.Run("default-fail-closed-prod", func(t *testing.T) {
		t.Setenv(EnvAppEnv, "")
		nc, err := ReadNacosBootstrap(writeServiceConfig(t, sharedBootstrap))
		if err != nil {
			t.Fatal(err)
		}
		if nc.EffectiveProfile() != ProfileProd || nc.IsDevProfile() || nc.ClientConfig.NamespaceID != ProfileProd {
			t.Fatalf("未声明 Profile 时必须 Fail-Closed 回落为 prod，得到 profile=%s ns=%s", nc.EffectiveProfile(), nc.ClientConfig.NamespaceID)
		}
	})

	t.Run("bootstrap-profile-and-env-override", func(t *testing.T) {
		file := writeServiceConfig(t, "Profile: prod\n"+sharedBootstrap)
		t.Setenv(EnvAppEnv, "dev")
		nc, err := ReadNacosBootstrap(file)
		if err != nil {
			t.Fatal(err)
		}
		if nc.EffectiveProfile() != ProfileDev || !nc.IsDevProfile() || nc.ClientConfig.NamespaceID != ProfileDev {
			t.Fatalf("APP_ENV=dev 应覆盖引导文件 Profile: prod，得到 profile=%s ns=%s", nc.EffectiveProfile(), nc.ClientConfig.NamespaceID)
		}

		// 显式 NamespaceID（如 dev-go）不得被 Profile 覆盖
		explicitNS := writeServiceConfig(t, "Profile: dev\n"+sharedBootstrap+"  ClientConfig:\n    NamespaceID: dev-go\n")
		t.Setenv(EnvAppEnv, "test")
		nc, err = ReadNacosBootstrap(explicitNS)
		if err != nil {
			t.Fatal(err)
		}
		if nc.EffectiveProfile() != ProfileTest || nc.IsDevProfile() || nc.ClientConfig.NamespaceID != "dev-go" {
			t.Fatalf("显式 NamespaceID=dev-go 不得被覆盖，得到 profile=%s ns=%s", nc.EffectiveProfile(), nc.ClientConfig.NamespaceID)
		}
	})

	t.Run("nacos-nested-profile-and-conflict", func(t *testing.T) {
		t.Setenv(EnvAppEnv, "")
		nc, err := ReadNacosBootstrap(writeServiceConfig(t, sharedBootstrap+"  Profile: test\n"))
		if err != nil {
			t.Fatal(err)
		}
		if nc.EffectiveProfile() != ProfileTest || nc.ClientConfig.NamespaceID != ProfileTest {
			t.Fatalf("Nacos.Profile=test 未生效，得到 profile=%s ns=%s", nc.EffectiveProfile(), nc.ClientConfig.NamespaceID)
		}
		if _, err := ReadNacosBootstrap(writeServiceConfig(t, "Profile: dev\n"+sharedBootstrap+"  Profile: prod\n")); err == nil {
			t.Fatal("顶层 Profile 与 Nacos.Profile 冲突时应启动失败")
		}
	})

	t.Run("invalid-profile-rejected", func(t *testing.T) {
		t.Setenv(EnvAppEnv, "")
		if _, err := ReadNacosBootstrap(writeServiceConfig(t, "Profile: staging\n"+sharedBootstrap)); err == nil {
			t.Fatal("引导文件未知 Profile 应直接启动失败")
		}
		t.Setenv(EnvAppEnv, "local")
		if _, err := ReadNacosBootstrap(writeServiceConfig(t, "Profile: dev\n"+sharedBootstrap)); err == nil {
			t.Fatal("非法 APP_ENV 应直接启动失败")
		}
	})

	t.Run("zero-and-corrupt-nacos-config-fail-closed", func(t *testing.T) {
		if (NacosConfig{}).EffectiveProfile() != ProfileProd || (NacosConfig{}).IsDevProfile() {
			t.Fatal("零值 NacosConfig 必须按 prod 严格态处理")
		}
		bad := NacosConfig{Profile: "unknown"}
		if bad.EffectiveProfile() != ProfileProd || bad.IsDevProfile() {
			t.Fatal("非法 Profile 值的只读判定必须按 prod 严格态处理")
		}
	})
}

// TestThreeLayerProfileMerge 验证三层后缀配置深度合并顺序及可选/必选边界。
func TestThreeLayerProfileMerge(t *testing.T) {
	t.Setenv(EnvAppEnv, "")
	type layeredConfig struct {
		TestAppConfig
		Redis struct {
			Host string `json:"host,optional"`
			Pass string `json:"pass,optional"`
		} `json:"redis,optional"`
		Auth struct {
			AccessSecret string `json:"accessSecret,optional"`
		} `json:"auth,optional"`
	}
	file := writeServiceConfig(t, "Profile: dev\n"+sharedBootstrap+"  ClientConfig:\n    NamespaceID: dev-go\n")

	t.Run("all-three-layers-present", func(t *testing.T) {
		remote := newMockNacosClient()
		remote.configs[DefaultGroup+":blade-common.yaml"] = "Port: 7000\nRedis:\n  Host: base-redis:6379\n  Pass: base-pass\nAuth:\n  AccessSecret: base-secret\n"
		remote.configs[DefaultGroup+":blade-common-dev.yaml"] = "Port: 8000\nRedis:\n  Host: dev-redis:6379\n"
		remote.configs[DefaultGroup+":gateway-api-dev.yaml"] = "Name: gateway-api\nPort: 8080\n"
		var cfg layeredConfig
		if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err != nil {
			t.Fatal(err)
		}
		if cfg.Port != 8080 || cfg.Redis.Host != "dev-redis:6379" || cfg.Redis.Pass != "base-pass" || cfg.Auth.AccessSecret != "base-secret" {
			t.Fatalf("三层合并覆盖顺序异常: %+v", cfg)
		}
		if cfg.Nacos.strictServiceName != "gateway-api" || cfg.Nacos.DataID != "gateway-api-dev.yaml" {
			t.Fatalf("服务名身份校验或 DataID 推导异常: strict=%s dataID=%s", cfg.Nacos.strictServiceName, cfg.Nacos.DataID)
		}
	})

	t.Run("optional-base-layer-missing-or-empty", func(t *testing.T) {
		remote := newMockNacosClient()
		remote.configs[DefaultGroup+":blade-common-dev.yaml"] = "Port: 8000\nRedis:\n  Host: dev-redis:6379\n"
		remote.configs[DefaultGroup+":gateway-api-dev.yaml"] = "Name: gateway-api\nPort: 8080\n"
		var cfg layeredConfig
		if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err != nil {
			t.Fatalf("可选 blade-common.yaml 缺失不应阻断启动: %v", err)
		}
		if cfg.Port != 8080 || cfg.Redis.Host != "dev-redis:6379" {
			t.Fatalf("两层合并结果异常: %+v", cfg)
		}
		// 模拟真实 Nacos SDK 对不存在配置返回空字符串与 nil error
		remote.configs[DefaultGroup+":blade-common.yaml"] = ""
		cfg = layeredConfig{}
		if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err != nil {
			t.Fatalf("可选 blade-common.yaml 为空不应阻断启动: %v", err)
		}
	})

	t.Run("required-layers-missing-fail", func(t *testing.T) {
		remote := newMockNacosClient()
		remote.configs[DefaultGroup+":blade-common.yaml"] = "Port: 7000\n"
		remote.configs[DefaultGroup+":gateway-api-dev.yaml"] = "Name: gateway-api\nPort: 8080\n"
		if err := loadService(t.Context(), file, "nacos", "gateway", &layeredConfig{}, WithClient(remote)); err == nil || !strings.Contains(err.Error(), "blade-common-dev.yaml") {
			t.Fatalf("必选环境公共层缺失必须报错，得到 %v", err)
		}
		remote.configs[DefaultGroup+":blade-common-dev.yaml"] = "Port: 8000\n"
		delete(remote.configs, DefaultGroup+":gateway-api-dev.yaml")
		if err := loadService(t.Context(), file, "nacos", "gateway", &layeredConfig{}, WithClient(remote)); err == nil || !strings.Contains(err.Error(), "gateway-api-dev.yaml") {
			t.Fatalf("必选服务专属层缺失必须报错，得到 %v", err)
		}
	})
}

// TestServiceRPCSecurityGroup 验证服务读取合并后的凭据分组。
func TestServiceRPCSecurityGroup(t *testing.T) {
	t.Setenv(EnvAppEnv, "")
	remote := newMockNacosClient()
	remote.configs[DefaultGroup+":blade-common-prod.yaml"] = "RPCSecurityGroup: BLADE_RPC\n"
	dataID := DefaultGroup + ":gateway-api-prod.yaml"
	remote.configs[dataID] = "Name: gateway-api\nPort: 8080\n"
	file := writeServiceConfig(t, sharedBootstrap)
	var cfg TestAppConfig
	if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err != nil || cfg.Nacos.rpcSecurityGroup != "BLADE_RPC" {
		t.Fatalf("共享 RPC 凭据分组没有生效: %v", err)
	}
	remote.configs[dataID] += "RPCSecurityGroup: PRIVATE_RPC\n"
	if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err != nil || cfg.Nacos.rpcSecurityGroup != "PRIVATE_RPC" {
		t.Fatalf("服务专属 RPC 凭据分组没有覆盖: %v", err)
	}
	remote.configs[dataID] = "Name: gateway-api\nPort: 8080\nRPCSecurityGroup: 'invalid group'\n"
	if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err == nil {
		t.Fatal("无效分组必须导致服务加载失败")
	}
}

// TestInvalidSharedServiceBootstrap 验证共享引导可定位误配且不接受服务级覆盖。
func TestInvalidSharedServiceBootstrap(t *testing.T) {
	for _, extra := range []string{
		"  DataID: gateway-api.yaml\n",
		"  Group: A\n  group: B\n",
		"  ClientConfig:\n    NamespceID: dev-go\n",
		"---\nNacos: {}\n",
	} {
		if _, err := readServiceBootstrap(writeServiceConfig(t, sharedBootstrap+extra), "gateway"); err == nil {
			t.Errorf("引导字段误配应失败，配置后缀 %q", extra)
		}
	}
	if err := loadService(t.Context(), writeServiceConfig(t, sharedBootstrap), "nacos", "../gateway", &TestAppConfig{}); err == nil {
		t.Fatal("非法逻辑服务名应失败")
	}
}

func writeServiceConfig(t *testing.T, content string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "config-with-unrelated-name.yaml")
	if err := os.WriteFile(file, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

// TestDatabaseConfigPrecedence 验证本地和严格 Nacos 的数据库来源及凭据优先级。
func TestDatabaseConfigPrecedence(t *testing.T) {
	t.Setenv(EnvDatabaseDSN, "")
	type appConfig struct {
		TestAppConfig
		DB database.Config
	}
	const deploymentDSN = "postgres://deployment:password@db.example/blade?sslmode=verify-full"
	const localDSN = "postgres://local:password@localhost/blade?sslmode=disable"
	file := writeServiceConfig(t, "Name: test-api\nPort: 8080\nDB:\n  Driver: postgres\n  DSN: "+localDSN+"\n")
	var cfg appConfig
	if err := loadService(t.Context(), file, "local", "test", &cfg); err != nil || cfg.DB.DSN != localDSN {
		t.Fatalf("本地 PostgreSQL 配置选择失败: %v", err)
	}

	file = writeServiceConfig(t, "Name: test-api\nPort: 8080\nDB: {}\n")
	t.Setenv(EnvDatabaseDSN, localDSN)
	cfg = appConfig{}
	if err := loadService(t.Context(), file, "local", "test", &cfg); err != nil || cfg.DB.DriverName() != "postgres" || cfg.DB.DSN != localDSN {
		t.Fatalf("本地 Compose 数据库覆盖失败: %v", err)
	}
	t.Setenv(EnvDatabaseDSN, "")

	remote := newMockNacosClient()
	remote.configs["TEST:common.yaml"] = "Port: 8080\nDB:\n  Driver: postgres\n  DSN: shared-dsn\n"
	remote.configs["TEST:explicit.yaml"] = "Name: test-api\nDB:\n  Driver: postgres\n  DSN: service-dsn\n"
	bootstrap := writeServiceConfig(t, serviceBootstrap)
	cfg = appConfig{}
	if err := loadService(t.Context(), bootstrap, "nacos", "test", &cfg, WithClient(remote)); err != nil ||
		cfg.DB.DriverName() != database.DriverPostgres || cfg.DB.DSN != "service-dsn" {
		t.Fatalf("Nacos 服务配置未覆盖共享数据库配置: %v", err)
	}
	t.Setenv(EnvDatabaseDSN, deploymentDSN)
	cfg = appConfig{}
	if err := loadService(t.Context(), bootstrap, "nacos", "test", &cfg, WithClient(remote)); err != nil ||
		cfg.DB.DriverName() != database.DriverPostgres || cfg.DB.DSN != deploymentDSN {
		t.Fatalf("Nacos PostgreSQL 配置或部署凭据覆盖失败: %v", err)
	}

}

// TestStrictServiceConfig 验证引导地址、合并优先级及仅 Secret 可从环境注入。
func TestStrictServiceConfig(t *testing.T) {
	t.Setenv(EnvNacosHost, "ignored.example")
	t.Setenv(EnvNacosDataID, "ignored.yaml")
	t.Setenv(EnvNacosPassword, "injected-test-secret")
	t.Setenv(EnvServicePort, "12345")
	t.Setenv(EnvJWTAccessSecret, "required-secret-from-env")
	remote := newMockNacosClient()
	remote.configs["TEST:common.yaml"] = "Port: 8888\nAuTh: {}\n"
	remote.configs["TEST:explicit.yaml"] = "Name: test-api\nPort: 9000\nNacos: ignored\n"
	var cfg struct {
		TestAppConfig
		Auth struct {
			AccessSecret string
		}
	}
	err := loadService(t.Context(), writeServiceConfig(t, serviceBootstrap), "nacos", "test", &cfg, WithClient(remote))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Name != "test-api" || cfg.Port != 9000 || cfg.Nacos.Group != "TEST" || cfg.Nacos.DataID != "explicit.yaml" ||
		cfg.Nacos.ServerConfigs[0].IPAddr != "bootstrap.example" || cfg.Nacos.ClientConfig.Password != "injected-test-secret" ||
		cfg.Auth.AccessSecret != "required-secret-from-env" {
		t.Fatal("严格加载未保留引导身份、合并优先级或 Secret 优先级")
	}
}

// TestServiceConfigNeverFallsBack 验证损坏、缺失和异名配置从不回退到本地或环境。
func TestServiceConfigNeverFallsBack(t *testing.T) {
	t.Setenv(EnvNacosHost, "ignored.example")
	t.Setenv(EnvNacosDataID, "fallback.yaml")
	t.Setenv(EnvServicePort, "9100")
	remote := newMockNacosClient()
	remote.configs["TEST:common.yaml"] = "Port: 8888\n"
	remote.configs["DEFAULT_GROUP:fallback.yaml"] = "Name: test-api\nPort: 8000\n"
	local := writeServiceConfig(t, "Name: test-api\nPort: 8888\n")
	for _, file := range []string{local, local + ".missing", writeServiceConfig(t, serviceBootstrap), writeServiceConfig(t, serviceBootstrap+"Port: 9000\n")} {
		var cfg TestAppConfig
		if err := loadService(t.Context(), file, "nacos", "test", &cfg, WithClient(remote)); err == nil {
			t.Fatalf("无有效远端配置时不应加载成功：%s", file)
		}
	}
	remote.configs["TEST:explicit.yaml"] = "Name: other-api\nPort: 9000\n"
	if err := loadService(context.Background(), writeServiceConfig(t, serviceBootstrap), "nacos", "test", &TestAppConfig{}, WithClient(remote)); err == nil {
		t.Fatal("不得接受其他服务的远端配置")
	}
	var cfg TestAppConfig
	if err := loadService(t.Context(), local, "local", "test", &cfg, WithClient(remote)); err != nil || cfg.Port != 9100 {
		t.Fatalf("显式离线模式应读取本地配置及其覆盖，err=%v", err)
	}
}

// TestServiceConfig_HydraAdminURLEnvPrecedence 验证 Nacos 模式下 BLADE_HYDRA_ADMIN_URL 优先且保留旧环境变量兜底。
func TestServiceConfig_HydraAdminURLEnvPrecedence(t *testing.T) {
	remote := newMockNacosClient()
	remote.configs["TEST:common.yaml"] = "Port: 8888\nAuth: {}\n"
	remote.configs["TEST:explicit.yaml"] = "Name: test-api\nPort: 9000\n"
	bootstrap := writeServiceConfig(t, serviceBootstrap)

	type hydraCfg struct {
		TestAppConfig
		Auth struct {
			HydraAdminURL string `json:"hydraAdminUrl,optional"`
		} `json:"auth,optional"`
	}

	t.Setenv(EnvLegacyHydraAdminURL, "http://legacy-hydra:4445")
	var legacyOnly hydraCfg
	if err := loadService(t.Context(), bootstrap, "nacos", "test", &legacyOnly, WithClient(remote)); err != nil {
		t.Fatalf("loadService failed: %v", err)
	}
	if legacyOnly.Auth.HydraAdminURL != "http://legacy-hydra:4445" {
		t.Fatalf("expected legacy HYDRA_ADMIN_URL fallback, got %q", legacyOnly.Auth.HydraAdminURL)
	}

	t.Setenv(EnvHydraAdminURL, "http://preferred-hydra:4445")
	var both hydraCfg
	if err := loadService(t.Context(), bootstrap, "nacos", "test", &both, WithClient(remote)); err != nil {
		t.Fatalf("loadService failed: %v", err)
	}
	if both.Auth.HydraAdminURL != "http://preferred-hydra:4445" {
		t.Fatalf("expected BLADE_HYDRA_ADMIN_URL precedence, got %q", both.Auth.HydraAdminURL)
	}
}

// TestLoggingConfig_YAMLAndEnvOverrides 验证 BaseServiceConfig.Logging 在 local/nacos 下的解析、环境变量覆盖与非法值校验。
func TestLoggingConfig_YAMLAndEnvOverrides(t *testing.T) {
	type loggingAppCfg struct {
		BaseServiceConfig
	}

	t.Run("local_yaml_and_env_override", func(t *testing.T) {
		t.Setenv(EnvLogLevel, "")
		t.Setenv(EnvLogFormat, "")
		localFile := writeServiceConfig(t, "Name: gateway-api\nPort: 8080\nLogging:\n  Level: warn\n  Format: text\n  AddSource: true\n")

		var cfg loggingAppCfg
		if err := loadService(t.Context(), localFile, "local", "gateway", &cfg); err != nil {
			t.Fatalf("loadService local failed: %v", err)
		}
		if cfg.Logging.Level != "warn" || cfg.Logging.Format != "text" || !cfg.Logging.AddSource {
			t.Fatalf("unexpected local LoggingConfig: %+v", cfg.Logging)
		}

		t.Setenv(EnvLogLevel, "debug")
		t.Setenv(EnvLogFormat, "json")
		cfg = loggingAppCfg{}
		if err := loadService(t.Context(), localFile, "local", "gateway", &cfg); err != nil {
			t.Fatalf("loadService local env override failed: %v", err)
		}
		if cfg.Logging.Level != "debug" || cfg.Logging.Format != "json" || !cfg.Logging.AddSource {
			t.Fatalf("LOG_LEVEL/LOG_FORMAT 覆盖失败: %+v", cfg.Logging)
		}
	})

	t.Run("nacos_strict_mode_env_override_without_yaml_section", func(t *testing.T) {
		t.Setenv(EnvAppEnv, "")
		t.Setenv(EnvLogLevel, "error")
		t.Setenv(EnvLogFormat, "text")

		remote := newMockNacosClient()
		remote.configs[DefaultGroup+":blade-common-prod.yaml"] = "Port: 8080\n"
		remote.configs[DefaultGroup+":gateway-api-prod.yaml"] = "Name: gateway-api\nPort: 8080\n"
		bootstrap := writeServiceConfig(t, sharedBootstrap)

		var cfg loggingAppCfg
		if err := loadService(t.Context(), bootstrap, "nacos", "gateway", &cfg, WithClient(remote)); err != nil {
			t.Fatalf("loadService nacos failed: %v", err)
		}
		if cfg.Logging.Level != "error" || cfg.Logging.Format != "text" {
			t.Fatalf("严格 Nacos 模式下 LOG_LEVEL/LOG_FORMAT 应生效: %+v", cfg.Logging)
		}
	})

	t.Run("nacos_yaml_merge_and_validation", func(t *testing.T) {
		t.Setenv(EnvAppEnv, "")
		t.Setenv(EnvLogLevel, "")
		t.Setenv(EnvLogFormat, "")

		remote := newMockNacosClient()
		remote.configs[DefaultGroup+":blade-common-dev.yaml"] = "Port: 8080\nLogging:\n  Level: info\n  Format: json\n  AddSource: false\n"
		remote.configs[DefaultGroup+":gateway-api-dev.yaml"] = "Name: gateway-api\nPort: 8080\nLogging:\n  Level: debug\n  AddSource: true\n"
		bootstrap := writeServiceConfig(t, "Profile: dev\n"+sharedBootstrap)

		var cfg loggingAppCfg
		if err := loadService(t.Context(), bootstrap, "nacos", "gateway", &cfg, WithClient(remote)); err != nil {
			t.Fatalf("loadService nacos merge failed: %v", err)
		}
		if cfg.Logging.Level != "debug" || cfg.Logging.Format != "json" || !cfg.Logging.AddSource {
			t.Fatalf("Nacos Logging 深度合并异常: %+v", cfg.Logging)
		}

		// 非法 LOG_LEVEL / LOG_FORMAT 必须快速失败
		t.Setenv(EnvLogLevel, "trace")
		if err := loadService(t.Context(), bootstrap, "nacos", "gateway", &loggingAppCfg{}, WithClient(remote)); err == nil {
			t.Fatal("非法 LOG_LEVEL 应触发校验失败")
		}
		t.Setenv(EnvLogLevel, "info")
		t.Setenv(EnvLogFormat, "xml")
		if err := loadService(t.Context(), bootstrap, "nacos", "gateway", &loggingAppCfg{}, WithClient(remote)); err == nil {
			t.Fatal("非法 LOG_FORMAT 应触发校验失败")
		}
	})
}
