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
	for _, tc := range []struct{ name, extra, namespace, group string }{
		{"defaults", "", DefaultNamespace, DefaultGroup},
		{"namespace", "  ClientConfig:\n    NamespaceID: dev-go\n", "dev-go", DefaultGroup},
		{"group", "  Group: BACKEND\n", DefaultNamespace, "BACKEND"},
		{"custom", "  ClientConfig:\n    NamespaceID: release-test\n  Group: BACKEND\n", "release-test", "BACKEND"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := newMockNacosClient()
			shared := tc.group + ":" + SharedServiceDataID
			specific := tc.group + ":gateway-api.yaml"
			remote.configs[shared] = "Port: 8080\n"
			remote.configs[specific] = "Name: gateway-api\nPort: 9090\n"
			var cfg TestAppConfig
			file := writeServiceConfig(t, sharedBootstrap+tc.extra)
			if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err != nil {
				t.Fatal(err)
			}
			if cfg.Port != 9090 || cfg.Nacos.ClientConfig.NamespaceID != tc.namespace || cfg.Nacos.Group != tc.group {
				t.Fatal("配置加载未使用解析后的环境或服务专属值")
			}
			loader := NewLoader(WithClient(remote))
			defer loader.Close()
			if err := loader.ListenConfig(cfg.Nacos, func(_, _, _, _ string) {}); err != nil {
				t.Fatal(err)
			}
			if len(remote.listeners) != 2 || remote.listeners[shared] == nil || remote.listeners[specific] == nil {
				t.Fatal("应监听共享配置和网关专属配置")
			}
			delete(remote.configs, shared)
			if err := loadService(t.Context(), file, "nacos", "gateway", &cfg, WithClient(remote)); err == nil || !strings.Contains(err.Error(), SharedServiceDataID) {
				t.Fatalf("共享配置缺失后应报告 DataID，得到 %v", err)
			}
		})
	}
}

// TestServiceRPCSecurityGroup 验证服务读取合并后的凭据分组。
func TestServiceRPCSecurityGroup(t *testing.T) {
	remote := newMockNacosClient()
	remote.configs[DefaultGroup+":"+SharedServiceDataID] = "RPCSecurityGroup: BLADE_RPC\n"
	dataID := DefaultGroup + ":gateway-api.yaml"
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
