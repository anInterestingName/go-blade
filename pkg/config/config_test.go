package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// mockNacosClient 是用于测试的内存 NacosClient 实现。
type mockNacosClient struct {
	configs   map[string]string
	listeners map[string]func(namespace, group, dataId, data string)
}

func newMockNacosClient() *mockNacosClient {
	return &mockNacosClient{
		configs:   make(map[string]string),
		listeners: make(map[string]func(namespace, group, dataId, data string)),
	}
}

func (m *mockNacosClient) GetConfig(param vo.ConfigParam) (string, error) {
	key := fmt.Sprintf("%s:%s", param.Group, param.DataId)
	val, ok := m.configs[key]
	if !ok {
		return "", fmt.Errorf("config not found for key: %s", key)
	}
	return val, nil
}

func (m *mockNacosClient) ListenConfig(param vo.ConfigParam) error {
	key := fmt.Sprintf("%s:%s", param.Group, param.DataId)
	m.listeners[key] = param.OnChange
	return nil
}

func (m *mockNacosClient) CancelListenConfig(param vo.ConfigParam) error {
	key := fmt.Sprintf("%s:%s", param.Group, param.DataId)
	delete(m.listeners, key)
	return nil
}

type TestAppConfig struct {
	Name  string      `json:"name"`
	Port  int         `json:"port"`
	Nacos NacosConfig `json:"nacos,optional"`
}

func (c TestAppConfig) GetNacos() NacosConfig {
	return c.Nacos
}

func TestLoadConfig_LocalOnly(t *testing.T) {
	tmpDir := t.TempDir()
	yamlFile := filepath.Join(tmpDir, "app.yaml")
	content := "name: local-service\nport: 8080\n"
	if err := os.WriteFile(yamlFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write local yaml: %v", err)
	}

	var cfg TestAppConfig
	if err := LoadConfig(context.Background(), yamlFile, &cfg); err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.Name != "local-service" || cfg.Port != 8080 {
		t.Fatalf("unexpected config values: %+v", cfg)
	}
}

func TestLoadConfig_NacosOverride(t *testing.T) {
	tmpDir := t.TempDir()
	yamlFile := filepath.Join(tmpDir, "app.yaml")
	// 本地配置仅包含 nacos 连接信息与默认 name
	localYaml := `
name: local-service
port: 8080
nacos:
  dataId: test-service.yaml
  group: DEFAULT_GROUP
  serverConfigs:
    - ipAddr: 127.0.0.1
      port: 8848
`
	if err := os.WriteFile(yamlFile, []byte(localYaml), 0644); err != nil {
		t.Fatalf("failed to write local yaml: %v", err)
	}

	mockClient := newMockNacosClient()
	mockClient.configs["DEFAULT_GROUP:test-service.yaml"] = `
name: nacos-remote-service
port: 9090
`

	var cfg TestAppConfig
	err := LoadConfig(context.Background(), yamlFile, &cfg, WithClient(mockClient))
	if err != nil {
		t.Fatalf("LoadConfig with nacos override failed: %v", err)
	}

	if cfg.Name != "nacos-remote-service" || cfg.Port != 9090 {
		t.Fatalf("expected remote values, got: %+v", cfg)
	}
}

func TestListenConfig(t *testing.T) {
	mockClient := newMockNacosClient()
	loader := NewLoader(WithClient(mockClient))

	nc := NacosConfig{
		DataID: "dynamic.yaml",
		Group:  "DEFAULT_GROUP",
	}

	var triggeredData string
	err := loader.ListenConfig(nc, func(namespace, group, dataId, data string) {
		triggeredData = data
	})
	if err != nil {
		t.Fatalf("ListenConfig failed: %v", err)
	}

	listenerKey := "DEFAULT_GROUP:dynamic.yaml"
	fn, ok := mockClient.listeners[listenerKey]
	if !ok {
		t.Fatalf("listener was not registered")
	}

	// 模拟 Nacos 推送新配置
	newContent := "logLevel: debug"
	fn("public", "DEFAULT_GROUP", "dynamic.yaml", newContent)

	if triggeredData != newContent {
		t.Fatalf("listener callback did not receive expected data, got: %s", triggeredData)
	}
}

func TestLoadConfig_DetectNacosFromEnv(t *testing.T) {
	// 设置测试环境变量
	t.Setenv(EnvNacosAddr, "127.0.0.1:8848")
	t.Setenv(EnvNacosNamespace, "test-ns")
	t.Setenv(EnvNacosGroup, "TEST_GROUP")
	t.Setenv(EnvNacosDataID, "custom-app.yaml")

	mockClient := newMockNacosClient()
	mockClient.configs["TEST_GROUP:custom-app.yaml"] = `
name: env-loaded-service
port: 7070
`

	var cfg TestAppConfig
	// 即使没有本地文件，也可以直接从环境变量探测到的 Nacos 拉取
	err := LoadConfig(context.Background(), "", &cfg, WithClient(mockClient))
	if err != nil {
		t.Fatalf("LoadConfig from env nacos failed: %v", err)
	}

	if cfg.Name != "env-loaded-service" || cfg.Port != 7070 {
		t.Fatalf("unexpected values from env nacos: %+v", cfg)
	}
}

func TestLoadConfig_DetectNacosFromEnv_InferDataID(t *testing.T) {
	// 未指定 NACOS_DATA_ID 时，根据目标结构体或文件名自动推导
	t.Setenv(EnvNacosHost, "127.0.0.1")
	t.Setenv(EnvNacosPort, "8848")

	mockClient := newMockNacosClient()
	mockClient.configs["DEFAULT_GROUP:auth-service.yaml"] = `
name: inferred-auth-service
port: 6060
`

	var cfg TestAppConfig
	// 传入虚拟文件路径 etc/auth-service.yaml，即使文件不存在，也能推导出 auth-service.yaml 并成功拉取 Nacos 配置
	err := LoadConfig(context.Background(), "etc/auth-service.yaml", &cfg, WithClient(mockClient))
	if err != nil {
		t.Fatalf("LoadConfig with inferred dataId failed: %v", err)
	}

	if cfg.Name != "inferred-auth-service" || cfg.Port != 6060 {
		t.Fatalf("unexpected values from inferred dataId: %+v", cfg)
	}
}

func TestLoadConfig_DetectNacos_FallbackToLocal(t *testing.T) {
	// 当设置了 Nacos 环境变量但 Nacos 中不存在该配置时，平滑回退到本地已有的 yaml 文件
	t.Setenv(EnvNacosHost, "127.0.0.1")
	t.Setenv(EnvNacosDataID, "not-exist.yaml")

	mockClient := newMockNacosClient()

	tmpDir := t.TempDir()
	yamlFile := filepath.Join(tmpDir, "local-fallback.yaml")
	content := "name: local-fallback-service\nport: 5050\n"
	if err := os.WriteFile(yamlFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write local yaml: %v", err)
	}

	var cfg TestAppConfig
	err := LoadConfig(context.Background(), yamlFile, &cfg, WithClient(mockClient))
	if err != nil {
		t.Fatalf("LoadConfig fallback failed: %v", err)
	}

	if cfg.Name != "local-fallback-service" || cfg.Port != 5050 {
		t.Fatalf("expected fallback to local config, got: %+v", cfg)
	}
}

type TestMicroserviceConfig struct {
	Name  string      `json:"name"`
	Port  int         `json:"port"`
	Nacos NacosConfig `json:"nacos,optional"`
	Auth  struct {
		AccessSecret string   `json:"accessSecret"`
		Whitelist    []string `json:"whitelist,optional"`
	} `json:"auth"`
	Redis struct {
		Host string `json:"host"`
		Pass string `json:"pass,optional"`
	} `json:"redis"`
}

func (c TestMicroserviceConfig) GetNacos() NacosConfig {
	return c.Nacos
}

func TestLoadConfig_SharedConfigsDeepMergeAndBackfill(t *testing.T) {
	tmpDir := t.TempDir()
	// 本地仅提供薄层引导配置（故意省略 Port、Auth、Redis 等必填项，验证不会被本地必填项校验阻断）
	bootstrapYaml := `
Name: gateway-api
Nacos:
  ServerConfigs:
    - IPAddr: 127.0.0.1
      Port: 8848
  ClientConfig:
    NamespaceID: dev-go
    Username: nacos
    Password: "123456"
  Group: DEFAULT_GROUP
  DataID: gateway-api.yaml
  SharedConfigs:
    - blade-common.yaml
`
	yamlFile := filepath.Join(tmpDir, "gateway.yaml")
	if err := os.WriteFile(yamlFile, []byte(bootstrapYaml), 0644); err != nil {
		t.Fatalf("failed to write bootstrap yaml: %v", err)
	}

	mockClient := newMockNacosClient()
	// 公共配置：提供 Redis 与 Auth.AccessSecret，以及一个将被服务专属配置覆盖的默认 Port
	mockClient.configs["DEFAULT_GROUP:blade-common.yaml"] = `
Port: 8000
Auth:
  AccessSecret: shared-jwt-secret-key-32bytes!!
Redis:
  Host: 127.0.0.1:6379
  Pass: shared-redis-pass
`
	// 服务专属配置：提供 Name、专属 Port: 8080 以及 Auth.Whitelist（不能冲掉公共的 Auth.AccessSecret）
	mockClient.configs["DEFAULT_GROUP:gateway-api.yaml"] = `
Name: gateway-api
Port: 8080
Auth:
  Whitelist:
    - /blade-auth/oauth/token
    - /ping
`

	var cfg TestMicroserviceConfig
	if err := LoadConfig(context.Background(), yamlFile, &cfg, WithClient(mockClient)); err != nil {
		t.Fatalf("LoadConfig with sharedConfigs failed: %v", err)
	}

	if cfg.Name != "gateway-api" || cfg.Port != 8080 {
		t.Fatalf("expected service-specific Name and Port override, got Name=%s Port=%d", cfg.Name, cfg.Port)
	}
	if cfg.Auth.AccessSecret != "shared-jwt-secret-key-32bytes!!" {
		t.Fatalf("expected shared Auth.AccessSecret preserved after deep merge, got %q", cfg.Auth.AccessSecret)
	}
	if len(cfg.Auth.Whitelist) != 2 || cfg.Auth.Whitelist[0] != "/blade-auth/oauth/token" {
		t.Fatalf("expected service-specific Auth.Whitelist merged, got %+v", cfg.Auth.Whitelist)
	}
	if cfg.Redis.Host != "127.0.0.1:6379" || cfg.Redis.Pass != "shared-redis-pass" {
		t.Fatalf("expected shared Redis config loaded, got %+v", cfg.Redis)
	}
	// 验证引导阶段的 Nacos 连接参数已自动回填至 cfg.Nacos，保障服务注册与发现可用
	if len(cfg.Nacos.ServerConfigs) != 1 || cfg.Nacos.ServerConfigs[0].IPAddr != "127.0.0.1" {
		t.Fatalf("expected bootstrap Nacos.ServerConfigs backfilled, got %+v", cfg.Nacos.ServerConfigs)
	}
	if cfg.Nacos.ClientConfig.NamespaceID != "dev-go" || cfg.Nacos.ClientConfig.Username != "nacos" {
		t.Fatalf("expected bootstrap Nacos.ClientConfig backfilled, got %+v", cfg.Nacos.ClientConfig)
	}
	if len(cfg.Nacos.SharedConfigs) != 1 || cfg.Nacos.SharedConfigs[0] != "blade-common.yaml" {
		t.Fatalf("expected bootstrap Nacos.SharedConfigs backfilled, got %+v", cfg.Nacos.SharedConfigs)
	}
}

func TestLoadConfig_EnvSharedDataIDsAndAutoApiSuffix(t *testing.T) {
	t.Setenv(EnvNacosAddr, "127.0.0.1:8848")
	t.Setenv(EnvNacosNamespace, "dev-go")
	t.Setenv(EnvNacosSharedDataIDs, "blade-common, extra-shared.yaml")

	mockClient := newMockNacosClient()
	mockClient.configs["DEFAULT_GROUP:blade-common.yaml"] = `
Auth:
  AccessSecret: common-secret
Redis:
  Host: 127.0.0.1:6379
  Pass: init-pass
`
	mockClient.configs["DEFAULT_GROUP:extra-shared.yaml"] = `
Redis:
  Pass: overridden-shared-pass
`
	// 文件名为 etc/gateway.yaml，自动推导命中 gateway-api.yaml
	mockClient.configs["DEFAULT_GROUP:gateway-api.yaml"] = `
Name: gateway-api
Port: 8080
`

	var cfg TestMicroserviceConfig
	if err := LoadConfig(context.Background(), "etc/gateway.yaml", &cfg, WithClient(mockClient)); err != nil {
		t.Fatalf("LoadConfig from env with shared data IDs failed: %v", err)
	}

	if cfg.Name != "gateway-api" || cfg.Port != 8080 {
		t.Fatalf("unexpected Name/Port: %+v", cfg)
	}
	if cfg.Auth.AccessSecret != "common-secret" {
		t.Fatalf("unexpected Auth.AccessSecret: %s", cfg.Auth.AccessSecret)
	}
	if cfg.Redis.Host != "127.0.0.1:6379" || cfg.Redis.Pass != "overridden-shared-pass" {
		t.Fatalf("unexpected Redis after multi-shared merge: %+v", cfg.Redis)
	}
	if cfg.Nacos.ClientConfig.NamespaceID != "dev-go" || cfg.Nacos.DataID != "gateway-api.yaml" {
		t.Fatalf("expected env Nacos backfilled, got: %+v", cfg.Nacos)
	}
}

func TestListenConfig_WithSharedConfigs(t *testing.T) {
	mockClient := newMockNacosClient()
	loader := NewLoader(WithClient(mockClient))

	nc := NacosConfig{
		DataID:        "auth-api.yaml",
		Group:         "DEFAULT_GROUP",
		SharedConfigs: []string{"blade-common.yaml"},
	}

	var changedIDs []string
	err := loader.ListenConfig(nc, func(namespace, group, dataId, data string) {
		changedIDs = append(changedIDs, dataId)
	})
	if err != nil {
		t.Fatalf("ListenConfig with SharedConfigs failed: %v", err)
	}

	for _, expectedKey := range []string{"DEFAULT_GROUP:blade-common.yaml", "DEFAULT_GROUP:auth-api.yaml"} {
		fn, ok := mockClient.listeners[expectedKey]
		if !ok {
			t.Fatalf("expected listener registered for %s", expectedKey)
		}
		fn("dev-go", "DEFAULT_GROUP", expectedKey, "updated: true")
	}

	if len(changedIDs) != 2 {
		t.Fatalf("expected 2 listener callbacks, got %d", len(changedIDs))
	}

	if err := loader.CancelListenConfig(nc); err != nil {
		t.Fatalf("CancelListenConfig failed: %v", err)
	}
	if len(mockClient.listeners) != 0 {
		t.Fatalf("expected all listeners canceled, remaining: %d", len(mockClient.listeners))
	}
}

type TestCloudNativeConfig struct {
	Name      string `json:"name"`
	Host      string `json:"host,optional"`
	Port      int    `json:"port"`
	Telemetry struct {
		Name     string `json:"name,optional"`
		Endpoint string `json:"endpoint,optional"`
		Batcher  string `json:"batcher,optional"`
	} `json:"telemetry,optional"`
	RpcServer struct {
		ListenOn string `json:"listenOn,optional"`
	} `json:"rpcServer,optional"`
	Auth struct {
		AccessSecret string `json:"accessSecret"`
		JWKSURL      string `json:"jwksUrl,optional"`
	} `json:"auth"`
	Redis struct {
		Host string `json:"host"`
		Pass string `json:"pass,optional"`
		Type string `json:"type,optional"`
	} `json:"redis"`
	DB struct {
		DSN string `json:"dsn,optional"`
	} `json:"db,optional"`
	MQ struct {
		Driver string `json:"driver,optional"`
		Kafka  struct {
			Brokers []string `json:"brokers,optional"`
		} `json:"kafka,optional"`
	} `json:"mq,optional"`
	Upstreams struct {
		Auth struct {
			Target string `json:"target,optional"`
		} `json:"auth,optional"`
		System struct {
			Target string `json:"target,optional"`
		} `json:"system,optional"`
		Desk struct {
			Target string `json:"target,optional"`
		} `json:"desk,optional"`
	} `json:"upstreams,optional"`
}

func TestLoadConfig_CloudNativeEnvOverrides(t *testing.T) {
	tmpDir := t.TempDir()
	yamlFile := filepath.Join(tmpDir, "service.yaml")
	localYaml := `
Name: system-api
Host: 0.0.0.0
Port: 8889
Telemetry:
  Name: service-system
  Endpoint: http://127.0.0.1:14268/api/traces
  Batcher: jaeger
RpcServer:
  ListenOn: 0.0.0.0:9002
Auth:
  AccessSecret: local-dev-secret
Redis:
  Host: 127.0.0.1:6379
  Pass: ""
DB:
  DSN: postgres://dev@localhost/blade
MQ:
  Driver: auto
Upstreams:
  Auth:
    Target: 127.0.0.1:9001
`
	if err := os.WriteFile(yamlFile, []byte(localYaml), 0644); err != nil {
		t.Fatalf("failed to write local yaml: %v", err)
	}

	t.Setenv(EnvServicePort, "18889")
	t.Setenv(EnvRPCListenOn, "0.0.0.0:19002")
	t.Setenv(EnvDatabaseDSN, "postgres://production@db.example/blade")
	t.Setenv(EnvRedisHost, "blade-redis.go-blade.svc.cluster.local")
	t.Setenv(EnvRedisPass, "prod-redis-pass")
	t.Setenv(EnvMQDriver, "kafka")
	t.Setenv(EnvKafkaBrokers, "kafka-1:9092, kafka-2:9092")
	t.Setenv(EnvJWTAccessSecret, "prod-jwt-secret-32bytes-minimum!!")
	t.Setenv(EnvJWKSURL, "http://hydra:4444/.well-known/jwks.json")
	t.Setenv(EnvOTLPEndpoint, "http://blade-jaeger.go-blade.svc.cluster.local:4318")
	t.Setenv(EnvUpstreamAuthTarget, "service-auth.go-blade.svc.cluster.local:9001")
	t.Setenv(EnvUpstreamSystemTarget, "service-system.go-blade.svc.cluster.local:9002")
	t.Setenv(EnvUpstreamDeskTarget, "service-desk.go-blade.svc.cluster.local:9003")

	var cfg TestCloudNativeConfig
	if err := LoadConfig(context.Background(), yamlFile, &cfg); err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.Port != 18889 || cfg.RpcServer.ListenOn != "0.0.0.0:19002" {
		t.Fatalf("expected port/rpc override, got port=%d rpc=%s", cfg.Port, cfg.RpcServer.ListenOn)
	}
	if cfg.DB.DSN != "postgres://production@db.example/blade" {
		t.Fatalf("unexpected DB env override: %+v", cfg.DB)
	}
	if cfg.Redis.Host != "blade-redis.go-blade.svc.cluster.local:6379" || cfg.Redis.Pass != "prod-redis-pass" {
		t.Fatalf("unexpected Redis env override: %+v", cfg.Redis)
	}
	if cfg.MQ.Driver != "kafka" || len(cfg.MQ.Kafka.Brokers) != 2 || cfg.MQ.Kafka.Brokers[1] != "kafka-2:9092" {
		t.Fatalf("unexpected MQ/Kafka env override: %+v", cfg.MQ)
	}
	if cfg.Auth.AccessSecret != "prod-jwt-secret-32bytes-minimum!!" || cfg.Auth.JWKSURL != "http://hydra:4444/.well-known/jwks.json" {
		t.Fatalf("unexpected Auth env override: %+v", cfg.Auth)
	}
	if cfg.Telemetry.Endpoint != "http://blade-jaeger.go-blade.svc.cluster.local:4318" || cfg.Telemetry.Batcher != "otlphttp" {
		t.Fatalf("unexpected Telemetry env override: %+v", cfg.Telemetry)
	}
	if cfg.Upstreams.Auth.Target != "service-auth.go-blade.svc.cluster.local:9001" ||
		cfg.Upstreams.System.Target != "service-system.go-blade.svc.cluster.local:9002" ||
		cfg.Upstreams.Desk.Target != "service-desk.go-blade.svc.cluster.local:9003" {
		t.Fatalf("unexpected Upstreams env override: %+v", cfg.Upstreams)
	}
}
