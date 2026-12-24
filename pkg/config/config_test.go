package config

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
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

func TestLoadService_LocalOnly(t *testing.T) {
	tmpDir := t.TempDir()
	yamlFile := filepath.Join(tmpDir, "app.yaml")
	content := "name: local-service\nport: 8080\n"
	if err := os.WriteFile(yamlFile, []byte(content), 0644); err != nil {
		t.Fatalf("failed to write local yaml: %v", err)
	}

	var cfg TestAppConfig
	if err := LoadServiceFromFile(context.Background(), yamlFile, "local", "app", &cfg); err != nil {
		t.Fatalf("LoadServiceFromFile local failed: %v", err)
	}

	if cfg.Name != "local-service" || cfg.Port != 8080 {
		t.Fatalf("unexpected config values: %+v", cfg)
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

func TestLoadFromNacos_SharedConfigsDeepMergeAndBackfill(t *testing.T) {
	nc := NacosConfig{
		ServerConfigs: []ServerConfig{{IPAddr: "127.0.0.1", Port: 8848}},
		ClientConfig: ClientConfig{
			NamespaceID: "dev-go",
			Username:    "nacos",
			Password:    "123456",
		},
		Group:         "DEFAULT_GROUP",
		DataID:        "gateway-api.yaml",
		SharedConfigs: []string{"blade-common.yaml"},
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
	loader := NewLoader(WithClient(mockClient))
	if err := loader.LoadFromNacos(context.Background(), nc, &cfg); err != nil {
		t.Fatalf("LoadFromNacos with sharedConfigs failed: %v", err)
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
		AccessSecret  string `json:"accessSecret"`
		JWKSURL       string `json:"jwksUrl,optional"`
		HydraAdminURL string `json:"hydraAdminUrl,optional"`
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
		Commerce struct {
			Target string `json:"target,optional"`
		} `json:"commerce,optional"`
		VPN struct {
			Target string `json:"target,optional"`
		} `json:"vpn,optional"`
	} `json:"upstreams,optional"`
}

func TestLoadService_CloudNativeEnvOverrides(t *testing.T) {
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
	t.Setenv(EnvHydraAdminURL, "http://hydra:4445")
	t.Setenv(EnvLegacyHydraAdminURL, "http://legacy-hydra:4445")
	t.Setenv(EnvOTLPEndpoint, "http://blade-jaeger.go-blade.svc.cluster.local:4318")
	t.Setenv(EnvUpstreamAuthTarget, "service-auth.go-blade.svc.cluster.local:9001")
	t.Setenv(EnvUpstreamSystemTarget, "service-system.go-blade.svc.cluster.local:9002")
	t.Setenv(EnvUpstreamDeskTarget, "service-desk.go-blade.svc.cluster.local:9003")
	t.Setenv(EnvUpstreamCommerceTarget, "service-commerce.go-blade.svc.cluster.local:9006")
	t.Setenv(EnvUpstreamVPNTarget, "service-vpn.go-blade.svc.cluster.local:9007")

	var cfg TestCloudNativeConfig
	if err := LoadServiceFromFile(context.Background(), yamlFile, "local", "system", &cfg); err != nil {
		t.Fatalf("LoadServiceFromFile local failed: %v", err)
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
	if cfg.Auth.AccessSecret != "prod-jwt-secret-32bytes-minimum!!" ||
		cfg.Auth.JWKSURL != "http://hydra:4444/.well-known/jwks.json" ||
		cfg.Auth.HydraAdminURL != "http://hydra:4445" {
		t.Fatalf("unexpected Auth env override: %+v", cfg.Auth)
	}
	if cfg.Telemetry.Endpoint != "http://blade-jaeger.go-blade.svc.cluster.local:4318" || cfg.Telemetry.Batcher != "otlphttp" {
		t.Fatalf("unexpected Telemetry env override: %+v", cfg.Telemetry)
	}
	if cfg.Upstreams.Auth.Target != "service-auth.go-blade.svc.cluster.local:9001" ||
		cfg.Upstreams.System.Target != "service-system.go-blade.svc.cluster.local:9002" ||
		cfg.Upstreams.Desk.Target != "service-desk.go-blade.svc.cluster.local:9003" ||
		cfg.Upstreams.Commerce.Target != "service-commerce.go-blade.svc.cluster.local:9006" ||
		cfg.Upstreams.VPN.Target != "service-vpn.go-blade.svc.cluster.local:9007" {
		t.Fatalf("unexpected Upstreams env override: %+v", cfg.Upstreams)
	}
}

func TestHydraAdminURLLegacyFallback(t *testing.T) {
	t.Setenv(EnvLegacyHydraAdminURL, "http://legacy-hydra:4445")
	var cfg TestCloudNativeConfig
	ApplyEnvOverrides(&cfg)
	if cfg.Auth.HydraAdminURL != "http://legacy-hydra:4445" {
		t.Fatalf("expected legacy HYDRA_ADMIN_URL fallback, got %q", cfg.Auth.HydraAdminURL)
	}
	t.Setenv(EnvHydraAdminURL, "http://preferred-hydra:4445")
	ApplyEnvOverrides(&cfg)
	if cfg.Auth.HydraAdminURL != "http://preferred-hydra:4445" {
		t.Fatalf("expected BLADE_HYDRA_ADMIN_URL precedence, got %q", cfg.Auth.HydraAdminURL)
	}
}

func TestBuildNacosConfigs_DefaultsAndOverrides(t *testing.T) {
	nc := NacosConfig{
		ClientConfig: ClientConfig{
			NamespaceID: "dev-go",
		},
		ServerConfigs: []ServerConfig{
			{IPAddr: "127.0.0.1", Port: 8848, Scheme: "http"},
		},
	}
	scs := BuildNacosServerConfigs(nc)
	if len(scs) != 1 || scs[0].IpAddr != "127.0.0.1" || scs[0].Port != 8848 || scs[0].Scheme != "http" || scs[0].ContextPath != "/nacos" {
		t.Fatalf("unexpected server configs: %+v", scs)
	}
	cc := BuildNacosClientConfig(nc, constant.WithUpdateCacheWhenEmpty(true))
	if cc.NamespaceId != "dev-go" || cc.TimeoutMs != 5000 || cc.LogLevel != "warn" || !cc.UpdateCacheWhenEmpty {
		t.Fatalf("unexpected default client config: %+v", cc)
	}
	expectedPrefix := filepath.Join(os.TempDir(), "nacos")
	if !strings.HasPrefix(cc.LogDir, expectedPrefix) || !strings.HasPrefix(cc.CacheDir, expectedPrefix) {
		t.Fatalf("expected os.TempDir()/nacos dirs, got log=%q cache=%q", cc.LogDir, cc.CacheDir)
	}
}

func TestApplyEnvOverrides_PublicEndpoints(t *testing.T) {
	type gatewayLikeConfig struct {
		Name            string `json:"name"`
		PublicEndpoints struct {
			ExposeMetrics *bool `json:"exposeMetrics,optional"`
			ExposeOpenAPI *bool `json:"exposeOpenAPI,optional"`
			ExposePing    *bool `json:"exposePing,optional"`
		} `json:"publicEndpoints,optional"`
	}

	// 1. 环境变量未设置时保持 nil，同时不含 PublicEndpoints 的普通配置安全跳过
	var plain TestAppConfig
	ApplyEnvOverrides(&plain)

	var gw gatewayLikeConfig
	ApplyEnvOverrides(&gw)
	if gw.PublicEndpoints.ExposeMetrics != nil || gw.PublicEndpoints.ExposeOpenAPI != nil || gw.PublicEndpoints.ExposePing != nil {
		t.Fatalf("expected nil pointers when env vars unset, got %+v", gw.PublicEndpoints)
	}

	// 2. 分别设置 true/false 验证 *bool 覆写
	t.Setenv(EnvGatewayExposeMetrics, "true")
	t.Setenv(EnvGatewayExposeOpenAPI, "false")
	t.Setenv(EnvGatewayExposePing, "true")

	ApplyEnvOverrides(&plain) // 必须安全跳过，不 panic
	ApplyEnvOverrides(&gw)
	if gw.PublicEndpoints.ExposeMetrics == nil || !*gw.PublicEndpoints.ExposeMetrics {
		t.Fatalf("expected ExposeMetrics=true, got %v", gw.PublicEndpoints.ExposeMetrics)
	}
	if gw.PublicEndpoints.ExposeOpenAPI == nil || *gw.PublicEndpoints.ExposeOpenAPI {
		t.Fatalf("expected ExposeOpenAPI=false, got %v", gw.PublicEndpoints.ExposeOpenAPI)
	}
	if gw.PublicEndpoints.ExposePing == nil || !*gw.PublicEndpoints.ExposePing {
		t.Fatalf("expected ExposePing=true, got %v", gw.PublicEndpoints.ExposePing)
	}

	// 3. 反向覆写为 false / true
	t.Setenv(EnvGatewayExposeMetrics, "false")
	t.Setenv(EnvGatewayExposeOpenAPI, "true")
	t.Setenv(EnvGatewayExposePing, "false")
	ApplyEnvOverrides(&gw)
	if gw.PublicEndpoints.ExposeMetrics == nil || *gw.PublicEndpoints.ExposeMetrics {
		t.Fatalf("expected ExposeMetrics=false, got %v", gw.PublicEndpoints.ExposeMetrics)
	}
	if gw.PublicEndpoints.ExposeOpenAPI == nil || !*gw.PublicEndpoints.ExposeOpenAPI {
		t.Fatalf("expected ExposeOpenAPI=true, got %v", gw.PublicEndpoints.ExposeOpenAPI)
	}
	if gw.PublicEndpoints.ExposePing == nil || *gw.PublicEndpoints.ExposePing {
		t.Fatalf("expected ExposePing=false, got %v", gw.PublicEndpoints.ExposePing)
	}
}

func TestLoadFromNacos_StrictModePublicEndpointsEnvOverrides(t *testing.T) {
	type gatewayStrictConfig struct {
		Name            string      `json:"name"`
		Port            int         `json:"port"`
		Nacos           NacosConfig `json:"nacos,optional"`
		PublicEndpoints struct {
			ExposeMetrics *bool `json:"exposeMetrics,optional"`
			ExposeOpenAPI *bool `json:"exposeOpenAPI,optional"`
			ExposePing    *bool `json:"exposePing,optional"`
		} `json:"publicEndpoints,optional"`
	}

	remote := newMockNacosClient()
	remote.configs[DefaultGroup+":blade-common-prod.yaml"] = "Port: 8080\n"
	remote.configs[DefaultGroup+":gateway-api-prod.yaml"] = "Name: gateway-api\nPort: 8080\n"
	remote.configs[DefaultGroup+":other-api-prod.yaml"] = "Name: other-api\nPort: 8081\n"

	bootstrap := writeServiceConfig(t, sharedBootstrap)
	t.Setenv(EnvAppEnv, "")
	t.Setenv(EnvGatewayExposeMetrics, "true")
	t.Setenv(EnvGatewayExposeOpenAPI, "false")
	t.Setenv(EnvGatewayExposePing, "true")

	var gw gatewayStrictConfig
	if err := loadService(t.Context(), bootstrap, "nacos", "gateway", &gw, WithClient(remote)); err != nil {
		t.Fatalf("loadService gateway strict failed: %v", err)
	}
	if gw.PublicEndpoints.ExposeMetrics == nil || !*gw.PublicEndpoints.ExposeMetrics {
		t.Fatalf("expected strict mode ExposeMetrics=true, got %v", gw.PublicEndpoints.ExposeMetrics)
	}
	if gw.PublicEndpoints.ExposeOpenAPI == nil || *gw.PublicEndpoints.ExposeOpenAPI {
		t.Fatalf("expected strict mode ExposeOpenAPI=false, got %v", gw.PublicEndpoints.ExposeOpenAPI)
	}
	if gw.PublicEndpoints.ExposePing == nil || !*gw.PublicEndpoints.ExposePing {
		t.Fatalf("expected strict mode ExposePing=true, got %v", gw.PublicEndpoints.ExposePing)
	}

	// 空/无效布尔值不应覆盖或报错；不含 PublicEndpoints 的服务应安全跳过。
	t.Setenv(EnvGatewayExposeMetrics, "  ")
	t.Setenv(EnvGatewayExposeOpenAPI, "not-a-bool")
	gw = gatewayStrictConfig{}
	if err := loadService(t.Context(), bootstrap, "nacos", "gateway", &gw, WithClient(remote)); err != nil {
		t.Fatalf("loadService gateway strict blank/invalid env failed: %v", err)
	}
	if gw.PublicEndpoints.ExposeMetrics != nil || gw.PublicEndpoints.ExposeOpenAPI != nil {
		t.Fatalf("expected blank/invalid bool env vars ignored, got %+v", gw.PublicEndpoints)
	}
	if gw.PublicEndpoints.ExposePing == nil || !*gw.PublicEndpoints.ExposePing {
		t.Fatalf("expected ExposePing=true preserved, got %v", gw.PublicEndpoints.ExposePing)
	}

	var other TestAppConfig
	if err := loadService(t.Context(), bootstrap, "nacos", "other", &other, WithClient(remote)); err != nil {
		t.Fatalf("loadService non-gateway strict failed: %v", err)
	}
}
