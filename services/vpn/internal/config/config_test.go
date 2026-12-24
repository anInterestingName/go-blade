// Package config 验证只读面板的固定出站范围和启停配置。
package config

import (
	"path/filepath"
	"testing"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestPanelOrigin 验证用户信息、明文协议、路径、查询和重定向片段不进入上游配置。
func TestPanelOrigin(t *testing.T) {
	for _, origin := range []string{
		"http://panel.example", "https://user:password@panel.example", "https://panel.example/api",
		"https://panel.example/%2f", "https://panel.example/?x=1", "https://panel.example/#",
		"https://panel.example:99999", "https://",
	} {
		if err := (PanelConfig{Origin: origin, CredentialsFile: "secret.json"}).Validate(); err == nil {
			t.Errorf("invalid origin accepted: %q", origin)
		}
	}
	for _, origin := range []string{"https://panel.example", "https://127.0.0.1:8443/"} {
		if err := (PanelConfig{Origin: origin, CredentialsFile: "secret.json"}).Validate(); err != nil {
			t.Errorf("valid origin rejected: %v", err)
		}
	}
	if err := (Config{}).Validate(); err != nil {
		t.Errorf("disabled configuration: %v", err)
	}
	if err := (Config{Enabled: true}).Validate(); err == nil {
		t.Error("enabled configuration without dependencies was accepted")
	}
}

// TestPanelProxyAndTimeout 验证代理只接受固定 HTTP(S) 地址和有效采样预算。
func TestPanelProxyAndTimeout(t *testing.T) {
	panel := PanelConfig{Origin: "https://panel.example", CredentialsFile: "secret.json", Timeout: 16 * time.Second}
	for _, proxy := range []string{"http://user:secret@proxy.example", "http://proxy.example/config", "socks5://proxy.example:1080"} {
		panel.ProxyURL = proxy
		if err := panel.Validate(); err == nil {
			t.Errorf("invalid proxy accepted: %q", proxy)
		}
	}
	panel.ProxyURL = "http://127.0.0.1:7890"
	if err := panel.Validate(); err != nil {
		t.Fatalf("valid proxy and timeout rejected: %v", err)
	}
	panel.Timeout = -time.Second
	if err := panel.Validate(); err == nil {
		t.Error("negative sample timeout accepted")
	}
}

// TestVPNAccountWritesRequireExplicitConfiguration 验证开启写入所需的 MySQL 和固定创建协议。
func TestVPNAccountWritesRequireExplicitConfiguration(t *testing.T) {
	var cfg Config
	cfg.Enabled, cfg.Host, cfg.Port = true, "127.0.0.1", 8894
	cfg.RpcServer.ListenOn = "127.0.0.1:9007"
	cfg.Upstreams.System.Target = "127.0.0.1:9002"
	cfg.Panel = PanelConfig{Origin: "https://panel.example", CredentialsFile: "secret.json"}
	cfg.AccountWritesEnabled = true
	if err := cfg.Validate(); err == nil {
		t.Fatal("没有账户管理时允许写入")
	}
	cfg.InventoryEnabled, cfg.DB.DSN = true, "postgres://fixture@localhost/isolated"
	if err := cfg.Validate(); err == nil {
		t.Fatal("没有固定创建协议时允许写入")
	}
	cfg.CreateProtocol = "vless"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

// TestVPNPanelStoreWithoutLegacyCredentials 验证数据库模式可在没有固定 HK 文件及允许列表为空的环境启动。
func TestVPNPanelStoreWithoutLegacyCredentials(t *testing.T) {
	var cfg Config
	cfg.Enabled, cfg.Host, cfg.Port = true, "127.0.0.1", 8894
	cfg.RpcServer.ListenOn = "127.0.0.1:9007"
	cfg.Upstreams.System.Target = "127.0.0.1:9002"
	cfg.DB.DSN = "postgres://fixture@localhost/isolated"
	cfg.PanelStore = &PanelStoreConfig{KeyFile: "keys.json", AllowedOrigins: []string{"https://panel.test:8443"}}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.PanelStore.ApprovesOrigin("https://panel.test") || cfg.PanelStore.ApprovesOrigin("https://panel.test:8443/redirect") {
		t.Fatal("面板允许列表接受了不同端口或带路径源站")
	}
	if !cfg.PanelStore.ApprovesOrigin("https://PANEL.test:8443/") {
		t.Fatal("面板允许列表拒绝了大小写或尾斜杠匹配源站")
	}
	cfg.PanelStore.AllowedOrigins = nil
	if err := cfg.Validate(); err != nil {
		t.Fatalf("允许列表为空时数据库面板模式校验失败: %v", err)
	}
	if !cfg.PanelStore.ApprovesOrigin("https://panel.test") {
		t.Fatal("允许列表为空时拒绝了合法 HTTPS 源站")
	}
	for _, invalid := range []string{"http://panel.test", "https://panel.test/api", "https://user:pass@panel.test", "https://panel.test?x=1"} {
		if cfg.PanelStore.ApprovesOrigin(invalid) {
			t.Fatalf("允许列表为空时接受了非法源站: %q", invalid)
		}
	}
	cfg.PanelStore.ProxyURL = "http://user:pass@proxy.test"
	if err := cfg.Validate(); err == nil {
		t.Fatal("允许列表为空时接受了非法代理配置")
	}
	cfg.PanelStore.ProxyURL = ""
	cfg.PanelStore.KeyFile = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("缺少密钥配置时通过了校验")
	}
}

// TestVPNCommerceFulfillmentConfig 验证接收商城履约需要业务依赖和精确租户配置。
func TestVPNCommerceFulfillmentConfig(t *testing.T) {
	var cfg Config
	cfg.Enabled, cfg.Host, cfg.Port = true, "127.0.0.1", 8894
	cfg.RpcServer.ListenOn = "127.0.0.1:9007"
	cfg.Upstreams.System.Target = "127.0.0.1:9002"
	cfg.DB.DSN = "postgres://fixture@localhost/isolated"
	cfg.InventoryEnabled = true
	cfg.PanelStore = &PanelStoreConfig{KeyFile: "keys.json", AllowedOrigins: []string{"https://panel.test"}}
	cfg.CommerceFulfillment = &CommerceFulfillmentConfig{TenantIDs: []string{"shop"}}
	if err := cfg.Validate(); err == nil {
		t.Fatal("关闭账户写入时启用了商城履约")
	}
	cfg.AccountWritesEnabled = true
	cfg.Settings = &RuntimeSettingsConfig{}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.CommerceFulfillment.TenantIDs = []string{"*"}
	if err := cfg.Validate(); err == nil {
		t.Fatal("允许了通配租户")
	}
}

// TestVPNRuntimeSettingsConfig 验证启用运行时设置校验及默认调用方标识。
func TestVPNRuntimeSettingsConfig(t *testing.T) {
	var cfg Config
	cfg.Enabled, cfg.Host, cfg.Port = true, "127.0.0.1", 8894
	cfg.RpcServer.ListenOn = "127.0.0.1:9007"
	cfg.Upstreams.System.Target = "127.0.0.1:9002"
	cfg.Panel = PanelConfig{Origin: "https://panel.example", CredentialsFile: "secret.json"}
	cfg.Settings = &RuntimeSettingsConfig{}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Settings.ResolveCaller("service-vpn") != "service-vpn" {
		t.Fatalf("expected default caller service-vpn, got %q", cfg.Settings.ResolveCaller("service-vpn"))
	}
	cfg.Settings.Caller = "custom-vpn"
	if cfg.Settings.ResolveCaller("service-vpn") != "custom-vpn" {
		t.Fatalf("expected custom caller, got %q", cfg.Settings.ResolveCaller("service-vpn"))
	}
}

// TestConfig_LoadAllEnvironmentYAMLs 验证嵌入式 BaseServiceConfig 能无损反序列化 VPN 全套环境 YAML。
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
			rendered, err := pkgconfig.RenderNacosTemplates(root, tc.env, tc.profile)
			require.NoError(t, err)
			configs := make(map[string]string, 3)
			for _, item := range rendered {
				if item.Service == "" || item.Service == "vpn" {
					configs["DEFAULT_GROUP:"+item.DataID] = item.Content
				}
			}
			client := pkgconfig.NewMemoryNacosClient(configs)
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "vpn", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "vpn-api", cfg.Name)
			require.Contains(t, []string{"0.0.0.0:9007", "127.0.0.1:9007"}, cfg.RpcServer.ListenOn)
			require.Equal(t, "nacos:///service-system", cfg.Upstreams.System.Target)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
			require.NotNil(t, cfg.PanelStore)
			require.Equal(t, "/app/secrets/panel-keyring.json", cfg.PanelStore.KeyFile)
			require.Equal(t, tc.env == "dev", cfg.Redis.IsEnabled())
		})
	}
}
