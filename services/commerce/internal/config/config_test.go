// Package config 验证商城密钥文件装配与冲突保护。
package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/rpc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
)

// TestValidatePlainRPC 验证无证书配置可以启动，必需依赖及可选资料地址仍需完整。
func TestValidatePlainRPC(t *testing.T) {
	c := Config{OperatingTenantID: "shop"}
	c.DB.DSN = "postgres://fixture@localhost/isolated"
	c.RpcServer.ListenOn = "127.0.0.1:9006"
	c.System.Target = "127.0.0.1:9002"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Resource = &rpc.ClientConfig{Target: "127.0.0.1:9004"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Resource = &rpc.ClientConfig{}
	if err := c.Validate(); err == nil {
		t.Fatal("empty Resource target accepted")
	}
}

// TestFulfillmentProviderConfig 验证注册配置使用显式租户授权，销售默认关闭。
func TestFulfillmentProviderConfig(t *testing.T) {
	var c Config
	raw := []byte("Name: commerce\nPort: 8086\nOperatingTenantID: shop\nDB: {DSN: postgres://fixture@localhost/isolated}\nRpcServer: {ListenOn: '127.0.0.1:9006'}\nSystem: {Target: '127.0.0.1:9002'}\nFulfillmentProviders:\n  membership:\n    Name: 会员\n    RPC: {Target: '127.0.0.1:9018'}\n    TenantIDs: [shop]\n")
	if err := conf.LoadFromYamlBytes(raw, &c); err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	provider := c.FulfillmentProviders["membership"]
	if provider.SalesEnabled || provider.Name != "会员" || provider.RPC.Target == "" {
		t.Fatal("unexpected provider configuration")
	}
	provider.TenantIDs = nil
	c.FulfillmentProviders["membership"] = provider
	if err := c.Validate(); err == nil {
		t.Fatal("provider without explicit tenant accepted")
	}
}

// TestLoadCardKeyring 验证单独读取密钥文件，不覆盖已配置密钥，也不接受缺失文件。
func TestLoadCardKeyring(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.yaml")
	if err := os.WriteFile(path, []byte("CardActiveKeyVersion: v1\nCardKeys: {v1: fake-encryption-value}\nCardHashKey: fake-hash-value\n"), 0600); err != nil {
		t.Fatal(err)
	}
	configured := Config{CardKeyringFile: path}
	if err := configured.LoadCardKeyring(); err != nil {
		t.Fatal(err)
	}
	if configured.CardActiveKeyVersion != "v1" || configured.CardKeys["v1"] != "fake-encryption-value" || configured.CardHashKey != "fake-hash-value" {
		t.Fatal("keyring fields were not loaded")
	}
	for _, invalid := range []Config{{CardKeyringFile: path, CardHashKey: "inline"}, {CardKeyringFile: path + ".missing"}} {
		if err := invalid.LoadCardKeyring(); err == nil {
			t.Fatal("invalid keyring configuration accepted")
		}
	}
}

// TestInlinePaymentKeyringYAMLAndMutualExclusion 验证 Nacos 合并后可解析内联支付密钥环，且拒绝与文件模式混用。
func TestInlinePaymentKeyringYAMLAndMutualExclusion(t *testing.T) {
	shared := "DB:\n  Driver: postgres\n  DSN: postgres://fixture@localhost/isolated\n"
	service := "Name: commerce-api\nPort: 8893\nOperatingTenantID: '000000'\nRpcServer:\n  ListenOn: '127.0.0.1:9006'\nSystem:\n  Target: '127.0.0.1:9002'\nPaymentKeyring:\n  Active: K2_v1\n  Keys:\n    k1: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n    K2_v1: BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB=\n"
	merged, err := pkgconfig.MergeYAMLConfigs(shared, service)
	if err != nil {
		t.Fatal(err)
	}
	var c Config
	if err := conf.LoadConfigFromYamlBytes(merged, &c); err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.PaymentKeyring == nil || c.PaymentKeyring.Active != "K2_v1" || len(c.PaymentKeyring.Keys) != 2 || c.PaymentKeyring.Keys["k1"] == "" || c.PaymentKeyring.Keys["K2_v1"] == "" {
		t.Fatalf("unexpected inline payment keyring: %+v", c.PaymentKeyring)
	}
	c.PaymentKeyringFile = "/run/commerce/payment-keyring.yaml"
	if err := c.Validate(); err == nil {
		t.Fatal("combined payment keyring file and inline keyring accepted")
	}
}

// TestDeskUpstreamConfigAndNacosDefaults 验证 Desk 上游在单机可选与 Nacos 自动装配/显式关闭下的行为。
func TestDeskUpstreamConfigAndNacosDefaults(t *testing.T) {
	c := Config{OperatingTenantID: "shop"}
	c.DB.DSN = "postgres://fixture@localhost/isolated"
	c.RpcServer.ListenOn = "127.0.0.1:9006"
	c.System.Target = "127.0.0.1:9002"
	c.Desk = &rpc.ClientConfig{}
	if err := c.Validate(); err == nil {
		t.Fatal("empty Desk target accepted")
	}

	c.Desk = nil
	c.ConfigureNacosUpstreams()
	if c.Desk == nil || c.Desk.Target != "nacos:///service-desk" {
		t.Fatalf("expected Nacos default desk target, got %+v", c.Desk)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}

	disabled := false
	c.Desk = &rpc.ClientConfig{Enabled: &disabled, Timeout: 2000}
	c.ConfigureNacosUpstreams()
	if c.Desk != nil {
		t.Fatalf("expected disabled Desk upstream to be cleared, got %+v", c.Desk)
	}
}

// TestResourceUpstreamConfigAndNacosDefaults 验证 Resource 上游在 Nacos 模式下默认自动装配，并支持显式关闭。
func TestResourceUpstreamConfigAndNacosDefaults(t *testing.T) {
	c := Config{OperatingTenantID: "shop"}
	c.DB.DSN = "postgres://fixture@localhost/isolated"
	c.RpcServer.ListenOn = "127.0.0.1:9006"
	c.System.Target = "127.0.0.1:9002"
	c.Resource = &rpc.ClientConfig{}
	if err := c.Validate(); err == nil {
		t.Fatal("empty Resource target accepted")
	}

	c.Resource = nil
	c.ConfigureNacosUpstreams()
	if c.Resource == nil || c.Resource.Target != "nacos:///service-resource" {
		t.Fatalf("expected Nacos default resource target, got %+v", c.Resource)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}

	disabled := false
	c.Resource = &rpc.ClientConfig{Enabled: &disabled, Timeout: 2000}
	c.ConfigureNacosUpstreams()
	if c.Resource != nil {
		t.Fatalf("expected disabled Resource upstream to be cleared, got %+v", c.Resource)
	}
}

// TestConfig_LoadAllEnvironmentYAMLs 验证嵌入式 BaseServiceConfig/RPCServiceConfig 能无损反序列化商城全套环境 YAML。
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
			svcRaw, err := os.ReadFile(filepath.Join(root, tc.env, "commerce-api-"+tc.profile+".yaml"))
			require.NoError(t, err)
			client := pkgconfig.NewMemoryNacosClient(map[string]string{
				"DEFAULT_GROUP:blade-common-" + tc.profile + ".yaml": string(commonRaw),
				"DEFAULT_GROUP:commerce-api-" + tc.profile + ".yaml": string(svcRaw),
			})
			var cfg Config
			err = pkgconfig.LoadServiceFromFile(t.Context(), filepath.Join(root, tc.bootstrap), "nacos", "commerce", &cfg, pkgconfig.WithClient(client))
			require.NoError(t, err)
			require.Equal(t, "commerce-api", cfg.Name)
			require.Contains(t, []string{"0.0.0.0:9006", "127.0.0.1:9006"}, cfg.RpcServer.ListenOn)
			require.Equal(t, "nacos:///service-system", cfg.System.Target)
			require.NotNil(t, cfg.Resource)
			require.Equal(t, "nacos:///service-resource", cfg.Resource.Target)
			require.NotEmpty(t, cfg.GetNacos().ServerConfigs)
			require.True(t, cfg.BackgroundJobs.IsUserAccountSyncEnabled())
			require.Equal(t, 60*time.Second, cfg.BackgroundJobs.UserAccountSyncInterval())
			require.True(t, cfg.BackgroundJobs.IsReconciliationEnabled())
			require.Equal(t, time.Hour, cfg.BackgroundJobs.ReconciliationInterval())
			require.True(t, cfg.BackgroundJobs.IsRefundNotifyCompensateEnabled())
			require.Equal(t, 2*time.Minute, cfg.BackgroundJobs.RefundNotifyCompensateInterval())
			require.Equal(t, job.RiverSchemaCommerce, cfg.BackgroundJobs.EffectiveRiverSchema())
			require.Equal(t, int32(8), cfg.BackgroundJobs.RiverMaxConns)
			require.Equal(t, int32(1), cfg.BackgroundJobs.RiverMinConns)
			require.Equal(t, 4, cfg.BackgroundJobs.EffectiveRiverMaxWorkers())
			require.NotNil(t, cfg.OutboxCleanup.Enabled)
			require.False(t, cfg.OutboxCleanup.IsEnabled())
			require.Equal(t, 7*24*time.Hour, cfg.OutboxCleanup.Retention())
			require.NoError(t, cfg.Validate())
		})
	}
}

// TestOutboxCleanupConfig_DefaultsAndYAML 验证商城发件箱清理默认关闭（同库防重扫）并支持独立库显式开启。
func TestOutboxCleanupConfig_DefaultsAndYAML(t *testing.T) {
	var def OutboxCleanupConfig
	require.False(t, def.IsEnabled())
	require.Equal(t, time.Hour, def.Interval())
	require.Equal(t, 7*24*time.Hour, def.Retention())
	require.Equal(t, 500, def.EffectiveBatchSize())
	require.Equal(t, 20, def.EffectiveMaxBatches())
	require.Equal(t, 10*time.Minute, def.AlertPendingAge())

	raw := []byte(`Name: commerce-api
Port: 8893
OperatingTenantID: "000000"
DB:
  DSN: postgres://fixture@localhost/isolated
RpcServer:
  ListenOn: "127.0.0.1:9006"
System:
  Target: "127.0.0.1:9002"
OutboxCleanup:
  Enabled: true
  IntervalSeconds: 900
  RetentionDays: 14
  BatchSize: 99999
  MaxBatchesPerRun: 12
  AlertPendingAgeSeconds: 180
`)
	var parsed Config
	require.NoError(t, conf.LoadFromYamlBytes(raw, &parsed))
	require.NoError(t, parsed.Validate())
	require.True(t, parsed.OutboxCleanup.IsEnabled())
	require.Equal(t, 15*time.Minute, parsed.OutboxCleanup.Interval())
	require.Equal(t, 14*24*time.Hour, parsed.OutboxCleanup.Retention())
	require.Equal(t, 5000, parsed.OutboxCleanup.EffectiveBatchSize())
	require.Equal(t, 12, parsed.OutboxCleanup.EffectiveMaxBatches())
	require.Equal(t, 3*time.Minute, parsed.OutboxCleanup.AlertPendingAge())
	mqCfg := parsed.OutboxCleanup.ToMQConfig("commerce")
	require.True(t, mqCfg.IsEnabled())
	require.Equal(t, "commerce", mqCfg.EffectiveServiceName())
}

// TestBackgroundJobsConfig_DefaultsOverridesAndValidation 验证商城后台周期任务配置零值默认、显式关闭/覆写及非法 Schema 拦截。
func TestBackgroundJobsConfig_DefaultsOverridesAndValidation(t *testing.T) {
	var def BackgroundJobsConfig
	require.True(t, def.IsUserAccountSyncEnabled())
	require.Equal(t, 60*time.Second, def.UserAccountSyncInterval())
	require.True(t, def.IsReconciliationEnabled())
	require.Equal(t, time.Hour, def.ReconciliationInterval())
	require.True(t, def.IsRefundNotifyCompensateEnabled())
	require.Equal(t, 2*time.Minute, def.RefundNotifyCompensateInterval())
	require.Equal(t, job.RiverSchemaCommerce, def.EffectiveRiverSchema())
	require.Equal(t, job.DefaultRiverMaxWorkers, def.EffectiveRiverMaxWorkers())
	require.Empty(t, def.PGXPoolOptions())

	raw := []byte(`Name: commerce-api
Port: 8893
OperatingTenantID: "000000"
DB:
  DSN: postgres://fixture@localhost/isolated
RpcServer:
  ListenOn: "127.0.0.1:9006"
System:
  Target: "127.0.0.1:9002"
BackgroundJobs:
  UserAccountSyncEnabled: false
  UserAccountSyncIntervalSeconds: 90
  ReconciliationEnabled: false
  ReconciliationIntervalSeconds: 1800
  RefundNotifyCompensateEnabled: false
  RefundNotifyCompensateIntervalSeconds: 300
  RiverSchema: river_commerce_custom
  RiverMaxConns: 6
  RiverMinConns: 2
  RiverMaxWorkers: 8
`)
	var parsed Config
	require.NoError(t, conf.LoadFromYamlBytes(raw, &parsed))
	require.NoError(t, parsed.Validate())
	require.False(t, parsed.BackgroundJobs.IsUserAccountSyncEnabled())
	require.Equal(t, 90*time.Second, parsed.BackgroundJobs.UserAccountSyncInterval())
	require.False(t, parsed.BackgroundJobs.IsReconciliationEnabled())
	require.Equal(t, 30*time.Minute, parsed.BackgroundJobs.ReconciliationInterval())
	require.False(t, parsed.BackgroundJobs.IsRefundNotifyCompensateEnabled())
	require.Equal(t, 5*time.Minute, parsed.BackgroundJobs.RefundNotifyCompensateInterval())
	require.Equal(t, "river_commerce_custom", parsed.BackgroundJobs.EffectiveRiverSchema())
	require.Equal(t, 8, parsed.BackgroundJobs.EffectiveRiverMaxWorkers())
	require.Len(t, parsed.BackgroundJobs.PGXPoolOptions(), 2)

	for _, invalidSchema := range []string{"public", "pg_catalog", "BAD-SCHEMA"} {
		bad := parsed
		bad.BackgroundJobs.RiverSchema = invalidSchema
		require.Error(t, bad.Validate(), "schema %q should be rejected", invalidSchema)
	}
}
