// Package config 验证商城密钥文件装配与冲突保护。
package config

import (
	"os"
	"path/filepath"
	"testing"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/rpc"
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
	raw := []byte("Name: commerce\nPort: 8086\nOperatingTenantID: shop\nDB: {DSN: postgres://fixture@localhost/isolated}\nRpcServer: {ListenOn: '127.0.0.1:9006'}\nSystem: {Target: '127.0.0.1:9002'}\nFulfillmentProviders:\n  membership:\n    Name: 会员\n    RPC: {Target: '127.0.0.1:9018'}\n    TenantIDs: [shop]\n    CredentialFile: /run/secrets/membership\n")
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
