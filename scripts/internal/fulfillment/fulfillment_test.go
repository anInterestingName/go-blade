package fulfillment

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
)

const sampleDeclaration = `provider: vpn
name: VPN
tenant_ids: ["000000", shop]
sales_enabled: false
timeout_ms: 2500
`

const sampleCommerce = `# commerce comment
OperatingTenantID: "000000"
CardKeyringFile: /run/secrets/commerce-keys
FulfillmentProviders:
  membership: {Name: Membership}
  vpn:
    Name: Previous
    CredentialFile: /run/secrets/old-vpn
    RPC: {Target: '127.0.0.1:9107', Timeout: 1500, MaxRetries: 2}
`

const sampleVPN = `Enabled: true
InventoryEnabled: true
AccountWritesEnabled: true
RpcServer: {ListenOn: '127.0.0.1:9007'}
PanelStore:
  KeyFile: /run/secrets/panel-keys
  AllowedOrigins: [https://panel.example.invalid]
`

// TestFulfillmentConfigReadback 验证两份配置回读、差异预览及可重复生成。
func TestFulfillmentConfigReadback(t *testing.T) {
	dir := t.TempDir()
	write := func(name, value string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(value), 0600))
		return path
	}
	spec := write("fulfillment.yaml", sampleDeclaration)
	commerce := write("commerce-api.yaml", sampleCommerce)
	vpn := write("vpn-api.yaml", sampleVPN)
	out := filepath.Join(dir, "rendered")
	var preview bytes.Buffer
	require.NoError(t, Run(spec, commerce, vpn, out, &preview))
	require.Contains(t, preview.String(), "更新 Commerce.FulfillmentProviders.vpn")
	require.Contains(t, preview.String(), "新增 VPN.CommerceFulfillment")
	require.NotContains(t, preview.String(), "/run/secrets/old-vpn")
	require.NotContains(t, preview.String(), "/run/secrets/commerce-keys")

	renderedCommerce, renderedVPN := filepath.Join(out, filepath.Base(commerce)), filepath.Join(out, filepath.Base(vpn))
	var commerceConfig struct {
		OperatingTenantID string
		CardKeyringFile   string
		Settings          struct {
			Caller         string `json:",optional"`
			CredentialFile string `json:",optional"`
		}
		FulfillmentProviders map[string]struct {
			Name string
			RPC  struct {
				Target     string `json:",optional"`
				Timeout    int64
				MaxRetries int `json:",optional"`
			} `json:",optional"`
			TenantIDs      []string `json:",optional"`
			CredentialFile string   `json:",optional"`
			SalesEnabled   bool     `json:",optional"`
		}
	}
	var vpnConfig struct {
		Enabled  bool
		Settings struct {
			Caller         string `json:",optional"`
			CredentialFile string `json:",optional"`
		}
		CommerceFulfillment struct {
			ListenOn       string `json:",optional"`
			TenantIDs      []string
			CredentialFile string `json:",optional"`
		}
	}
	require.NoError(t, conf.Load(renderedCommerce, &commerceConfig))
	require.NoError(t, conf.Load(renderedVPN, &vpnConfig))
	entry := commerceConfig.FulfillmentProviders["vpn"]
	require.False(t, entry.SalesEnabled)
	require.EqualValues(t, 2, entry.RPC.MaxRetries)
	require.Empty(t, entry.RPC.Target)
	require.Empty(t, entry.CredentialFile)
	require.Equal(t, "Membership", commerceConfig.FulfillmentProviders["membership"].Name)
	require.Equal(t, "/run/secrets/commerce-keys", commerceConfig.CardKeyringFile)
	require.Equal(t, []string{"000000", "shop"}, entry.TenantIDs)
	require.Equal(t, entry.TenantIDs, vpnConfig.CommerceFulfillment.TenantIDs)
	for path, input := range map[string]string{commerce: sampleCommerce, vpn: sampleVPN} {
		original, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, input, string(original))
	}
	preview.Reset()
	require.NoError(t, Run(spec, renderedCommerce, renderedVPN, "", &preview))
	require.Contains(t, preview.String(), "一致 Commerce.FulfillmentProviders.vpn")
	require.Contains(t, preview.String(), "一致 VPN.CommerceFulfillment")

	onSpec := write("on.yaml", strings.Replace(sampleDeclaration, "sales_enabled: false", "sales_enabled: true", 1))
	onOut := filepath.Join(dir, "sales-on")
	require.NoError(t, Run(onSpec, renderedCommerce, renderedVPN, onOut, &preview))
	require.NoError(t, conf.Load(filepath.Join(onOut, filepath.Base(commerce)), &commerceConfig))
	require.True(t, commerceConfig.FulfillmentProviders["vpn"].SalesEnabled)
	before, err := os.ReadFile(renderedVPN)
	require.NoError(t, err)
	after, err := os.ReadFile(filepath.Join(onOut, filepath.Base(vpn)))
	require.NoError(t, err)
	require.Equal(t, before, after)
	preview.Reset()
	require.NoError(t, Run(spec, filepath.Join(onOut, filepath.Base(commerce)), renderedVPN, "", &preview))
	require.Contains(t, preview.String(), "更新 Commerce.FulfillmentProviders.vpn")
	require.Contains(t, preview.String(), "一致 VPN.CommerceFulfillment")
}

// TestFulfillmentConfigPreflight 验证错误目标、租户、接入状态和凭证在输出前被拒绝，以及 PanelStore.AllowedOrigins 可选校验。
func TestFulfillmentConfigPreflight(t *testing.T) {
	vpnWithoutAllowedOrigins := strings.Replace(sampleVPN, "  AllowedOrigins: [https://panel.example.invalid]\n", "", 1)
	vpnWithEmptyAllowedOrigins := strings.Replace(sampleVPN, "[https://panel.example.invalid]", "[]", 1)
	for _, tc := range []struct {
		name, spec, commerce, vpn string
	}{
		{"allowed origins omitted", sampleDeclaration, sampleCommerce, vpnWithoutAllowedOrigins},
		{"allowed origins empty list", sampleDeclaration, sampleCommerce, vpnWithEmptyAllowedOrigins},
		{"allowed origins valid list", sampleDeclaration, sampleCommerce, sampleVPN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, data := range map[string]string{"spec.yaml": tc.spec, "commerce.yaml": tc.commerce, "vpn.yaml": tc.vpn} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(data), 0600))
			}
			out := filepath.Join(dir, "output")
			var preview bytes.Buffer
			require.NoError(t, Run(filepath.Join(dir, "spec.yaml"), filepath.Join(dir, "commerce.yaml"),
				filepath.Join(dir, "vpn.yaml"), out, &preview))
			require.DirExists(t, out)
			require.NotEmpty(t, preview.String())
		})
	}

	for _, tc := range []struct {
		name, spec, commerce, vpn, message string
	}{
		{"legacy address", sampleDeclaration + "target: nacos:///service-vpn-fulfillment\n", sampleCommerce, sampleVPN, "未知字段"},
		{"duplicate tenant", strings.Replace(sampleDeclaration, "shop]", "\"000000\"]", 1), sampleCommerce, sampleVPN, "租户无效或重复"},
		{"tenant mismatch", sampleDeclaration, strings.Replace(sampleCommerce, "000000", "other", 1), sampleVPN, "经营租户"},
		{"account writes off", sampleDeclaration, sampleCommerce, strings.Replace(sampleVPN, "AccountWritesEnabled: true", "AccountWritesEnabled: false", 1), "AccountWritesEnabled"},
		{"missing key file", sampleDeclaration, sampleCommerce, strings.Replace(sampleVPN, "  KeyFile: /run/secrets/panel-keys\n", "", 1), "VPN 须先配置 PanelStore 的密钥文件"},
		{"allowed origins not string list", sampleDeclaration, sampleCommerce, strings.Replace(sampleVPN, "[https://panel.example.invalid]", "https://panel.example.invalid", 1), "VPN PanelStore.AllowedOrigins 须为字符串列表"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, data := range map[string]string{"spec.yaml": tc.spec, "commerce.yaml": tc.commerce, "vpn.yaml": tc.vpn} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(data), 0600))
			}
			out := filepath.Join(dir, "output")
			var preview bytes.Buffer
			require.ErrorContains(t, Run(filepath.Join(dir, "spec.yaml"), filepath.Join(dir, "commerce.yaml"),
				filepath.Join(dir, "vpn.yaml"), out, &preview), tc.message)
			require.NoDirExists(t, out)
			require.Empty(t, preview.String())
		})
	}
}
