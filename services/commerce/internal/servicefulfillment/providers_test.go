// Package servicefulfillment 验证任意履约交付方代码均统一走 OAuth2 机器 JWT 拨号。
package servicefulfillment

import (
	"testing"

	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/stretchr/testify/require"
)

// TestDialProviders_AllProvidersRequireAndUseOAuth 验证非 VPN 自定义交付方统一走 DialOAuth，无特殊硬编码分支。
func TestDialProviders_AllProvidersRequireAndUseOAuth(t *testing.T) {
	configs := map[string]config.FulfillmentProvider{
		"membership": {
			Name:      "会员权益",
			RPC:       rpc.ClientConfig{Target: "nacos:///service-membership"},
			TenantIDs: []string{"shop"},
		},
	}

	// 未启用机器认证时，非 VPN 交付方也必须明确失败，不再回退静态凭证
	_, _, err := DialProviders(configs)
	require.ErrorContains(t, err, "履约需要内网 OAuth2")

	// 启用机器认证后，非 VPN 交付方直接通过 DialOAuth 建立连接
	rules := []rpctest.TestMachineRule{{
		Target:   "membership",
		Methods:  []string{"/fulfillment.v1.FulfillmentService/*"},
		Scope:    "blade.rpc.membership.fulfillment",
		Callers:  []string{"commerce"},
		Identity: "machine",
	}}
	rpctest.InstallTestMachineSecurity(t, "commerce", false, rules, "commerce", "membership")
	providers, conns, err := DialProviders(configs)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, c := range conns {
			_ = c.Close()
		}
	})
	require.Contains(t, providers, "membership")
	require.NotNil(t, providers["membership"].Client)
	require.Len(t, conns, 1)
}
