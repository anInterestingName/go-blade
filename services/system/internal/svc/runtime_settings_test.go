// Package svc 验证系统微服务启动时的运行时设置策略校验。
package svc

import (
	"testing"

	"github.com/go-blade/services/system/internal/config"
	"github.com/stretchr/testify/require"
)

// TestRuntimeSettingsStartupPolicyValidation 验证运行时设置调用方策略的声明式校验（不再依赖静态凭证）。
func TestRuntimeSettingsStartupPolicyValidation(t *testing.T) {
	// 1. 仅声明调用方逻辑名、命名空间与租户即可通过解析，无需静态凭证
	validCfg := config.Config{
		RuntimeSettings: config.RuntimeSettingsConfig{
			Callers: []config.RuntimeSettingCallerConfig{{
				Caller:     "service-vpn",
				Namespaces: []string{"vpn"},
				TenantIDs:  []string{"000000"},
			}},
		},
	}
	_, policies, err := validCfg.ResolveRuntimeSettings()
	require.NoError(t, err)
	require.Contains(t, policies, "service-vpn")
	require.Contains(t, policies["service-vpn"].AllowedNamespaces, "vpn")
	require.Contains(t, policies["service-vpn"].AllowedTenants, "000000")

	// 2. 非法策略在启动时 Fail-Fast 报错
	for _, tc := range []struct {
		name    string
		callers []config.RuntimeSettingCallerConfig
		want    string
	}{
		{
			name:    "empty caller",
			callers: []config.RuntimeSettingCallerConfig{{Caller: "", Namespaces: []string{"vpn"}}},
			want:    "runtimeSettings.callers caller cannot be empty",
		},
		{
			name:    "empty namespaces",
			callers: []config.RuntimeSettingCallerConfig{{Caller: "service-vpn"}},
			want:    "runtimeSettings.callers namespaces cannot be empty for service-vpn",
		},
		{
			name: "duplicate caller",
			callers: []config.RuntimeSettingCallerConfig{
				{Caller: "service-vpn", Namespaces: []string{"vpn"}},
				{Caller: "service-vpn", Namespaces: []string{"vpn"}},
			},
			want: "runtimeSettings.callers contains duplicate caller: service-vpn",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config.Config{
				RuntimeSettings: config.RuntimeSettingsConfig{Callers: tc.callers},
			}
			require.PanicsWithValue(t, "init system runtime settings failed: "+tc.want, func() {
				NewServiceContext(c)
			})
		})
	}
}
