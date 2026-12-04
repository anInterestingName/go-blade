// Package svc 验证系统微服务启动时的运行时设置依赖。
package svc

import (
	"path/filepath"
	"testing"

	"github.com/go-blade/services/system/internal/config"
	"github.com/stretchr/testify/require"
)

// TestRuntimeSettingsStartupCredentialErrors 验证启动日志指出凭据配置所属的调用方及修复入口。
func TestRuntimeSettingsStartupCredentialErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		file string
		want string
	}{
		{
			name: "caller policy requires authentication",
			want: `runtimeSettings.callers[0] ("service-vpn"): configure Credential or CredentialFile for shared credentials, or enable OAuth2 RPC with BLADE_RPC_ISSUER and its deployment configuration`,
		},
		{
			name: "unavailable configured file",
			file: filepath.Join(t.TempDir(), "vpn-settings"),
			want: `runtimeSettings.callers[0] ("service-vpn"): service credential file is unavailable`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config.Config{
				RuntimeSettings: config.RuntimeSettingsConfig{
					Callers: []config.RuntimeSettingCallerConfig{{
						Caller:         "service-vpn",
						CredentialFile: tc.file,
						Namespaces:     []string{"vpn"},
						TenantIDs:      []string{"000000"},
					}},
				},
			}
			require.PanicsWithValue(t, "init system runtime settings failed: "+tc.want, func() {
				NewServiceContext(c)
			})
		})
	}
}
