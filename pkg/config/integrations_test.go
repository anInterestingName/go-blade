// Package config 验证可选认证和报表集成的环境配置覆盖。
package config

import "testing"

// TestIntegrationEnvironment 验证密钥覆盖、显式开关及空白名单可清空。
func TestIntegrationEnvironment(t *testing.T) {
	var c struct {
		Auth struct {
			HydraAdminURL, ClientSecretKey   string
			ClientScopes, ClientRedirectURIs []string
		}
		Email struct {
			Enabled                                    bool
			HMACSecret, Host, Username, Password, From string
			Port                                       int
		}
		Report struct {
			Enabled                 bool
			URL, Username, Password string
		}
	}
	t.Setenv("AUTH_CLIENT_SECRET_KEY", "private-key")
	t.Setenv("AUTH_CLIENT_SCOPES", "openid, blade.api.read")
	t.Setenv("AUTH_CLIENT_REDIRECT_URIS", "")
	t.Setenv("EMAIL_LOGIN_ENABLED", "true")
	t.Setenv("EMAIL_HMAC_SECRET", "email-key")
	t.Setenv("SMTP_PORT", "587")
	t.Setenv("REPORT_ENABLED", "false")
	t.Setenv("REPORT_PASSWORD", "renderer-key")
	c.Auth.ClientRedirectURIs = []string{"https://old.invalid"}
	ApplyEnvOverrides(&c)
	if c.Auth.ClientSecretKey != "private-key" || len(c.Auth.ClientScopes) != 2 || len(c.Auth.ClientRedirectURIs) != 0 || !c.Email.Enabled || c.Email.Port != 587 || c.Report.Enabled || c.Report.Password != "renderer-key" {
		t.Fatal("integration environment overrides failed")
	}
}

// TestPasswordEmailPolicyIsIndependentOfDelivery 验证邮件关闭不会意外关闭联合认证强制策略。
func TestPasswordEmailPolicyIsIndependentOfDelivery(t *testing.T) {
	var c struct {
		Auth  struct{ PasswordEmailRequired bool }
		Email struct{ Enabled bool }
	}
	t.Setenv("AUTH_PASSWORD_EMAIL_REQUIRED", "true")
	t.Setenv("EMAIL_LOGIN_ENABLED", "false")
	ApplyEnvOverrides(&c)
	if !c.Auth.PasswordEmailRequired || c.Email.Enabled {
		t.Fatal("delivery failure must not weaken authentication policy")
	}
}
