// Package mail 验证 SMTP 配置不会将不可执行配置公开为可用。
package mail

import (
	"strings"
	"testing"
)

// TestSMTPConfigValidation 验证 SMTP 配置、密钥、地址与端口边界。
func TestSMTPConfigValidation(t *testing.T) {
	valid := Config{Enabled: true, Host: "smtp.resend.com", Port: 587, Username: "resend", Password: "injected-test-key", From: "auth@example.test", HMACSecret: strings.Repeat("h", 32)}
	for _, name := range []string{"valid", "default-port", "missing-host", "missing-password", "short-hmac", "invalid-from", "header-injection", "port-range"} {
		t.Run(name, func(t *testing.T) {
			c := valid
			switch name {
			case "default-port":
				c.Port = 0
			case "missing-host":
				c.Host = ""
			case "missing-password":
				c.Password = ""
			case "short-hmac":
				c.HMACSecret = "short"
			case "invalid-from":
				c.From = "Blade <auth@example.test>"
			case "header-injection":
				c.From += "\r\nBcc: other@example.test"
			case "port-range":
				c.Port = 65536
			}
			err := c.Validate()
			if name == "valid" || name == "default-port" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("invalid SMTP configuration accepted")
			}
		})
	}
}

// TestSMTPConfigImplicitTLS 验证成功案例使用的 2465 及标准 465 隐式 TLS 端口可用。
func TestSMTPConfigImplicitTLS(t *testing.T) {
	for _, port := range []int{465, 2465} {
		config := Config{Enabled: true, Host: "smtp.resend.com", Port: port, Username: "resend", Password: "injected-test-key", From: "auth@example.test", HMACSecret: strings.Repeat("h", 32)}
		if err := config.Validate(); err != nil {
			t.Fatalf("隐式 TLS 端口 %d 被拒绝: %v", port, err)
		}
	}
}
