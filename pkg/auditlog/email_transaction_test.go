// Package auditlog 验证联合认证事务不会泄露到操作审计。
package auditlog

import (
	"strings"
	"testing"
)

// TestEmailTransactionMasking 验证事务、验证码与密码递归脱敏。
func TestEmailTransactionMasking(t *testing.T) {
	masked := MaskJSON([]byte(`{"transaction":"flow-secret","nested":{"email_code":"123456","password":"private-password"}}`))
	for _, secret := range []string{"flow-secret", "123456", "private-password"} {
		if strings.Contains(string(masked), secret) {
			t.Fatal("authentication proof leaked")
		}
	}
}
