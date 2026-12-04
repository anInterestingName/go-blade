// Package auditlog 验证邮箱验证码与报表设计会话不会进入审计明文。
package auditlog

import (
	"strings"
	"testing"
)

// TestEmailAndDesignSessionMask 验证新增敏感字段按规范脱敏且业务编码保留。
func TestEmailAndDesignSessionMask(t *testing.T) {
	out := MaskJSON([]byte(`{"emailCode":"123456","session":"sensitive-session","code":"department-code"}`))
	for _, secret := range []string{"123456", "sensitive-session"} {
		if strings.Contains(out, secret) {
			t.Fatal("audit secret leaked")
		}
	}
	if !strings.Contains(out, "department-code") {
		t.Fatal("business code was masked")
	}
}
