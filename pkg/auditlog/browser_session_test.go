// Package auditlog 验证浏览器会话敏感字段不会进入审计正文。
package auditlog

import (
	"github.com/stretchr/testify/require"
	"testing"
)

// TestBrowserSessionSecretsMasked 验证嵌套凭据、Cookie 与 CSRF 在审计中均被隐藏。
func TestBrowserSessionSecretsMasked(t *testing.T) {
	masked := MaskJSON([]byte(`{"credential":"private-verifier","csrfToken":"private-csrf","headers":{"Cookie":"private-cookie","Set-Cookie":"private-response"},"rememberLogin":true}`))
	require.NotContains(t, masked, "private-")
	require.Contains(t, masked, `"rememberLogin":true`)
}
