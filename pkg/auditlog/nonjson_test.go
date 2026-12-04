// Package auditlog 验证导入文件及非 JSON 正文不会被审计日志泄漏。
package auditlog

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestAuditNonJSONBodyOmitted 验证 CSV、表单和损坏 JSON 正文完整交给处理器且不进入审计记录。
func TestAuditNonJSONBodyOmitted(t *testing.T) {
	for name, body := range map[string]string{"csv": "账号,密码\nfixture,private-import-password", "form": "password=private-import-password", "invalid-json": `{"password":"private-import-password"`, "scalar": `"private-import-password"`} {
		t.Run(name, func(t *testing.T) {
			recorder := NewMemoryRecorder()
			handler := AuditMiddleware("test", recorder)(func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				require.Equal(t, body, string(raw))
				w.WriteHeader(http.StatusOK)
			})
			handler(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/import", strings.NewReader(body)))
			entries := recorder.Entries()
			require.Len(t, entries, 1)
			require.NotContains(t, entries[0].RequestBody, "private-import-password")
			require.NotEmpty(t, entries[0].RequestBody)
		})
	}
}

// TestMaskRequestBodyCredentialKeys 验证存储配置和客户端凭据的常用字段均被掩码。
func TestMaskRequestBodyCredentialKeys(t *testing.T) {
	for _, key := range []string{"secret_key", "accessKey", "client-secret", "api_key", "Authorization"} {
		masked := MaskRequestBody([]byte(`{"` + key + `":"private-key-material"}`))
		require.NotContains(t, masked, "private-key-material")
		require.Contains(t, masked, MaskedPlaceholder)
	}
}
