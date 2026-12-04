// Package errorlog 验证导入失败时异常日志不会泄漏非 JSON 文件正文。
package errorlog

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestErrorNonJSONBodyOmitted 验证 CSV 请求发生 500 时仅记录正文省略标识。
func TestErrorNonJSONBodyOmitted(t *testing.T) {
	recorder := NewMemoryRecorder()
	handler := ErrorLogMiddleware("test", recorder)(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	handler(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/import", strings.NewReader("账号,密码\nfixture,private-import-password")))
	entries := recorder.Entries()
	require.Len(t, entries, 1)
	require.NotContains(t, entries[0].RequestBody, "private-import-password")
}
