// Package auditlog_test 验证敏感负载在两类采集器之前被省略，仍保留请求号及结果依据。
package auditlog_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/stretchr/testify/require"
)

// TestPayloadOmissionPreservesOperation 验证采集器不提前读取正文，业务仍能取得原始内容，审计仅存安全元数据。
func TestPayloadOmissionPreservesOperation(t *testing.T) {
	secret := "synthetic-sensitive-content"
	for _, method := range []string{"GET", "POST"} {
		t.Run(method, func(t *testing.T) {
			recorder := auditlog.NewMemoryRecorder()
			errors := errorlog.NewMemoryRecorder()
			h := auditlog.AuditMiddleware("test", recorder)(errorlog.ErrorLogMiddleware("test", errors)(func(w http.ResponseWriter, r *http.Request) {
				raw, e := io.ReadAll(r.Body)
				require.NoError(t, e)
				require.Contains(t, string(raw), secret)
				auditlog.SetOperationMetadata(r.Context(), "9007199254740993", "safe_request_0001")
				_, e = w.Write([]byte(`{"code":200,"success":true,"data":{"card_content":"` + secret + `"}}`))
				require.NoError(t, e)
			}))
			r := httptest.NewRequest(method, "/sensitive?contents="+secret, strings.NewReader(`{"contents":["`+secret+`"]}`))
			r = r.WithContext(auditlog.WithPayloadOmitted(r.Context()))
			w := httptest.NewRecorder()
			h(w, r)
			require.Contains(t, w.Body.String(), secret)
			entries := recorder.Entries()
			require.Len(t, entries, 1)
			raw, e := json.Marshal(entries)
			require.NoError(t, e)
			require.NotContains(t, string(raw), secret)
			require.Contains(t, string(raw), "safe_request_0001")
			require.Contains(t, entries[0].RequestBody, `"result_code":200`)
			require.Empty(t, entries[0].Query)
		})
	}
}

// TestPayloadOmissionOnPanic 验证异常记录及panic日志使用安全错误而非敏感原文。
func TestPayloadOmissionOnPanic(t *testing.T) {
	recorder := errorlog.NewMemoryRecorder()
	h := errorlog.ErrorLogMiddleware("test", recorder)(func(http.ResponseWriter, *http.Request) { panic("synthetic-private-panic-value") })
	r := httptest.NewRequest("POST", "/sensitive?contents=synthetic-private-query", strings.NewReader(`{"contents":["synthetic-private-body"]}`))
	r = r.WithContext(auditlog.WithPayloadOmitted(r.Context()))
	w := httptest.NewRecorder()
	h(w, r)
	require.Equal(t, 500, w.Code)
	entries := recorder.Entries()
	require.Len(t, entries, 1)
	raw, e := json.Marshal(entries)
	require.NoError(t, e)
	for _, secret := range []string{"synthetic-private-panic-value", "synthetic-private-query", "synthetic-private-body"} {
		require.NotContains(t, string(raw), secret)
		require.NotContains(t, w.Body.String(), secret)
	}
}

// TestMaskSensitiveMaterial 验证敏感数组、卡密、CSV、摘要和下载URL字段整体脱敏。
func TestMaskSensitiveMaterial(t *testing.T) {
	masked := auditlog.MaskJSON([]byte(`{"contents":["private-array"],"card_content":"private-card","csv":"private-csv","preview_digest":"private-digest","download_url":"private-url"}`))
	require.NotContains(t, masked, "private-")
	require.Contains(t, masked, "******")
}
