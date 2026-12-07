// Package auditlog 验证无消息队列时的本地审计输出。
package auditlog

import (
	"testing"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLogRecorder_MasksBody 验证直接记录的请求体与查询串脱敏、租户与追踪字段保留，且通过 pkg/logger 结构化输出。
func TestLogRecorder_MasksBody(t *testing.T) {
	capture := logger.CaptureForTest(t)
	localZone := time.FixedZone("UTC+8", 8*3600)
	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID:    "100001",
		TraceID:     "trace-local-audit",
		Query:       "token=query-secret&phone=13812345678&page=1",
		RequestBody: `{"password":"must-stay-secret","name":"保留"}`,
		CreatedAt:   time.Date(2026, 12, 7, 15, 0, 0, 0, localZone),
	}))

	raw := capture.Raw()
	require.NotContains(t, raw, "must-stay-secret")
	require.NotContains(t, raw, "query-secret")
	require.NotContains(t, raw, "13812345678")

	entries := capture.Entries()
	require.Len(t, entries, 1)
	assert.Equal(t, "INFO", entries[0][logger.FieldLevel])
	assert.Equal(t, "logpipeline", entries[0][logger.FieldComponent])
	assert.Equal(t, "logpipeline.audit", entries[0][logger.FieldEvent])
	assert.Equal(t, "api audit", entries[0][logger.FieldMessage])

	auditObj, ok := entries[0]["audit"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "100001", auditObj["tenant_id"])
	assert.Equal(t, "trace-local-audit", auditObj["trace_id"])
	assert.Equal(t, "token=******&phone=138****5678&page=1", auditObj["query"])
	assert.Contains(t, auditObj["request_body"], "******")
	assert.Contains(t, auditObj["request_body"], "保留")
	assert.Equal(t, "2026-12-07T07:00:00Z", auditObj["created_at"])
}

// TestLogRecorder_PreservesSafePlaceholders 验证降级或本地日志输出时保留 [multipart/form-data] 与 OmittedRequestBody，不被二次脱敏覆写。
func TestLogRecorder_PreservesSafePlaceholders(t *testing.T) {
	capture := logger.CaptureForTest(t)

	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID:    "100001",
		RequestBody: MultipartRequestBody,
	}))
	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID:    "100001",
		RequestBody: OmittedRequestBody,
	}))
	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID:    "100001",
		RequestBody: "raw,csv,secret-line",
	}))

	entries := capture.Entries()
	require.Len(t, entries, 3)

	first := entries[0]["audit"].(map[string]any)
	assert.Equal(t, MultipartRequestBody, first["request_body"])

	second := entries[1]["audit"].(map[string]any)
	assert.Equal(t, OmittedRequestBody, second["request_body"])

	third := entries[2]["audit"].(map[string]any)
	assert.Equal(t, OmittedRequestBody, third["request_body"])
	assert.NotContains(t, capture.Raw(), "secret-line")
}
