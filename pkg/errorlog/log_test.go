// Package errorlog 验证无消息队列时的本地异常输出。
package errorlog

import (
	"testing"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLogRecorder_MasksBody 验证异常详情保留、请求体与查询串脱敏，且通过 pkg/logger 结构化输出。
func TestLogRecorder_MasksBody(t *testing.T) {
	capture := logger.CaptureForTest(t)
	localZone := time.FixedZone("UTC+8", 8*3600)
	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID:    "100001",
		TraceID:     "trace-local-error",
		Query:       "access_token=raw-query-token&phone=13812345678",
		RequestBody: `{"token":"must-stay-secret"}`,
		CreatedAt:   time.Date(2026, 12, 7, 15, 0, 0, 0, localZone),
	}))

	raw := capture.Raw()
	require.NotContains(t, raw, "must-stay-secret")
	require.NotContains(t, raw, "raw-query-token")
	require.NotContains(t, raw, "13812345678")

	entries := capture.Entries()
	require.Len(t, entries, 1)
	assert.Equal(t, "ERROR", entries[0][logger.FieldLevel])
	assert.Equal(t, "logpipeline", entries[0][logger.FieldComponent])
	assert.Equal(t, "logpipeline.error_log", entries[0][logger.FieldEvent])
	assert.Equal(t, "system error", entries[0][logger.FieldMessage])

	errObj, ok := entries[0]["error_log"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "trace-local-error", errObj["trace_id"])
	assert.Equal(t, "access_token=******&phone=138****5678", errObj["query_params"])
	assert.Contains(t, errObj["request_body"], "******")
	assert.Equal(t, "2026-12-07T07:00:00Z", errObj["created_at"])
}

// TestLogRecorder_PreservesSafePlaceholders 验证异常日志降级输出保留 multipart 与省略占位符。
func TestLogRecorder_PreservesSafePlaceholders(t *testing.T) {
	capture := logger.CaptureForTest(t)

	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID:    "100001",
		RequestBody: auditlog.MultipartRequestBody,
	}))
	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID:    "100001",
		RequestBody: auditlog.OmittedRequestBody,
	}))

	entries := capture.Entries()
	require.Len(t, entries, 2)
	assert.Equal(t, auditlog.MultipartRequestBody, entries[0]["error_log"].(map[string]any)["request_body"])
	assert.Equal(t, auditlog.OmittedRequestBody, entries[1]["error_log"].(map[string]any)["request_body"])
}
