// Package auditlog 验证无消息队列时的本地审计输出。
package auditlog

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/logx"
)

// TestLogRecorder_MasksBody 验证直接记录的请求体脱敏且租户与追踪字段保留。
func TestLogRecorder_MasksBody(t *testing.T) {
	var output bytes.Buffer
	previous := logx.Reset()
	logx.SetWriter(logx.NewWriter(&output))
	t.Cleanup(func() { logx.SetWriter(previous) })
	require.NoError(t, NewLogRecorder().Record(t.Context(), Entry{
		TenantID: "100001", TraceID: "trace-local-audit", RequestBody: `{"password":"must-stay-secret","name":"保留"}`,
	}))
	require.NotContains(t, output.String(), "must-stay-secret")
	require.Contains(t, output.String(), "100001")
	require.Contains(t, output.String(), "trace-local-audit")
	require.Contains(t, output.String(), "******")
}
