// Package errorlog 提供全局系统异常日志采集、Panic 恢复、脱敏与 MQ 异步分发的单元测试。
package errorlog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestErrorLogMiddleware_ResultResponseInternalAndPanicAndMQ(t *testing.T) {
	tp, err := trace.InitTracer(trace.Config{ServiceName: "test-errorlog"})
	require.NoError(t, err)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	broker := mq.NewMemoryBroker(mq.Config{
		Driver:      mq.DriverMemory,
		ServiceName: "test-errorlog-broker",
	})
	defer func() { _ = broker.Close(context.Background()) }()

	mqCh := make(chan Entry, 4)
	require.NoError(t, broker.Subscribe(ErrorLogEventTopic, func(ctx context.Context, msg mq.Message) error {
		var e Entry
		if uErr := msg.DecodeJSON(&e); uErr == nil {
			mqCh <- e
		}
		return nil
	}))

	memRec := NewMemoryRecorder(10)
	multiRec := NewMultiRecorder(memRec, NewMQRecorder(broker))

	// 1. 测试 ResultResponse 收到下游 gRPC Internal 数据库错误时：前端收到脱敏提示，ErrorLog 收到完整内部错误与脱敏请求体
	handlerInternal := trace.TraceMiddleware("service-gateway")(
		ErrorLogMiddleware("service-gateway", multiRec)(func(w http.ResponseWriter, r *http.Request) {
			ctx := tenant.WithTenant(r.Context(), "100001")
			response.ResultResponse(ctx, w, nil, status.Error(codes.Internal, "sql: deadlock on blade_user"))
		}),
	)

	reqBody := []byte(`{"account":"bob","password":"MyPlainPassword123","phone":"13812345678"}`)
	req1 := httptest.NewRequest(http.MethodPost, "/blade-system/user/submit?source=web", bytes.NewReader(reqBody))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set(tenant.HeaderTenantID, "100001")
	w1 := httptest.NewRecorder()
	handlerInternal(w1, req1)

	assert.NotContains(t, w1.Body.String(), "deadlock", "前端响应绝不能泄露原始 SQL 异常")

	select {
	case captured := <-mqCh:
		assert.Equal(t, "grpc_Internal", captured.ErrorType)
		assert.Contains(t, captured.ErrorMsg, "sql: deadlock on blade_user")
		assert.NotContains(t, captured.RequestBody, "MyPlainPassword123")
		assert.Contains(t, captured.RequestBody, "******")
		assert.Contains(t, captured.RequestBody, "138****5678")
		assert.NotEmpty(t, captured.TraceID)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for error log from MQ")
	}

	// 2. 测试 Handler 发生未捕获 Panic：自动恢复并返回 500 JSON，同时记录 panic 堆栈
	handlerPanic := trace.TraceMiddleware("service-gateway")(
		ErrorLogMiddleware("service-gateway", multiRec)(func(w http.ResponseWriter, r *http.Request) {
			panic(errors.New("nil pointer dereference in custom handler"))
		}),
	)

	req2 := httptest.NewRequest(http.MethodGet, "/blade-desk/crash", nil)
	w2 := httptest.NewRecorder()
	handlerPanic(w2, req2)
	assert.Equal(t, http.StatusInternalServerError, w2.Code)

	var panicClientResp map[string]any
	require.NoError(t, json.Unmarshal(w2.Body.Bytes(), &panicClientResp))
	assert.Equal(t, false, panicClientResp["success"])
	assert.NotContains(t, w2.Body.String(), "nil pointer")

	select {
	case panicEntry := <-mqCh:
		assert.Equal(t, "panic", panicEntry.ErrorType)
		assert.Contains(t, panicEntry.ErrorMsg, "nil pointer dereference")
		assert.NotEmpty(t, panicEntry.StackTrace)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for panic error log from MQ")
	}

	require.Len(t, memRec.Entries(), 2)
}

func TestErrorLogMiddleware_FlushUnwrapAndTrustedClientIP(t *testing.T) {
	memRec := NewMemoryRecorder(10)
	mw := ErrorLogMiddleware("service-gateway", memRec, WithTrustedProxyCIDRs("192.0.2.0/24"))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/sse-500", bytes.NewReader([]byte(`{"k":"v"}`)))
	req.Header.Set("X-Forwarded-For", "198.51.100.77")

	mw(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		require.NoError(t, rc.Flush())
		_ = rc.SetWriteDeadline(time.Now().Add(time.Second))
		w.WriteHeader(http.StatusInternalServerError)
	})(rec, req)

	assert.True(t, rec.Flushed)
	entries := memRec.Entries()
	require.Len(t, entries, 1)
	assert.Equal(t, "198.51.100.77", entries[0].ClientIP)
}

func TestNewAsyncMQRecorder(t *testing.T) {
	broker := mq.NewMemoryBroker(mq.Config{
		Driver:      mq.DriverMemory,
		ServiceName: "error-async-test",
	})
	defer func() { _ = broker.Close(context.Background()) }()

	received := make(chan Entry, 2)
	require.NoError(t, broker.Subscribe(ErrorLogEventTopic, func(_ context.Context, msg mq.Message) error {
		var e Entry
		if err := msg.DecodeJSON(&e); err == nil {
			received <- e
		}
		return nil
	}))

	rec := NewAsyncMQRecorder(broker, AsyncMQOptions{
		BufferSize:  8,
		Workers:     1,
		Fallback:    NewLogRecorder(),
		ServiceName: "service-gateway",
	})
	ctx := tenant.WithTenant(context.Background(), "100001")
	require.NoError(t, rec.Record(ctx, Entry{
		TenantID:  "100001",
		Method:    http.MethodPost,
		Path:      "/blade-desk/crash",
		ErrorType: "panic",
		ErrorMsg:  "boom",
	}))
	require.NoError(t, rec.Close(context.Background()))

	select {
	case got := <-received:
		assert.NotZero(t, got.ID)
		assert.False(t, got.CreatedAt.IsZero())
		assert.Equal(t, "100001", got.TenantID)
		assert.Equal(t, "panic", got.ErrorType)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async error entry")
	}
}
