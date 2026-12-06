package httpclient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClient_TraceTenantPropagation_And_TransientRetry(t *testing.T) {
	tp, err := trace.InitTracer(trace.Config{ServiceName: "test-httpclient"})
	require.NoError(t, err)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	var attempts int32
	var capturedTraceParent, capturedTenant string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := atomic.AddInt32(&attempts, 1)
		capturedTraceParent = r.Header.Get("traceparent")
		capturedTenant = r.Header.Get(tenant.HeaderTenantID)
		if cur < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"temporary overload"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	cli := NewClient(Config{
		ServiceName:  "external-payment",
		Timeout:      2 * time.Second,
		MaxRetries:   2,
		RetryBackoff: 5 * time.Millisecond,
	})

	ctx := tenant.WithTenant(context.Background(), "666888")
	ctx, span := trace.StartSpan(ctx, "caller-op")
	defer span.End()

	var resp map[string]string
	err = cli.DoJSON(ctx, http.MethodPost, srv.URL+"/v1/charge/998877", map[string]int{"amount": 100}, &resp)
	require.NoError(t, err)
	assert.Equal(t, "ok", resp["status"])
	assert.Equal(t, int32(3), atomic.LoadInt32(&attempts))
	assert.NotEmpty(t, capturedTraceParent)
	assert.Equal(t, "666888", capturedTenant)
}

func TestClient_CircuitBreaker_4xxExemptionAnd5xxTrip(t *testing.T) {
	var statusCode atomic.Int32
	statusCode.Store(http.StatusBadRequest)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code := int(statusCode.Load())
		w.WriteHeader(code)
	}))
	defer srv.Close()

	cli := NewClient(Config{
		ServiceName:      "flaky-downstream",
		MaxRetries:       0,
		FailureThreshold: 3,
		Cooldown:         60 * time.Millisecond,
	})

	// 1. 连续 5 次 400 Bad Request 业务错误不应触发熔断
	for i := 0; i < 5; i++ {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/items", nil)
		resp, err := cli.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, StateClosed, cli.State())
	}

	// 2. 切换为 500 Internal Server Error，连续 3 次后熔断器进入 Open 状态
	statusCode.Store(http.StatusInternalServerError)
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/items", nil)
		resp, err := cli.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
	}
	assert.Equal(t, StateOpen, cli.State())

	// Open 状态下请求立即被拒绝并返回 ErrCircuitOpen
	reqBlocked, _ := http.NewRequest(http.MethodGet, srv.URL+"/items", nil)
	_, err := cli.Do(reqBlocked)
	require.ErrorIs(t, err, ErrCircuitOpen)

	// 3. 等待 Cooldown 冷却后，State() 应自动演进为 StateHalfOpen，且下游恢复 200 OK 后探测成功恢复至 Closed
	time.Sleep(75 * time.Millisecond)
	assert.Equal(t, StateHalfOpen, cli.State())
	statusCode.Store(http.StatusOK)
	reqRecover, _ := http.NewRequest(http.MethodGet, srv.URL+"/items", nil)
	resp, err := cli.Do(reqRecover)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, StateClosed, cli.State())
}

// TestClient_ContextCancelStopsRetry 验证重试退避期间上下文取消会立即终止重试循环，不再发送后续请求。
func TestClient_ContextCancelStopsRetry(t *testing.T) {
	var attempts atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cli := NewClient(Config{
		ServiceName:    "cancel-retry-test",
		MaxRetries:     3,
		RetryBackoff:   2 * time.Second,
		DisableBreaker: true,
	}, &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if attempts.Add(1) == 1 {
				// 延迟 25ms 取消，确保首次响应返回并进入退避等待后再触发 ctx.Done()
				time.AfterFunc(25*time.Millisecond, cancel)
			}
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(strings.NewReader("unavailable")),
				Header:     make(http.Header),
			}, nil
		}),
	})

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1/retry", nil)
	require.NoError(t, err)

	start := time.Now()
	resp, err := cli.Do(req)
	elapsed := time.Since(start)

	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	require.Nil(t, resp)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(1), attempts.Load(), "ctx canceled during backoff must abort retry loop without sending another request")
	assert.Less(t, elapsed, time.Second, "canceled retry should return promptly instead of waiting full backoff")
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
