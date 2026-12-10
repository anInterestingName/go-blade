package httpclient

import (
	"context"
	"errors"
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

type failingReadCloser struct {
	err error
}

func (f failingReadCloser) Read([]byte) (int, error) { return 0, f.err }
func (f failingReadCloser) Close() error             { return nil }

// TestClient_HalfOpenBreaker_BodyReadFailureAndPanicReleaseSlot 验证半开状态下遇到
// io.ReadAll 失败或下游 panic 时 defer 必录失败，熔断器能够回退 Open 并在冷却后恢复。
func TestClient_HalfOpenBreaker_BodyReadFailureAndPanicReleaseSlot(t *testing.T) {
	var shouldPanic atomic.Bool
	var shouldFail atomic.Bool
	shouldFail.Store(true)

	cli := NewClient(Config{
		ServiceName:      "half-open-guard",
		MaxRetries:       1,
		FailureThreshold: 1,
		Cooldown:         25 * time.Millisecond,
	}, &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if shouldPanic.Load() {
				panic("simulated transport panic")
			}
			if shouldFail.Load() {
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Body:       io.NopCloser(strings.NewReader("err")),
					Header:     make(http.Header),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader("ok")),
				Header:     make(http.Header),
			}, nil
		}),
	})

	// 1. 触发一次 500 故障使熔断器进入 Open
	reqTrip, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1/trip", nil)
	resp, err := cli.Do(reqTrip)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, StateOpen, cli.State())

	// 2. 冷却进入 HalfOpen 后，构造 io.ReadAll 失败的请求体：不得永久卡死 HalfOpen
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, StateHalfOpen, cli.State())
	reqBadBody, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1/bad-body", failingReadCloser{err: errors.New("read failed")})
	_, err = cli.Do(reqBadBody)
	require.ErrorContains(t, err, "read outbound request body failed")
	require.Equal(t, StateOpen, cli.State(), "io.ReadAll failure in HalfOpen must record breaker failure and return to Open")

	// 3. 再次冷却进入 HalfOpen 后，在 Transport 中触发 panic：不得永久卡死 HalfOpen
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, StateHalfOpen, cli.State())
	shouldPanic.Store(true)
	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		reqPanic, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1/panic", nil)
		_, _ = cli.Do(reqPanic)
	}()
	require.Equal(t, "simulated transport panic", recovered)
	require.Equal(t, StateOpen, cli.State(), "panic in HalfOpen must record breaker failure and return to Open")

	// 4. 恢复正常响应并等待冷却后，探测请求必须成功放行并恢复 Closed
	shouldPanic.Store(false)
	shouldFail.Store(false)
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, StateHalfOpen, cli.State())
	reqOK, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1/ok", nil)
	respOK, err := cli.Do(reqOK)
	require.NoError(t, err)
	_ = respOK.Body.Close()
	require.Equal(t, StateClosed, cli.State())
}

func TestClient_MaxRetriesZero_StreamsBodyWithoutBuffering(t *testing.T) {
	var seenBody io.ReadCloser
	cli := NewClient(Config{
		ServiceName:    "stream-no-retry",
		MaxRetries:     0,
		DisableBreaker: true,
	}, &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			seenBody = r.Body
			data, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(string(data))),
				Header:     make(http.Header),
			}, nil
		}),
	})

	origBody := io.NopCloser(strings.NewReader("streaming-payload"))
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1/upload", origBody)
	require.NoError(t, err)
	resp, err := cli.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	// 未开启重试时应原样透传 req.Body，而非预先 io.ReadAll 缓存整包字节。
	assert.Equal(t, origBody, seenBody)
}

func TestClient_DoJSON_DrainsNon2xxAndBoundsResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/non2xx":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(strings.Repeat("not-found-", 8000)))
		case "/huge":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"data":"` + strings.Repeat("a", int(maxDoJSONResponseBytes)+10) + `"}`))
		}
	}))
	defer srv.Close()

	cli := NewClient(Config{
		ServiceName:    "drain-bound-test",
		DisableBreaker: true,
	})
	tr, ok := cli.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	assert.Equal(t, 64, tr.MaxIdleConnsPerHost)

	err := cli.DoJSON(context.Background(), http.MethodGet, srv.URL+"/non2xx", nil, nil)
	require.ErrorContains(t, err, "status 404")

	// 验证 DoJSON 响应体受 io.LimitReader 上限保护。
	err = cli.DoJSON(context.Background(), http.MethodGet, srv.URL+"/huge", nil, &map[string]any{})
	require.ErrorContains(t, err, "exceeds max allowed size")
}

func TestNewClient_RawClientNilTransportGetsPooledCopyWithoutMutatingCaller(t *testing.T) {
	raw := &http.Client{Timeout: 7 * time.Second}
	cli := NewClient(Config{ServiceName: "raw-nil-transport"}, raw)

	assert.Nil(t, raw.Transport)
	assert.NotSame(t, raw, cli.httpClient)
	assert.Equal(t, 7*time.Second, cli.httpClient.Timeout)

	tr, ok := cli.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	assert.Equal(t, 64, tr.MaxIdleConnsPerHost)
	assert.GreaterOrEqual(t, tr.MaxIdleConns, 128)
}
