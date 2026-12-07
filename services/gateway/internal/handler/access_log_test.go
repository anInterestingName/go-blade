package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/ratelimit"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type accessLogErrorSystemMock struct {
	runtimeSystemMock
	detailErr error
}

func (m *accessLogErrorSystemMock) GetUserDetail(_ context.Context, _ *systemv1.GetUserDetailRequest, _ ...grpc.CallOption) (*systemv1.GetUserDetailResponse, error) {
	if m.detailErr != nil {
		return nil, m.detailErr
	}
	return &systemv1.GetUserDetailResponse{}, nil
}

func findAccessLogEntry(entries []map[string]any) map[string]any {
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i][logger.FieldComponent] == httpAccessLogComponent && entries[i][logger.FieldEvent] == "http.request" {
			return entries[i]
		}
	}
	return nil
}

func TestHTTPAccessLogMiddleware_NoBodyCaptureQueryMaskAndPanic(t *testing.T) {
	cap := logger.CaptureForTest(t)
	mw := httpAccessLogMiddleware(&svc.ServiceContext{}, nil)

	const reqSecret = "req-body-never-logged-secret-999"
	const respSecret = "resp-body-never-logged-secret-888"

	t.Run("no_body_capture_and_masked_truncated_query", func(t *testing.T) {
		cap.Reset()
		handler := mw(func(w http.ResponseWriter, r *http.Request) {
			ctx := tenant.WithTenant(r.Context(), "100001")
			ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1782390182301})
			backfillHTTPAccessIdentity(ctx)
			response.OkJson(ctx, w, map[string]string{"secret": respSecret})
		})

		longKeyword := strings.Repeat("中文", 300)
		req := httptest.NewRequest(http.MethodPost, "/blade-system/user/12345?token=raw-jwt-1&password=pwd123&api_key=k999&card_content=cc-secret&keyword="+longKeyword, strings.NewReader(`{"password":"`+reqSecret+`"}`))
		req.RemoteAddr = "10.0.1.24:54321"
		w := httptest.NewRecorder()
		handler(w, req)

		raw := cap.Raw()
		require.NotContains(t, raw, reqSecret, "Access Log 严禁记录 Request Body")
		require.NotContains(t, raw, respSecret, "Access Log 严禁记录 Response Body")
		require.NotContains(t, raw, "raw-jwt-1")
		require.NotContains(t, raw, "pwd123")
		require.NotContains(t, raw, "k999")
		require.NotContains(t, raw, "cc-secret")

		entry := findAccessLogEntry(cap.Entries())
		require.NotNil(t, entry)
		require.Equal(t, "INFO", entry[logger.FieldLevel])
		require.Equal(t, http.MethodPost, entry[logger.FieldHTTPMethod])
		require.Equal(t, "/blade-system/user/:id", entry[logger.FieldHTTPRoute])
		require.Equal(t, float64(http.StatusOK), entry[logger.FieldHTTPStatus])
		require.Equal(t, float64(xerr.OK), entry[logger.FieldBizCode])
		require.Equal(t, "10.0.1.24", entry[logger.FieldClientIP])
		require.Equal(t, "100001", entry[logger.FieldTenantID])
		require.Equal(t, "1782390182301", entry[logger.FieldUserID])

		q, _ := entry[logger.FieldQuery].(string)
		require.NotEmpty(t, q)
		require.True(t, utf8.ValidString(q), "截断后的 query 必须保持合法 UTF-8")
		require.LessOrEqual(t, utf8.RuneCountInString(q), maxAccessLogQueryRunes)
		require.Contains(t, q, "token=******")
		require.Contains(t, q, "password=******")
		require.Contains(t, q, "api_key=******")
		require.Contains(t, q, "card_content=******")
	})

	t.Run("panic_logs_error_and_rethrows", func(t *testing.T) {
		cap.Reset()
		handler := mw(func(http.ResponseWriter, *http.Request) {
			panic("simulated downstream panic")
		})
		req := httptest.NewRequest(http.MethodGet, "/blade-system/panic-path", nil)
		require.Panics(t, func() {
			handler(httptest.NewRecorder(), req)
		})
		entry := findAccessLogEntry(cap.Entries())
		require.NotNil(t, entry)
		require.Equal(t, "ERROR", entry[logger.FieldLevel])
		require.Equal(t, float64(http.StatusInternalServerError), entry[logger.FieldHTTPStatus])
	})

	t.Run("flusher_preserved_for_sse", func(t *testing.T) {
		cap.Reset()
		var flushed bool
		handler := mw(func(w http.ResponseWriter, _ *http.Request) {
			flusher, ok := w.(http.Flusher)
			require.True(t, ok, "accessLogResponseWriter 必须实现 http.Flusher 以兼容 SSE")
			flusher.Flush()
			flushed = true
		})
		handler(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/blade-desk/notice/stream", nil))
		require.True(t, flushed)
	})
}

func TestGatewayRegisterHandlers_AccessLogCoverageAndErrorLogSensitiveKeys(t *testing.T) {
	tpHolder, err := trace.InitTracer(trace.Config{ServiceName: "service-gateway", Disabled: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tpHolder.Shutdown(context.Background()) })

	cap := logger.CaptureForTest(t)
	errMem := errorlog.NewMemoryRecorder()
	sysMock := &accessLogErrorSystemMock{
		runtimeSystemMock: runtimeSystemMock{
			role:          "administrator",
			realtimePerms: []string{commercev1.PermissionPaymentSettingsView},
		},
	}

	s := &svc.ServiceContext{
		CommerceClient:        &commerceMock{},
		CommercePaymentClient: &paymentClientFixture{},
		SystemClient:          sysMock,
		TokenValidator:        commerceValidator{},
		HealthChecker:         health.NewChecker(),
		AuditRecorder:         auditlog.NewMemoryRecorder(),
		ErrorRecorder:         errMem,
	}
	s.Config.CommerceTenantID = "shop"

	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)
	server.AddRoute(rest.Route{
		Method: http.MethodPost,
		Path:   "/blade-test/error-mask",
		Handler: func(w http.ResponseWriter, r *http.Request) {
			response.ResultResponse(r.Context(), w, nil, status.Error(codes.Internal, "downstream db crash"))
		},
	})

	// 1. 探针 /healthz/live 与 /metrics 走 DEBUG 级别
	for _, probePath := range []string{"/healthz/live", "/metrics"} {
		cap.Reset()
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest(http.MethodGet, probePath, nil))
		require.Equal(t, http.StatusOK, w.Code)
		entry := findAccessLogEntry(cap.Entries())
		require.NotNil(t, entry, "probe %s 应输出 Access Log", probePath)
		require.Equal(t, "DEBUG", entry[logger.FieldLevel])
		require.Equal(t, probePath, entry[logger.FieldHTTPRoute])
	}

	// 2. 已认证 GET 读请求：INFO + trace_id/span_id + 回填 tenant_id/user_id + biz_code=200
	cap.Reset()
	reqOK := httptest.NewRequest(http.MethodGet, commercePaymentPath+"/settings", nil)
	reqOK.Header.Set("Blade-Auth", "buyer")
	wOK := httptest.NewRecorder()
	server.ServeHTTP(wOK, reqOK)
	require.Equal(t, http.StatusOK, wOK.Code)
	require.Contains(t, wOK.Body.String(), `"success":true`, "unexpected body: %s", wOK.Body.String())

	entryOK := findAccessLogEntry(cap.Entries())
	require.NotNil(t, entryOK)
	require.Equal(t, "INFO", entryOK[logger.FieldLevel])
	require.Equal(t, http.MethodGet, entryOK[logger.FieldHTTPMethod])
	require.Equal(t, commercePaymentPath+"/settings", entryOK[logger.FieldHTTPRoute])
	require.Equal(t, float64(http.StatusOK), entryOK[logger.FieldHTTPStatus])
	require.Equal(t, float64(xerr.OK), entryOK[logger.FieldBizCode])
	require.Equal(t, "shop", entryOK[logger.FieldTenantID])
	require.Equal(t, "7", entryOK[logger.FieldUserID])
	require.NotEmpty(t, entryOK[logger.FieldTraceID])
	require.NotEmpty(t, entryOK[logger.FieldSpanID])

	// 2b. 含敏感查询串的 GET 请求：INFO + RawQuery 脱敏
	cap.Reset()
	wPing := httptest.NewRecorder()
	server.ServeHTTP(wPing, httptest.NewRequest(http.MethodGet, "/ping?token=leak-me&page=1", nil))
	require.Equal(t, http.StatusOK, wPing.Code)
	entryPing := findAccessLogEntry(cap.Entries())
	require.NotNil(t, entryPing)
	require.Equal(t, "INFO", entryPing[logger.FieldLevel])
	require.NotContains(t, cap.Raw(), "leak-me")
	require.Contains(t, entryPing[logger.FieldQuery], "token=******")
	require.Contains(t, entryPing[logger.FieldQuery], "page=1")

	// 3. 401 未鉴权拦截：WARN + http_status=401
	cap.Reset()
	w401 := httptest.NewRecorder()
	server.ServeHTTP(w401, httptest.NewRequest(http.MethodGet, commercePaymentPath+"/settings", nil))
	require.Equal(t, http.StatusUnauthorized, w401.Code)

	entry401 := findAccessLogEntry(cap.Entries())
	require.NotNil(t, entry401)
	require.Equal(t, "WARN", entry401[logger.FieldLevel])
	require.Equal(t, float64(http.StatusUnauthorized), entry401[logger.FieldHTTPStatus])

	// 4. 403 越权拦截：WARN + 保留已回填的 tenant_id 与 user_id
	cap.Reset()
	sysMock.realtimePerms = []string{"*", "*:*:*"}
	req403 := httptest.NewRequest(http.MethodGet, commercePaymentPath+"/settings", nil)
	req403.Header.Set("Blade-Auth", "buyer")
	w403 := httptest.NewRecorder()
	server.ServeHTTP(w403, req403)
	require.Equal(t, http.StatusForbidden, w403.Code)

	entry403 := findAccessLogEntry(cap.Entries())
	require.NotNil(t, entry403)
	require.Equal(t, "WARN", entry403[logger.FieldLevel])
	require.Equal(t, float64(http.StatusForbidden), entry403[logger.FieldHTTPStatus])
	require.Equal(t, "shop", entry403[logger.FieldTenantID])
	require.Equal(t, "7", entry403[logger.FieldUserID])

	// 5. 500 内部故障：Access Log 记 ERROR（且 ResultResponse 不再重复输出 gRPC Internal ERROR），
	//    同时验证 routes.go 已向 ErrorLogMiddleware 透传 gatewaySensitiveKeys 对 card_content / api_key 脱敏
	cap.Reset()
	beforeErrCount := len(errMem.Entries())
	sysMock.detailErr = status.Error(codes.Internal, "downstream db crash")
	req500 := httptest.NewRequest(http.MethodGet, "/blade-system/user/detail?id=7", nil)
	req500.Header.Set("Blade-Auth", "buyer")
	w500 := httptest.NewRecorder()
	server.ServeHTTP(w500, req500)
	require.Equal(t, http.StatusOK, w500.Code)

	entries500 := cap.Entries()
	entry500 := findAccessLogEntry(entries500)
	require.NotNil(t, entry500)
	require.Equal(t, "ERROR", entry500[logger.FieldLevel])
	require.Equal(t, float64(xerr.ServerCommonError), entry500[logger.FieldBizCode])
	// ResultResponse 对下游 gRPC Internal 错误不再重复刷 ERROR，整条链路仅 1 条 ERROR（Access Log）
	errorCount := 0
	for _, e := range entries500 {
		if e[logger.FieldLevel] == "ERROR" {
			errorCount++
		}
	}
	require.Equal(t, 1, errorCount, "下游 gRPC Internal 故障在网关层不应重复刷多条 ERROR: %s", cap.Raw())

	reqMask := httptest.NewRequest(http.MethodPost, "/blade-test/error-mask?card_content=secret-card-code&api_key=secret-api-k",
		strings.NewReader(`{"card_content":"body-card-secret","api_key":"body-api-secret","safe":"ok"}`))
	reqMask.Header.Set("Content-Type", "application/json")
	reqMask.Header.Set("Blade-Auth", "buyer")
	wMask := httptest.NewRecorder()
	server.ServeHTTP(wMask, reqMask)
	require.Equal(t, http.StatusOK, wMask.Code)

	errEntries := errMem.Entries()
	require.Greater(t, len(errEntries), beforeErrCount)
	lastErrEntry := errEntries[len(errEntries)-1]
	require.NotContains(t, lastErrEntry.Query, "secret-card-code")
	require.NotContains(t, lastErrEntry.Query, "secret-api-k")
	require.Contains(t, lastErrEntry.Query, "card_content=******")
	require.Contains(t, lastErrEntry.Query, "api_key=******")
	require.NotContains(t, lastErrEntry.RequestBody, "body-card-secret")
	require.NotContains(t, lastErrEntry.RequestBody, "body-api-secret")
	require.Contains(t, lastErrEntry.RequestBody, `"card_content":"******"`)
	require.Contains(t, lastErrEntry.RequestBody, `"api_key":"******"`)

	// 6. 429 限流拦截：WARN + http_status=429 + biz_code=429
	t.Run("rate_limit_429_logged_as_warn", func(t *testing.T) {
		cap.Reset()
		rlSvc := &svc.ServiceContext{
			SystemClient:   &runtimeSystemMock{role: "administrator"},
			TokenValidator: commerceValidator{},
			HealthChecker:  health.NewChecker(),
			RateLimiter:    ratelimit.NewLimiter(ratelimit.Config{Rate: 1, Window: time.Minute}),
			AuditRecorder:  auditlog.NewMemoryRecorder(),
			ErrorRecorder:  errorlog.NewMemoryRecorder(),
		}
		rlServer := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
		t.Cleanup(rlServer.Stop)
		RegisterHandlers(rlServer, rlSvc)

		req1 := httptest.NewRequest(http.MethodGet, "/ping", nil)
		req1.RemoteAddr = "192.0.2.10:12345"
		w1 := httptest.NewRecorder()
		rlServer.ServeHTTP(w1, req1)
		require.Equal(t, http.StatusOK, w1.Code)

		cap.Reset()
		req2 := httptest.NewRequest(http.MethodGet, "/ping", nil)
		req2.RemoteAddr = "192.0.2.10:12345"
		w2 := httptest.NewRecorder()
		rlServer.ServeHTTP(w2, req2)
		require.Equal(t, http.StatusTooManyRequests, w2.Code)

		entry429 := findAccessLogEntry(cap.Entries())
		require.NotNil(t, entry429)
		require.Equal(t, "WARN", entry429[logger.FieldLevel])
		require.Equal(t, float64(http.StatusTooManyRequests), entry429[logger.FieldHTTPStatus])
		require.Equal(t, float64(http.StatusTooManyRequests), entry429[logger.FieldBizCode])
	})
}
