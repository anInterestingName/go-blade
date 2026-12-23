package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const fixtureSubscriptionLink = "https://panel.example/sub/fixture-private-subscription"

type subscriptionSystemMock struct{ systemv1.SystemServiceClient }

// GetUser 返回指定用户的实时权限。
func (subscriptionSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	permissions := []string{v1.PermissionSubscriptionView, "vpn:subscription:*"}
	if !req.GetIdentityOnly() && req.GetUserId() == 7 {
		permissions = append(permissions, v1.PermissionSubscriptionLink, v1.PermissionSubscriptionGrant)
	}
	return &systemv1.GetUserResponse{User: &systemv1.UserInfo{
		Id: req.GetUserId(), TenantId: tenant.FromTenant(ctx), Status: 1,
	}, Permissions: permissions}, nil
}

type subscriptionVPNMock struct {
	v1.VPNServiceClient
	grants        int
	links         int
	cancels       int
	grantErr      error
	listMineErr   error
	cancelErr     error
	lastGrantReq  *v1.GrantSubscriptionRequest
	lastCancelReq *v1.CancelMyDowngradeRequest
}

// GrantSubscription 接收网关精确解码的发放请求。
func (m *subscriptionVPNMock) GrantSubscription(_ context.Context, in *v1.GrantSubscriptionRequest, _ ...grpc.CallOption) (*v1.SubscriptionView, error) {
	m.grants++
	m.lastGrantReq = in
	if m.grantErr != nil {
		return nil, m.grantErr
	}
	return &v1.SubscriptionView{
		Id:               in.GetVersionId(),
		PlanId:           1001,
		VersionId:        in.GetVersionId(),
		VersionNo:        1,
		PlanName:         "HK Pro",
		DurationDays:     30,
		QuotaBytes:       107374182400,
		State:            "processing",
		StartsAt:         1700000000,
		ExpiresAt:        1702592000,
		ServiceExpiresAt: 1702592000,
	}, nil
}

// ListMySubscriptions 返回没有凭据的订阅列表。
func (m *subscriptionVPNMock) ListMySubscriptions(context.Context, *v1.ListMySubscriptionsRequest, ...grpc.CallOption) (*v1.ListMySubscriptionsResponse, error) {
	if m.listMineErr != nil {
		return nil, m.listMineErr
	}
	return &v1.ListMySubscriptionsResponse{Current: 1, Size: 10, Total: 1,
		Records: []*v1.SubscriptionView{{Id: 9007199254740993, VersionId: 11, State: "active"}},
		Summary: &v1.SubscriptionSummary{
			CurrentPeriod: &v1.SubscriptionView{
				Id: 9007199254740993, VersionId: 11, State: "active", QuotaBytes: 9007199254740993,
				NodeState: "confirmed", NodeNames: []string{"Hong Kong"},
			},
			CurrentPeriodEndsAt: 100, PurchasedUntil: 200, NextTrafficResetAt: 100,
			NodeChangeFailureCode: "inbound_unavailable",
		}}, nil
}

// GetMySubscriptionLink 只通过单独方法返回链接，并模拟异常结果。
func (m *subscriptionVPNMock) GetMySubscriptionLink(_ context.Context, in *v1.SubscriptionIDRequest, _ ...grpc.CallOption) (*v1.SubscriptionLink, error) {
	m.links++
	if in.GetId() == 99 {
		return nil, status.Error(codes.Internal, fixtureSubscriptionLink)
	}
	return &v1.SubscriptionLink{Url: fixtureSubscriptionLink}, nil
}

// CancelMyPendingDowngrade 模拟取消待生效降级预约并返回更新后的订阅视图。
func (m *subscriptionVPNMock) CancelMyPendingDowngrade(_ context.Context, in *v1.CancelMyDowngradeRequest, _ ...grpc.CallOption) (*v1.SubscriptionView, error) {
	m.cancels++
	m.lastCancelReq = in
	if m.cancelErr != nil {
		return nil, m.cancelErr
	}
	return &v1.SubscriptionView{
		Id:          in.GetId(),
		VersionId:   11,
		State:       "cancelled",
		ChangeType:  "downgrade",
		CancelState: "cancelled",
		CancelledAt: 1700000123,
	}, nil
}

// TestVPNSubscriptionRoutes 验证精确动作权限、幂等重投和单独获取链接的可观测边界。
func TestVPNSubscriptionRoutes(t *testing.T) {
	previous := otel.GetTracerProvider()
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		_ = provider.Shutdown(context.Background())
	})
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-subscription-secret"}})
	t.Cleanup(s.Close)
	client := &subscriptionVPNMock{}
	s.SystemClient, s.VPNClient = subscriptionSystemMock{}, client
	audit, failures := auditlog.NewMemoryRecorder(), errorlog.NewMemoryRecorder()
	s.AuditRecorder, s.ErrorRecorder = audit, failures
	s.AuditPipeline, s.ErrorPipeline = nil, nil
	webConf := rest.RestConf{Host: "127.0.0.1"}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	call := func(method, path, body string, user int64) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, vpnSubscriptionsPath+path, strings.NewReader(body))
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "tenant-a", UserID: user})
		require.NoError(t, err)
		req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		req.Header.Set(tenant.HeaderTenantID, "tenant-a")
		req.Header.Set("Content-Type", "application/json")
		out := httptest.NewRecorder()
		web.ServeHTTP(out, req)
		return out
	}
	const grant = `{"ownerUserId":"22","panelId":"33","versionId":"9007199254740993","requestId":"repeatable-grant-key"}`
	require.Equal(t, http.StatusForbidden, call(http.MethodPost, "/grant", grant, 8).Code)
	for range 2 {
		out := call(http.MethodPost, "/grant", grant, 7)
		require.Contains(t, out.Body.String(), `"id":"9007199254740993"`)
	}
	require.Equal(t, 2, client.grants)
	out := call(http.MethodGet, "/mine", "", 8)
	require.Contains(t, out.Body.String(), `"id":"9007199254740993"`)
	require.Contains(t, out.Body.String(), `"summary":{"currentPeriod":{"id":"9007199254740993"`)
	require.Contains(t, out.Body.String(), `"quotaBytes":"9007199254740993"`)
	require.Contains(t, out.Body.String(), `"currentPeriodEndsAt":100,"purchasedUntil":200,"nextTrafficResetAt":100`)
	require.Contains(t, out.Body.String(), `"nodeNames":["Hong Kong"],"nodeState":"confirmed"`)
	require.Contains(t, out.Body.String(), `"nodeChangeFailureCode":"inbound_unavailable"`)
	require.NotContains(t, out.Body.String(), fixtureSubscriptionLink)
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, "/mine/link?id=33", "", 8).Code)
	require.Zero(t, client.links)
	out = call(http.MethodGet, "/mine/link?id=33", "", 7)
	require.Contains(t, out.Body.String(), fixtureSubscriptionLink)
	require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
	out = call(http.MethodGet, "/mine/link?id=99", "", 7)
	require.NotContains(t, out.Body.String(), fixtureSubscriptionLink)
	require.Equal(t, 2, client.links)

	records, err := json.Marshal(audit.Entries())
	require.NoError(t, err)
	require.Contains(t, string(records), "/mine/link")
	require.NotContains(t, string(records), fixtureSubscriptionLink)
	errors, err := json.Marshal(failures.Entries())
	require.NoError(t, err)
	require.NotContains(t, string(errors), fixtureSubscriptionLink)
	require.NotEmpty(t, spans.Ended())
	for _, span := range spans.Ended() {
		require.NotContains(t, fmt.Sprint(span.Name(), span.Status().Description, span.Attributes(), span.Events()), fixtureSubscriptionLink)
	}
}

// TestVPNSubscriptionRoutes_ErrorMappingAndStrictValidation 验证挂载路由对领域错误码映射、严格 JSON 与 id_string 校验以及零误报。
func TestVPNSubscriptionRoutes_ErrorMappingAndStrictValidation(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-sub-error-secret-32c"}})
	t.Cleanup(s.Close)
	client := &subscriptionVPNMock{}
	s.SystemClient, s.VPNClient = subscriptionSystemMock{}, client
	audit, failures := auditlog.NewMemoryRecorder(), errorlog.NewMemoryRecorder()
	s.AuditRecorder, s.ErrorRecorder = audit, failures
	s.AuditPipeline, s.ErrorPipeline = nil, nil

	webConf := rest.RestConf{Host: "127.0.0.1"}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)

	call := func(method, path, body string, user int64) (int, gatewayJSONEnvelope, http.Header) {
		req := httptest.NewRequest(method, vpnSubscriptionsPath+path, strings.NewReader(body))
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "tenant-a", UserID: user})
		require.NoError(t, err)
		req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		req.Header.Set(tenant.HeaderTenantID, "tenant-a")
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		out := httptest.NewRecorder()
		web.ServeHTTP(out, req)
		return out.Code, decodeEnvelope(t, out), out.Header()
	}

	const validGrant = `{"requestId":"grant-req-valid-001","ownerUserId":"22","panelId":"33","versionId":"9007199254740993"}`

	// 1. GrantSubscription 领域错误映射（FailedPrecondition/AlreadyExists -> 400 原文, Unavailable/DeadlineExceeded -> 503，不触发 errorRecorder）
	for _, tc := range []struct {
		name     string
		rpcErr   error
		wantCode int
		wantMsg  string
	}{
		{"failed_precondition", status.Error(codes.FailedPrecondition, "用户已有有效或待开通订阅"), 400, "用户已有有效或待开通订阅"},
		{"already_exists", status.Error(codes.AlreadyExists, "同一请求标识已用于其他订阅"), 400, "同一请求标识已用于其他订阅"},
		{"unavailable", status.Error(codes.Unavailable, "VPN 订阅开通未启用"), 503, "VPN 订阅服务暂不可用"},
		{"deadline_exceeded", status.Error(codes.DeadlineExceeded, "context deadline exceeded"), 503, "VPN 订阅服务暂不可用"},
	} {
		t.Run("grant_"+tc.name, func(t *testing.T) {
			client.grantErr = tc.rpcErr
			httpCode, env, hdr := call(http.MethodPost, "/grant", validGrant, 7)
			require.Equal(t, http.StatusOK, httpCode)
			require.Equal(t, "no-store", hdr.Get("Cache-Control"))
			require.False(t, env.Success)
			require.Equal(t, tc.wantCode, env.Code)
			require.Equal(t, tc.wantMsg, env.Msg)
			require.Empty(t, failures.Entries(), "领域错误与 503 降级不应触发 internal errorRecorder")
		})
	}
	client.grantErr = nil

	// 2. GrantSubscription 严格 camelCase 与 id_string 负向校验（不触达下游 gRPC）
	grantsBefore := client.grants
	for _, tc := range []struct {
		name string
		body string
	}{
		{"snake_case_request_id", `{"request_id":"grant-req-01","ownerUserId":"22","panelId":"33","versionId":"100"}`},
		{"unknown_field", `{"requestId":"grant-req-01","ownerUserId":"22","panelId":"33","versionId":"100","extra":"x"}`},
		{"number_owner_id", `{"requestId":"grant-req-01","ownerUserId":22,"panelId":"33","versionId":"100"}`},
		{"number_version_id", `{"requestId":"grant-req-01","ownerUserId":"22","panelId":"33","versionId":100}`},
		{"number_panel_id", `{"requestId":"grant-req-01","ownerUserId":"22","panelId":33,"versionId":"100"}`},
		{"zero_owner_id", `{"requestId":"grant-req-01","ownerUserId":"0","panelId":"33","versionId":"100"}`},
		{"leading_zero_owner_id", `{"requestId":"grant-req-01","ownerUserId":"01","panelId":"33","versionId":"100"}`},
		{"leading_zero_panel_id", `{"requestId":"grant-req-01","ownerUserId":"22","panelId":"03","versionId":"100"}`},
		{"negative_version_id", `{"requestId":"grant-req-01","ownerUserId":"22","panelId":"33","versionId":"-1"}`},
		{"plus_version_id", `{"requestId":"grant-req-01","ownerUserId":"22","panelId":"33","versionId":"+1"}`},
		{"overflow_owner_id", `{"requestId":"grant-req-01","ownerUserId":"9223372036854775808","panelId":"33","versionId":"100"}`},
		{"null_required_field", `{"requestId":"grant-req-01","ownerUserId":null,"panelId":"33","versionId":"100"}`},
		{"duplicate_keys", `{"requestId":"grant-req-01","requestId":"grant-req-02","ownerUserId":"22","panelId":"33","versionId":"100"}`},
		{"trailing_tokens", `{"requestId":"grant-req-01","ownerUserId":"22","panelId":"33","versionId":"100"}{}`},
		{"whitespace_request_id", `{"requestId":"   ","ownerUserId":"22","panelId":"33","versionId":"100"}`},
	} {
		t.Run("grant_invalid_"+tc.name, func(t *testing.T) {
			httpCode, env, _ := call(http.MethodPost, "/grant", tc.body, 7)
			require.Equal(t, http.StatusOK, httpCode)
			require.False(t, env.Success)
			require.Equal(t, 400, env.Code)
			require.Equal(t, grantsBefore, client.grants)
		})
	}

	// 3. GrantSubscription BYPASS_REPLAY + camelCase VO + numeric timestamps + audit metadata
	for range 2 {
		httpCode, env, hdr := call(http.MethodPost, "/grant", validGrant, 7)
		require.Equal(t, http.StatusOK, httpCode)
		require.Equal(t, "no-store", hdr.Get("Cache-Control"))
		require.True(t, env.Success)
		var vo map[string]any
		require.NoError(t, json.Unmarshal(env.Data, &vo))
		require.Equal(t, "9007199254740993", vo["id"])
		require.Equal(t, "1001", vo["planId"])
		require.Equal(t, float64(1700000000), vo["startsAt"])
		require.Equal(t, float64(1702592000), vo["expiresAt"])
		require.Equal(t, float64(1702592000), vo["serviceExpiresAt"])
	}
	require.Equal(t, grantsBefore+2, client.grants)
	auditRaw, err := json.Marshal(audit.Entries())
	require.NoError(t, err)
	require.Contains(t, string(auditRaw), `\"object_id\":\"22\"`)

	// 4. ListMySubscriptions Unavailable/DeadlineExceeded -> 503 且不触发 internal errorRecorder；非法查询参数 -> 400
	for _, tc := range []struct {
		name   string
		rpcErr error
	}{
		{"unavailable", status.Error(codes.Unavailable, "VPN 订阅未启用")},
		{"deadline_exceeded", status.Error(codes.DeadlineExceeded, "deadline exceeded")},
	} {
		t.Run("list_mine_"+tc.name, func(t *testing.T) {
			client.listMineErr = tc.rpcErr
			httpCode, env, hdr := call(http.MethodGet, "/mine?current=1&size=10", "", 8)
			require.Equal(t, http.StatusOK, httpCode)
			require.Equal(t, "no-store", hdr.Get("Cache-Control"))
			require.False(t, env.Success)
			require.Equal(t, 503, env.Code)
			require.Equal(t, "VPN 订阅服务暂不可用", env.Msg)
			require.Empty(t, failures.Entries())
		})
	}
	client.listMineErr = nil

	for _, badQuery := range []string{"?tenantId=000000", "?current=0", "?size=51"} {
		httpCode, env, _ := call(http.MethodGet, "/mine"+badQuery, "", 8)
		require.Equal(t, http.StatusOK, httpCode)
		require.False(t, env.Success)
		require.Equal(t, 400, env.Code)
	}

	// 5. VPNClient 为 nil 时 Stage 3 直接返回 HTTP 503；errorRecorder 仅记录脱敏摘要，不泄露敏感请求体
	s.VPNClient = nil
	for idx, req := range []struct {
		method, path, body string
		user               int64
	}{
		{http.MethodPost, "/grant", validGrant, 7},
		{http.MethodGet, "/mine", "", 8},
	} {
		httpCode, env, _ := call(req.method, req.path, req.body, req.user)
		require.Equal(t, http.StatusServiceUnavailable, httpCode)
		require.False(t, env.Success)
		require.Equal(t, 503, env.Code)
		entries := failures.Entries()
		require.Len(t, entries, idx+1)
		require.NotContains(t, entries[idx].RequestBody, "grant-req-01")
	}

	// 6. CancelMyPendingDowngrade 路由验证
	s.VPNClient = client
	httpCode, env, hdr := call(http.MethodPost, "/mine/cancel-downgrade", `{"id":"9007199254740993"}`, 8)
	require.Equal(t, http.StatusOK, httpCode)
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))
	require.True(t, env.Success)
	require.Equal(t, 1, client.cancels)
	require.EqualValues(t, 9007199254740993, client.lastCancelReq.GetId())

	httpCode, env, _ = call(http.MethodPost, "/mine/cancel-downgrade", `{"id":9007199254740993}`, 8)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)

	got := vpnSubscriptionViewFromProto(&v1.SubscriptionView{
		Id:           9007199254740993,
		VersionId:    11,
		State:        "cancelled",
		CancelState:  "cancelled",
		CancelReason: "admin_account_deleted",
	})
	require.Equal(t, "admin_account_deleted", got.CancelReason)
}
