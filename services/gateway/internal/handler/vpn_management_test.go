package handler

import (
	"context"
	"encoding/json"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vpnManageSystem struct {
	systemv1.SystemServiceClient
}

func (vpnManageSystem) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	permissions := []string{v1.PermissionAccountView}
	if req.GetUserId() == 7 {
		permissions = append(permissions, v1.PermissionAccountQuota)
	}
	if req.GetUserId() == 8 || req.GetUserId() == 9 {
		permissions = append(permissions, v1.PermissionAccountCreate)
	}
	if req.GetUserId() == 9 {
		permissions = append(permissions, v1.PermissionPanelView, v1.PermissionAccountOperations)
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{Id: req.GetUserId(), TenantId: tenant.FromTenant(ctx), Status: 1}, Permissions: permissions,
	}, nil
}

type vpnManageRPC struct {
	v1.VPNServiceClient
	last    *v1.AccountChangeRequest
	listErr error
}

func (m *vpnManageRPC) ListAccountOperations(_ context.Context, _ *v1.ListAccountOperationsRequest, _ ...grpc.CallOption) (*v1.ListAccountOperationsResponse, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	return &v1.ListAccountOperationsResponse{
		Records: []*v1.AccountOperation{{
			Id:        9223372036854775807,
			AccountId: 9223372036854775806,
			PanelKey:  "hk",
			Action:    "quota",
			State:     "completed",
			XrayState: "verified",
			UpdatedAt: "2026-12-03T10:00:00Z",
		}},
	}, nil
}

func (m *vpnManageRPC) SubmitAccountChange(_ context.Context, req *v1.AccountChangeRequest, _ ...grpc.CallOption) (*v1.AccountOperation, error) {
	m.last = req
	panel := "hk"
	if req.PanelId != nil {
		panel = "sg"
	}
	return &v1.AccountOperation{Id: 9223372036854775807, AccountId: req.AccountId, Action: req.Action, State: "unverified", XrayState: "unverified", PanelKey: panel}, nil
}

// TestVPNManagementRoutes 验证固定动作、精确权限、字符串配额及 DTO。
func TestVPNManagementRoutes(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-management-secret"}})
	t.Cleanup(s.Close)
	s.SystemClient = vpnManageSystem{}
	mock := &vpnManageRPC{}
	s.VPNClient = mock
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	call := func(action, body, tid string, userID int64) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, vpnAccountsPath+"/manage/"+action, strings.NewReader(body))
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tid, UserID: userID})
		require.NoError(t, err)
		r.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		r.Header.Set("Blade-Tenant-Id", tid)
		out := httptest.NewRecorder()
		web.ServeHTTP(out, r)
		return out
	}
	const input = `{"requestId":"managed-change-fixture","accountId":"99","quotaBytes":"9223372036854775807"}`
	require.Equal(t, http.StatusForbidden, call("quota", input, "100001", 8).Code)
	require.Equal(t, http.StatusForbidden, call("expiry", input, "100001", 7).Code)
	require.Nil(t, mock.last)
	withTenant := strings.Replace(input, "{", `{"tenantId":"000000",`, 1)
	require.Contains(t, call("quota", withTenant, "100001", 7).Body.String(), `"success":false`)
	require.Nil(t, mock.last)
	out := call("quota", input, "100001", 7)
	require.Equal(t, http.StatusOK, out.Code)
	require.NotNil(t, mock.last)
	require.Equal(t, "quota", mock.last.GetAction())
	require.EqualValues(t, 9223372036854775807, mock.last.GetQuotaBytes())
	require.Contains(t, out.Body.String(), `"id":"9223372036854775807"`)
	require.Contains(t, out.Body.String(), `"xrayState":"unverified"`)
	require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
	forged := strings.Replace(input, "{", `{"panelId":"18",`, 1)
	require.Contains(t, call("quota", forged, "100001", 7).Body.String(), `"success":false`)
	require.Nil(t, mock.last.PanelId)
	const create = `{"requestId":"managed-create-fixture","ownerUserId":"22","quotaBytes":"0","expiresAt":0}`
	out = call("create", create, "100001", 8)
	require.Contains(t, out.Body.String(), `"panelKey":"hk"`)
	selected := strings.Replace(create, "{", `{"panelId":"9223372036854775804",`, 1)
	require.Contains(t, call("create", selected, "000000", 8).Body.String(), "无 VPN 面板查看权限")
	require.Nil(t, mock.last.PanelId)
	require.Contains(t, call("create", selected, "100001", 9).Body.String(), "无 VPN 面板查看权限")
	require.Nil(t, mock.last.PanelId)
	out = call("create", selected, "000000", 9)
	require.Contains(t, out.Body.String(), `"panelKey":"sg"`)
	require.EqualValues(t, 9223372036854775804, mock.last.GetPanelId())
}

// TestVPNManagementRoutes_ListOperationsErrorMappingAndVO 验证 ListAccountOperations 权限、扁平数组 VO、严格查询与 503/400 错误映射。
func TestVPNManagementRoutes_ListOperationsErrorMappingAndVO(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-mgmt-ops-secret-32ch"}})
	t.Cleanup(s.Close)
	s.SystemClient = vpnManageSystem{}
	mock := &vpnManageRPC{}
	s.VPNClient = mock
	failures := errorlog.NewMemoryRecorder()
	s.AuditRecorder, s.ErrorRecorder = auditlog.NewMemoryRecorder(), failures
	s.AuditPipeline, s.ErrorPipeline = nil, nil

	webConf := rest.RestConf{Host: "127.0.0.1", Port: 0}
	webConf.Middlewares.Log = false
	web := rest.MustNewServer(webConf)
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)

	call := func(suffix string, userID int64) (int, gatewayJSONEnvelope, http.Header) {
		r := httptest.NewRequest(http.MethodGet, vpnAccountsPath+"/operations"+suffix, nil)
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: userID})
		require.NoError(t, err)
		r.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		r.Header.Set("Blade-Tenant-Id", "100001")
		out := httptest.NewRecorder()
		web.ServeHTTP(out, r)
		var env gatewayJSONEnvelope
		_ = json.Unmarshal(out.Body.Bytes(), &env)
		return out.Code, env, out.Header()
	}

	// 1. 无 vpn:account:operations 权限拒绝
	httpCode, _, _ := call("", 8)
	require.Equal(t, http.StatusForbidden, httpCode)

	// 2. 正常返回扁平数组 VO
	httpCode, env, hdr := call("", 9)
	require.Equal(t, http.StatusOK, httpCode)
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))
	require.True(t, env.Success)
	var rows []map[string]any
	require.NoError(t, json.Unmarshal(env.Data, &rows))
	require.Len(t, rows, 1)
	require.Equal(t, "9223372036854775807", rows[0]["id"])
	require.Equal(t, "9223372036854775806", rows[0]["accountId"])
	require.Equal(t, "hk", rows[0]["panelKey"])
	require.Equal(t, "verified", rows[0]["xrayState"])

	// 3. 禁止多余查询参数
	httpCode, env, _ = call("?foo=bar", 9)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)

	// 4. Unavailable / DeadlineExceeded -> 503 且不触发 errorRecorder
	for _, tc := range []struct {
		name   string
		rpcErr error
	}{
		{"unavailable", status.Error(codes.Unavailable, "操作记录暂不可查询")},
		{"deadline_exceeded", status.Error(codes.DeadlineExceeded, "deadline exceeded")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock.listErr = tc.rpcErr
			httpCode, env, _ := call("", 9)
			require.Equal(t, http.StatusOK, httpCode)
			require.False(t, env.Success)
			require.Equal(t, 503, env.Code)
			require.Equal(t, "VPN 账户数据暂不可用", env.Msg)
			require.Empty(t, failures.Entries())
		})
	}

	// 5. FailedPrecondition -> 400 原文
	mock.listErr = status.Error(codes.FailedPrecondition, "操作查询前置条件不满足")
	httpCode, env, _ = call("", 9)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)
	require.Equal(t, "操作查询前置条件不满足", env.Msg)
	require.Empty(t, failures.Entries())
}
