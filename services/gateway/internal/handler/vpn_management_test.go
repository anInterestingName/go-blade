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
	"github.com/go-blade/pkg/xerr"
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
	if req.GetUserId() == 10 {
		permissions = append(permissions, v1.PermissionAccountState, v1.PermissionAccountDelete)
	}
	if req.GetUserId() == 11 {
		permissions = append(permissions, v1.PermissionAccountState)
	}
	if req.GetUserId() == 12 {
		permissions = append(permissions, v1.PermissionAccountState, v1.PermissionAccountQuota, v1.PermissionAccountExpiry)
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{Id: req.GetUserId(), TenantId: tenant.FromTenant(ctx), Status: 1}, Permissions: permissions,
	}, nil
}

type vpnManageRPC struct {
	v1.VPNServiceClient
	last          *v1.AccountChangeRequest
	lastRevoke    *v1.RevokeAccountSubscriptionRequest
	lastReset     *v1.ResetAccountUsageRequest
	lastDelete    *v1.DeleteAccountRequest
	changeErr     error
	revokeErr     error
	resetErr      error
	deleteErr     error
	listErr       error
	revokeCounter int
	resetCounter  int
	deleteCounter int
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
	if m.changeErr != nil {
		return nil, m.changeErr
	}
	panel := "hk"
	if req.PanelId != nil {
		panel = "sg"
	}
	return &v1.AccountOperation{Id: 9223372036854775807, AccountId: req.AccountId, Action: req.Action, State: "unverified", Reason: req.GetReason(), XrayState: "unverified", PanelKey: panel}, nil
}

func (m *vpnManageRPC) RevokeAccountSubscription(_ context.Context, req *v1.RevokeAccountSubscriptionRequest, _ ...grpc.CallOption) (*v1.AccountView, error) {
	m.revokeCounter++
	m.lastRevoke = req
	if m.revokeErr != nil {
		return nil, m.revokeErr
	}
	return &v1.AccountView{
		Id:           req.GetAccountId(),
		Username:     "managed-user",
		OwnerUserId:  22,
		PanelId:      33,
		PanelKey:     "hk",
		RemoteState:  "available",
		Frozen:       true,
		FreezeReason: "人工冻结",
		Snapshot:     &v1.AccountSnapshot{Status: "disabled", UsedBytes: 512},
	}, nil
}

func (m *vpnManageRPC) ResetAccountUsage(_ context.Context, req *v1.ResetAccountUsageRequest, _ ...grpc.CallOption) (*v1.AccountView, error) {
	m.resetCounter++
	m.lastReset = req
	if m.resetErr != nil {
		return nil, m.resetErr
	}
	return &v1.AccountView{
		Id:          req.GetAccountId(),
		Username:    "managed-user",
		OwnerUserId: 22,
		PanelId:     33,
		PanelKey:    "hk",
		RemoteState: "available",
		Snapshot:    &v1.AccountSnapshot{Status: "active", UsedBytes: 0},
		Lifecycle: &v1.AccountLifecycleSummary{
			HasActiveSubscription:   true,
			ActiveSubscriptionCount: 1,
			LocalServiceExpiresAt:   1705000000,
			CurrentCycleExpiresAt:   1702500000,
		},
	}, nil
}

func (m *vpnManageRPC) DeleteAccount(_ context.Context, req *v1.DeleteAccountRequest, _ ...grpc.CallOption) (*v1.DeleteAccountResponse, error) {
	m.deleteCounter++
	m.lastDelete = req
	if m.deleteErr != nil {
		return nil, m.deleteErr
	}
	terminated := int32(0)
	if req.GetForce() {
		terminated = 3
	}
	return &v1.DeleteAccountResponse{
		AccountId:               req.GetAccountId(),
		Deleted:                 true,
		RemoteStatus:            "deleted",
		GhostCleaned:            false,
		TerminatedSubscriptions: terminated,
	}, nil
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

// TestVPNManagementRoutes_FreezeRevokeAndDelete 验证 state.reason 裁剪与 200 字校验、revoke/delete 新路由权限与 VO、以及 48601-48603 透传。
func TestVPNManagementRoutes_FreezeRevokeAndDelete(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-freeze-revoke-delete-32"}})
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

	call := func(action, body string, userID int64) (int, gatewayJSONEnvelope, http.Header) {
		r := httptest.NewRequest(http.MethodPost, vpnAccountsPath+"/manage/"+action, strings.NewReader(body))
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "100001", UserID: userID})
		require.NoError(t, err)
		r.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		r.Header.Set("Blade-Tenant-Id", "100001")
		r.Header.Set("Content-Type", "application/json")
		out := httptest.NewRecorder()
		web.ServeHTTP(out, r)
		return out.Code, decodeEnvelope(t, out), out.Header()
	}

	// 1. state 附带 reason：裁剪空白后恰好 200 字符放行；超出 200 字符返回 400；非 state 动作不允许 reason。
	exact200 := strings.Repeat("冻", 200)
	httpCode, env, hdr := call("state", `{"requestId":"state-freeze-reason-ok","accountId":"99","enabled":false,"reason":"  `+exact200+`  "}`, 11)
	require.Equal(t, http.StatusOK, httpCode)
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))
	require.True(t, env.Success, env.Msg)
	require.NotNil(t, mock.last)
	require.Equal(t, exact200, mock.last.GetReason())

	mock.last = nil
	over200 := strings.Repeat("冻", 201)
	httpCode, env, _ = call("state", `{"requestId":"state-freeze-reason-201","accountId":"99","enabled":false,"reason":"`+over200+`"}`, 11)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)
	require.Nil(t, mock.last)

	httpCode, env, _ = call("quota", `{"requestId":"quota-with-reason-err","accountId":"99","quotaBytes":"1024","reason":"unexpected"}`, 7)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)
	require.Nil(t, mock.last)

	// 2. POST /blade-vpn/accounts/manage/revoke：权限、参数校验、AccountView VO（含 frozen/freezeReason）与 48601 错误透传。
	httpCode, _, _ = call("revoke", `{"accountId":"99"}`, 7)
	require.Equal(t, http.StatusForbidden, httpCode)
	require.Zero(t, mock.revokeCounter)

	for _, bad := range []string{`{}`, `{"accountId":"0"}`, `{"accountId":99}`, `{"accountId":"99","extra":"x"}`} {
		httpCode, env, _ = call("revoke", bad, 11)
		require.Equal(t, http.StatusOK, httpCode)
		require.False(t, env.Success)
		require.Equal(t, 400, env.Code)
		require.Zero(t, mock.revokeCounter)
	}

	httpCode, env, hdr = call("revoke", `{"accountId":"99"}`, 11)
	require.Equal(t, http.StatusOK, httpCode)
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))
	require.True(t, env.Success)
	require.Equal(t, 1, mock.revokeCounter)
	require.EqualValues(t, 99, mock.lastRevoke.GetAccountId())
	var revokedVO map[string]any
	require.NoError(t, json.Unmarshal(env.Data, &revokedVO))
	require.Equal(t, "99", revokedVO["id"])
	require.Equal(t, true, revokedVO["frozen"])
	require.Equal(t, "人工冻结", revokedVO["freezeReason"])

	mock.revokeErr = xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountFrozen, "账户已冻结"))
	httpCode, env, _ = call("revoke", `{"accountId":"99"}`, 11)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, xerr.VPNAccountFrozen, env.Code)
	require.Equal(t, "账户已冻结", env.Msg)
	require.Empty(t, failures.Entries())
	mock.revokeErr = nil

	// 3. POST /blade-vpn/accounts/manage/delete：权限（vpn:account:delete）、严格校验、DeleteAccountResponse 与 48602 透传。
	httpCode, _, _ = call("delete", `{"accountId":"99"}`, 11)
	require.Equal(t, http.StatusForbidden, httpCode)
	require.Zero(t, mock.deleteCounter)

	for _, bad := range []string{`{}`, `{"accountId":"0"}`, `{"accountId":99}`, `{"accountId":"99","extra":"x"}`} {
		httpCode, env, _ = call("delete", bad, 10)
		require.Equal(t, http.StatusOK, httpCode)
		require.False(t, env.Success)
		require.Equal(t, 400, env.Code)
		require.Zero(t, mock.deleteCounter)
	}

	httpCode, env, hdr = call("delete", `{"accountId":"99"}`, 10)
	require.Equal(t, http.StatusOK, httpCode)
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))
	require.True(t, env.Success)
	require.Equal(t, 1, mock.deleteCounter)
	require.EqualValues(t, 99, mock.lastDelete.GetAccountId())
	var delResp map[string]any
	require.NoError(t, json.Unmarshal(env.Data, &delResp))
	require.Equal(t, "99", delResp["accountId"])
	require.Equal(t, true, delResp["deleted"])
	require.Equal(t, "deleted", delResp["remoteStatus"])
	require.Equal(t, false, delResp["ghostCleaned"])

	for _, tc := range []struct {
		name     string
		rpcErr   error
		wantCode int
		wantMsg  string
	}{
		{"delete_blocked_48602", xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountDeleteBlocked, "存在未完结管理操作")), xerr.VPNAccountDeleteBlocked, "存在未完结管理操作"},
		{"delete_confirm_48604", xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountDeleteConfirmationRequired, "存在生效订阅请强确认")), xerr.VPNAccountDeleteConfirmationRequired, "存在生效订阅请强确认"},
		{"frozen_48601", xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountFrozen, "账户已冻结")), xerr.VPNAccountFrozen, "账户已冻结"},
		{"rate_limited_48603", xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNLinkRevokeRateLimited, "操作过于频繁")), xerr.VPNLinkRevokeRateLimited, "操作过于频繁"},
		{"manual_write_disabled_48306", xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountManualWriteDisabled, "已关闭手工写")), xerr.VPNAccountManualWriteDisabled, "已关闭手工写"},
		{"raw_failed_precondition", status.Error(codes.FailedPrecondition, "前置条件失败"), xerr.RequestParamError, "前置条件失败"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock.deleteErr = tc.rpcErr
			httpCode, env, _ := call("delete", `{"accountId":"99"}`, 10)
			require.Equal(t, http.StatusOK, httpCode)
			require.False(t, env.Success)
			require.Equal(t, tc.wantCode, env.Code)
			require.Equal(t, tc.wantMsg, env.Msg)
			require.NotContains(t, env.Msg, "BIZ_ERR")
			require.Empty(t, failures.Entries())
		})
	}
	mock.deleteErr = nil

	// 4. force=true 强制删除透传与 terminatedSubscriptions 字段返回。
	httpCode, env, _ = call("delete", `{"accountId":"99","force":true}`, 10)
	require.Equal(t, http.StatusOK, httpCode)
	require.True(t, env.Success)
	require.True(t, mock.lastDelete.GetForce())
	var forceDelResp map[string]any
	require.NoError(t, json.Unmarshal(env.Data, &forceDelResp))
	require.Equal(t, float64(3), forceDelResp["terminatedSubscriptions"])

	// 5. POST /blade-vpn/accounts/manage/update 动态字段权限矩阵与 reason 校验。
	mock.last = nil
	httpCode, env, _ = call("update", `{"requestId":"update-empty-00001","accountId":"99"}`, 12)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)
	require.Nil(t, mock.last)

	// 仅 quota 权限(7) 尝试修改 enabled 或 expiresAt -> 403
	httpCode, _, _ = call("update", `{"requestId":"update-perm-fail-01","accountId":"99","quotaBytes":"1024","enabled":true}`, 7)
	require.Equal(t, http.StatusForbidden, httpCode)
	httpCode, _, _ = call("update", `{"requestId":"update-perm-fail-02","accountId":"99","quotaBytes":"1024","expiresAt":1800000000}`, 7)
	require.Equal(t, http.StatusForbidden, httpCode)
	// 仅 quota 权限(7) 只修改 quotaBytes -> 200
	httpCode, env, _ = call("update", `{"requestId":"update-quota-ok-001","accountId":"99","quotaBytes":"1024"}`, 7)
	require.Equal(t, http.StatusOK, httpCode)
	require.True(t, env.Success)
	require.Equal(t, "update", mock.last.GetAction())
	// 仅 state 权限(11) 尝试修改 quotaBytes -> 403
	httpCode, _, _ = call("update", `{"requestId":"update-perm-fail-03","accountId":"99","enabled":false,"quotaBytes":"1024"}`, 11)
	require.Equal(t, http.StatusForbidden, httpCode)
	// update 仅在 enabled=false 时允许 reason
	mock.last = nil
	httpCode, env, _ = call("update", `{"requestId":"update-reason-err-1","accountId":"99","enabled":true,"reason":"bad"}`, 12)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)
	require.Nil(t, mock.last)
	// 拥有全三项权限(12) 联合修改 state+quota+expiry+reason -> 200
	httpCode, env, _ = call("update", `{"requestId":"update-combo-ok-001","accountId":"99","enabled":false,"quotaBytes":"2048","expiresAt":1800000000,"reason":" 冻结调账 "}`, 12)
	require.Equal(t, http.StatusOK, httpCode)
	require.True(t, env.Success)
	require.Equal(t, "update", mock.last.GetAction())
	require.Equal(t, "冻结调账", mock.last.GetReason())

	// 6. POST /blade-vpn/accounts/manage/reset-usage 权限、校验与 lifecycle VO 透传。
	httpCode, _, _ = call("reset-usage", `{"accountId":"99"}`, 11)
	require.Equal(t, http.StatusForbidden, httpCode)
	require.Zero(t, mock.resetCounter)

	httpCode, env, _ = call("reset-usage", `{"accountId":"0"}`, 7)
	require.Equal(t, http.StatusOK, httpCode)
	require.False(t, env.Success)
	require.Equal(t, 400, env.Code)
	require.Zero(t, mock.resetCounter)

	httpCode, env, hdr = call("reset-usage", `{"accountId":"99"}`, 7)
	require.Equal(t, http.StatusOK, httpCode)
	require.Equal(t, "no-store", hdr.Get("Cache-Control"))
	require.True(t, env.Success)
	require.Equal(t, 1, mock.resetCounter)
	var resetVO map[string]any
	require.NoError(t, json.Unmarshal(env.Data, &resetVO))
	require.Equal(t, "99", resetVO["id"])
	lc, ok := resetVO["lifecycle"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, true, lc["hasActiveSubscription"])
	require.Equal(t, float64(1705000000), lc["localServiceExpiresAt"])
}
