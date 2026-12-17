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

type vpnAccountSystemMock struct {
	systemv1.SystemServiceClient
}

func (vpnAccountSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	out := &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{Id: req.UserId, TenantId: tenant.FromTenant(ctx), Status: 1}, Roles: []string{"operations"},
	}
	switch req.UserId {
	case 1:
		out.Permissions = []string{v1.PermissionAccountView, v1.PermissionAccountBind}
	case 2:
		out.Permissions = []string{v1.PermissionAccountView}
	case 3:
		out.Permissions = []string{"*"}
	case 4:
		out.Permissions = []string{v1.PermissionAccountView, v1.PermissionPanelView}
	case 5:
		out.Permissions = []string{v1.PermissionPanelView}
	case 6:
		out.Permissions = []string{v1.PermissionAccountBind, v1.PermissionPanelView}
	}
	return out, nil
}

type vpnInventoryMock struct {
	v1.VPNServiceClient
	list      *v1.ListAccountsRequest
	bind      *v1.BindAccountRequest
	claimable *v1.ListClaimableAccountsRequest
}

func (m *vpnInventoryMock) ListAccounts(_ context.Context, req *v1.ListAccountsRequest, _ ...grpc.CallOption) (*v1.ListAccountsResponse, error) {
	m.list = req
	return &v1.ListAccountsResponse{
		Current: req.Current, Size: req.Size, Total: 1,
		PanelKeys:    []string{"hk", "sg"},
		StatusCounts: &v1.AccountStatusCounts{All: 3, Active: 1, Warn: 1, Abnormal: 1},
		Records: []*v1.AccountView{{
			Id: 9223372036854775805, OwnerUserId: 9223372036854775806, Username: "fixture", RemoteState: "available",
			PanelId: 9223372036854775804, PanelKey: "hk",
			Snapshot: &v1.AccountSnapshot{Status: "active", UsedBytes: 9223372036854775807},
		}},
	}, nil
}

func (m *vpnInventoryMock) BindAccount(_ context.Context, req *v1.BindAccountRequest, _ ...grpc.CallOption) (*v1.AccountView, error) {
	m.bind = req
	return nil, status.Error(codes.AlreadyExists, "untrusted duplicate detail")
}

// ListClaimableAccounts 提供脱敏候选及下一批偏移量。
func (m *vpnInventoryMock) ListClaimableAccounts(_ context.Context, req *v1.ListClaimableAccountsRequest, _ ...grpc.CallOption) (*v1.ListClaimableAccountsResponse, error) {
	m.claimable = req
	next := int32(40)
	return &v1.ListClaimableAccountsResponse{Usernames: []string{"fixture_user"}, NextOffset: &next}, nil
}

// TestVPNAccountRoutes 验证精确授权、平台认领、DTO 字符串精度及请求白名单。
func TestVPNAccountRoutes(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-accounts-secret"}})
	t.Cleanup(s.Close)
	s.SystemClient = vpnAccountSystemMock{}
	vpn := &vpnInventoryMock{}
	s.VPNClient = vpn
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	call := func(method, suffix, body, tid string, uid int64) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, vpnAccountsPath+suffix, strings.NewReader(body))
		if uid > 0 {
			token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tid, UserID: uid})
			require.NoError(t, err)
			req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
			req.Header.Set("Blade-Tenant-Id", tid)
		}
		result := httptest.NewRecorder()
		web.ServeHTTP(result, req)
		return result
	}
	require.Equal(t, http.StatusUnauthorized, call(http.MethodGet, "/list", "", "", 0).Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, "/list", "", "100001", 3).Code)
	out := call(http.MethodGet, "/list?current=2&size=10", "", "100001", 2)
	require.Equal(t, http.StatusOK, out.Code)
	require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
	require.Contains(t, out.Body.String(), `"id":"9223372036854775805"`)
	require.Contains(t, out.Body.String(), `"ownerUserId":"9223372036854775806"`)
	require.Contains(t, out.Body.String(), `"panelId":"9223372036854775804"`)
	require.Contains(t, out.Body.String(), `"panelKey":"hk"`)
	require.Contains(t, out.Body.String(), `"usedBytes":"9223372036854775807"`)
	require.Contains(t, out.Body.String(), `"quotaBytes":null`)
	require.EqualValues(t, 2, vpn.list.Current)
	for _, scenario := range []struct {
		tenant string
		actor  int64
	}{
		{"000000", 2},
		{"000000", 5},
		{"100001", 4},
	} {
		require.Equal(t, http.StatusForbidden, call(http.MethodGet, "/list?panelId=9223372036854775804", "", scenario.tenant, scenario.actor).Code)
		require.Nil(t, vpn.list.PanelId)
	}
	out = call(http.MethodGet, "/list?current=2&panelId=9223372036854775804", "", "000000", 4)
	require.Contains(t, out.Body.String(), `"success":true`)
	require.EqualValues(t, 9223372036854775804, vpn.list.GetPanelId())
	for _, invalid := range []string{"-1", "0", "00", "9223372036854775808", "17&panelId=18"} {
		out = call(http.MethodGet, "/list?panelId="+invalid, "", "000000", 4)
		require.Contains(t, out.Body.String(), `"success":false`)
		require.EqualValues(t, 9223372036854775804, vpn.list.GetPanelId())
	}
	for _, action := range []string{"/detail", "/usage"} {
		out = call(http.MethodGet, action+"?id=17&panelId=18", "", "000000", 4)
		require.Contains(t, out.Body.String(), `"success":false`)
	}
	out = call(http.MethodGet, "/list?tenantId=000000", "", "100001", 2)
	require.Contains(t, out.Body.String(), `"success":false`)
	require.EqualValues(t, 2, vpn.list.Current)
	out = call(http.MethodGet, "/list?current=1&size=10&keyword=fix&status=active&panelKey=hk&includeSummary=true", "", "100001", 2)
	require.Contains(t, out.Body.String(), `"success":true`)
	require.Contains(t, out.Body.String(), `"statusCounts":{"all":3,"active":1,"warn":1,"abnormal":1}`)
	require.Contains(t, out.Body.String(), `"panelKeys":["hk","sg"]`)
	require.Equal(t, "fix", vpn.list.GetKeyword())
	require.Equal(t, "active", vpn.list.GetStatus())
	require.Equal(t, "hk", vpn.list.GetPanelKey())
	require.True(t, vpn.list.GetIncludeSummary())
	require.Contains(t, call(http.MethodGet, "/list?includeSummary=bad", "", "100001", 2).Body.String(), `"success":false`)
	const body = `{"username":"fixture","tenantId":"100001","ownerUserId":"9223372036854775806","previewVersion":"2026-11-20T00:00:00Z"}`
	const candidates = "/bind/panel-users"
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, candidates, "", "100001", 1).Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, candidates, "", "000000", 2).Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, candidates+"?panelId=9", "", "000000", 1).Code)
	require.Contains(t, call(http.MethodGet, candidates+"?offset=-1", "", "000000", 6).Body.String(), `"success":false`)
	require.Contains(t, call(http.MethodGet, candidates+"?keyword=a&keyword=b", "", "000000", 6).Body.String(), `"success":false`)
	require.Nil(t, vpn.claimable)
	out = call(http.MethodGet, candidates+"?panelId=9223372036854775804&offset=20&keyword=fixture", "", "000000", 6)
	require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
	require.Contains(t, out.Body.String(), `"usernames":["fixture_user"],"nextOffset":40`)
	require.EqualValues(t, 9223372036854775804, vpn.claimable.GetPanelId())
	require.EqualValues(t, 20, vpn.claimable.GetOffset())
	require.Equal(t, "fixture", vpn.claimable.GetKeyword())
	out = call(http.MethodGet, candidates, "", "000000", 1)
	require.Contains(t, out.Body.String(), `"success":true`)
	require.Nil(t, vpn.claimable.PanelId)

	require.Equal(t, http.StatusForbidden, call(http.MethodPost, "/bind", body, "100001", 1).Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodPost, "/bind", body, "000000", 2).Code)
	out = call(http.MethodPost, "/bind", body, "000000", 1)
	require.Contains(t, out.Body.String(), "已有归属")
	require.NotContains(t, out.Body.String(), "untrusted duplicate detail")
	require.EqualValues(t, 9223372036854775806, vpn.bind.GetOwnerUserId())
	require.Equal(t, "100001", vpn.bind.GetTenantId())
	selected := strings.Replace(body, "{", `{"panelId":"9223372036854775804",`, 1)
	out = call(http.MethodPost, "/bind", selected, "000000", 1)
	require.Contains(t, out.Body.String(), "无 VPN 面板查看权限")
	require.Nil(t, vpn.bind.PanelId)
	out = call(http.MethodPost, "/bind", selected, "000000", 6)
	require.Contains(t, out.Body.String(), "已有归属")
	require.EqualValues(t, 9223372036854775804, vpn.bind.GetPanelId())
}

// TestVPNAccountRoutes_FreezeFieldsAndStatusFilter 验证 status=frozen 筛选及 AccountView 中 frozen/freezeReason/subscription.freezeReason 透传。
func TestVPNAccountRoutes_FreezeFieldsAndStatusFilter(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-acc-freeze-secret-32c"}})
	t.Cleanup(s.Close)
	s.SystemClient = vpnAccountSystemMock{}
	vpn := &vpnInventoryFreezeMock{}
	s.VPNClient = vpn
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)

	call := func(suffix, tid string, uid int64) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, vpnAccountsPath+suffix, nil)
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tid, UserID: uid})
		require.NoError(t, err)
		req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		req.Header.Set("Blade-Tenant-Id", tid)
		res := httptest.NewRecorder()
		web.ServeHTTP(res, req)
		return res
	}

	out := call("/list?current=1&size=10&status=frozen", "100001", 2)
	require.Equal(t, http.StatusOK, out.Code)
	require.NotNil(t, vpn.lastList)
	require.Equal(t, "frozen", vpn.lastList.GetStatus())

	var listEnv gatewayJSONEnvelope
	require.NoError(t, json.Unmarshal(out.Body.Bytes(), &listEnv))
	require.True(t, listEnv.Success)
	var page struct {
		Records []map[string]any `json:"records"`
	}
	require.NoError(t, json.Unmarshal(listEnv.Data, &page))
	require.Len(t, page.Records, 1)
	require.Equal(t, true, page.Records[0]["frozen"])
	require.Equal(t, "违规共享节点", page.Records[0]["freezeReason"])
	sub, ok := page.Records[0]["subscription"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "disabled", sub["state"])
	require.Equal(t, "违规共享节点", sub["freezeReason"])

	detailOut := call("/detail?id=9223372036854775805", "100001", 2)
	require.Equal(t, http.StatusOK, detailOut.Code)
	var detailEnv gatewayJSONEnvelope
	require.NoError(t, json.Unmarshal(detailOut.Body.Bytes(), &detailEnv))
	require.True(t, detailEnv.Success)
	var acc map[string]any
	require.NoError(t, json.Unmarshal(detailEnv.Data, &acc))
	require.Equal(t, false, acc["frozen"])
	_, hasReason := acc["freezeReason"]
	require.False(t, hasReason)
	lc, ok := acc["lifecycle"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, true, lc["hasActiveSubscription"])
	require.Equal(t, float64(1), lc["activeSubscriptionCount"])
	require.Equal(t, float64(2), lc["pendingRenewalCount"])
	require.Equal(t, true, lc["hasScheduledDowngrade"])
	require.Equal(t, float64(1705000000), lc["localServiceExpiresAt"])
	require.Equal(t, float64(1702500000), lc["currentCycleExpiresAt"])
	require.Equal(t, true, lc["expiryDrifted"])
}

type vpnInventoryFreezeMock struct {
	v1.VPNServiceClient
	lastList *v1.ListAccountsRequest
}

func (m *vpnInventoryFreezeMock) ListAccounts(_ context.Context, req *v1.ListAccountsRequest, _ ...grpc.CallOption) (*v1.ListAccountsResponse, error) {
	m.lastList = req
	return &v1.ListAccountsResponse{
		Current: req.GetCurrent(),
		Size:    req.GetSize(),
		Total:   1,
		Records: []*v1.AccountView{{
			Id:           9223372036854775805,
			OwnerUserId:  9223372036854775806,
			Username:     "frozen-user",
			RemoteState:  "available",
			Frozen:       true,
			FreezeReason: "违规共享节点",
			Snapshot:     &v1.AccountSnapshot{Status: "disabled", UsedBytes: 1024},
			Subscription: &v1.SubscriptionView{
				Id: 9001, VersionId: 11, State: "disabled", QuotaBytes: 10240, FreezeReason: "违规共享节点",
			},
		}},
	}, nil
}

func (m *vpnInventoryFreezeMock) GetAccount(_ context.Context, req *v1.AccountIDRequest, _ ...grpc.CallOption) (*v1.AccountView, error) {
	return &v1.AccountView{
		Id:          req.GetId(),
		OwnerUserId: 9223372036854775806,
		Username:    "normal-user",
		RemoteState: "available",
		Frozen:      false,
		Lifecycle: &v1.AccountLifecycleSummary{
			HasActiveSubscription:   true,
			ActiveSubscriptionCount: 1,
			PendingRenewalCount:     2,
			HasScheduledDowngrade:   true,
			LocalServiceExpiresAt:   1705000000,
			CurrentCycleExpiresAt:   1702500000,
			ExpiryDrifted:           true,
		},
	}, nil
}
