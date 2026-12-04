package handler

import (
	"context"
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
)

type vpnPanelPlanSystem struct {
	systemv1.SystemServiceClient
}

func (vpnPanelPlanSystem) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	permissions := []string{v1.PermissionPanelPlanView, v1.PermissionPlanView, "vpn:panel:*"}
	if req.GetUserId() == 7 {
		permissions = append(permissions, v1.PermissionPanelPlanEdit)
	}
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{Id: req.GetUserId(), TenantId: tenant.FromTenant(ctx), Status: 1}, Permissions: permissions,
	}, nil
}

type vpnPanelPlanMock struct {
	v1.VPNServiceClient
	list, options *v1.PanelTenantPageRequest
	change        *v1.SetPanelPlanBindingRequest
	candidates    *v1.ProvisioningPanelsRequest
	tenant        string
}

func (m *vpnPanelPlanMock) ListPanelPlanBindings(_ context.Context, in *v1.PanelTenantPageRequest, _ ...grpc.CallOption) (*v1.ListPanelPlanBindingsResponse, error) {
	m.list = in
	return &v1.ListPanelPlanBindingsResponse{Current: in.Current, Size: in.Size}, nil
}

func (m *vpnPanelPlanMock) ListPanelBindablePlans(_ context.Context, in *v1.PanelTenantPageRequest, _ ...grpc.CallOption) (*v1.ListPlansResponse, error) {
	m.options = in
	return &v1.ListPlansResponse{Current: in.Current, Size: in.Size}, nil
}

func (m *vpnPanelPlanMock) SetPanelPlanBinding(_ context.Context, in *v1.SetPanelPlanBindingRequest, _ ...grpc.CallOption) (*v1.PanelPlanBinding, error) {
	m.change = in
	return &v1.PanelPlanBinding{PanelId: in.PanelId, PlanId: in.PlanId, TenantId: in.TenantId, Enabled: in.Enabled}, nil
}

func (m *vpnPanelPlanMock) ListProvisioningPanels(ctx context.Context, in *v1.ProvisioningPanelsRequest, _ ...grpc.CallOption) (*v1.ProvisioningPanelsResponse, error) {
	m.candidates = in
	m.tenant = tenant.FromTenant(ctx)
	return &v1.ProvisioningPanelsResponse{Panels: []*v1.ProvisioningPanel{{Id: 9223372036854775807, Key: "hk", Name: "HK"}}}, nil
}

// TestVPNPanelPlanRoutes 验证平台动作隔离、目标租户参数和租户可见候选的脱敏字段。
func TestVPNPanelPlanRoutes(t *testing.T) {
	s := svc.NewServiceContext(config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-panel-plan-binding-secret"}})
	t.Cleanup(s.Close)
	s.SystemClient = vpnPanelPlanSystem{}
	mock := &vpnPanelPlanMock{}
	s.VPNClient = mock
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	call := func(method, path, body, tid string, uid int64) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tid, UserID: uid})
		require.NoError(t, err)
		req.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
		req.Header.Set(tenant.HeaderTenantID, tid)
		out := httptest.NewRecorder()
		web.ServeHTTP(out, req)
		return out
	}
	const query = "?panelId=9223372036854775807&tenantId=100001"
	const change = `{"panelId":"9223372036854775807","tenantId":"100001","planId":"9223372036854775806","enabled":false}`
	require.Equal(t, http.StatusForbidden, call(http.MethodGet, vpnPanelPath+"/plan-bindings"+query, "", "100001", 7).Code)
	require.Equal(t, http.StatusForbidden, call(http.MethodPost, vpnPanelPath+"/plan-binding", change, tenant.DefaultTenantID, 8).Code)
	require.Nil(t, mock.list)
	require.Nil(t, mock.change)
	out := call(http.MethodGet, vpnPanelPath+"/plan-bindings"+query, "", tenant.DefaultTenantID, 8)
	require.Contains(t, out.Body.String(), `"records":[]`)
	require.Equal(t, "100001", mock.list.GetTenantId())
	require.EqualValues(t, 9223372036854775807, mock.list.GetPanelId())
	out = call(http.MethodGet, vpnPanelPath+"/plan-options"+query, "", tenant.DefaultTenantID, 8)
	require.Contains(t, out.Body.String(), `"records":[]`)
	require.Equal(t, "100001", mock.options.GetTenantId())
	out = call(http.MethodPost, vpnPanelPath+"/plan-binding", strings.Replace(change, `,"enabled":false`, "", 1), tenant.DefaultTenantID, 7)
	require.Contains(t, out.Body.String(), `"success":false`)
	require.Nil(t, mock.change)
	out = call(http.MethodPost, vpnPanelPath+"/plan-binding", change, tenant.DefaultTenantID, 7)
	require.NotNil(t, mock.change, out.Body.String())
	require.False(t, mock.change.GetEnabled())
	require.Contains(t, out.Body.String(), `"planId":"9223372036854775806"`)

	const candidate = "/provisioning-panels?planId=9223372036854775806&versionId=9223372036854775805"
	out = call(http.MethodGet, vpnPlansPath+candidate+"&tenantId=000000", "", "100001", 8)
	require.Contains(t, out.Body.String(), `"success":false`)
	require.Nil(t, mock.candidates)
	out = call(http.MethodGet, vpnPlansPath+candidate, "", "100001", 8)
	require.Contains(t, out.Body.String(), `"data":[{"id":"9223372036854775807","key":"hk","name":"HK"}]`)
	require.NotContains(t, out.Body.String(), "origin")
	require.Equal(t, "100001", mock.tenant)
	require.EqualValues(t, 9223372036854775805, mock.candidates.GetVersionId())
}
