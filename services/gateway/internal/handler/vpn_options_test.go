// Package handler 验证 VPN 搜索接口的授权、请求白名单及 ID 精度。
package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/middleware"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type vpnOptionSystemMock struct {
	systemv1.SystemServiceClient
	request *systemv1.ListVPNOptionsRequest
}

func (m *vpnOptionSystemMock) ListVPNOptions(_ context.Context, req *systemv1.ListVPNOptionsRequest, _ ...grpc.CallOption) (*systemv1.ListVPNOptionsResponse, error) {
	m.request = req
	return &systemv1.ListVPNOptionsResponse{Users: []*systemv1.VPNUserOption{{Id: 9223372036854775806, Account: "fixture"}}}, nil
}

// TestVPNOptionRoutes 验证查询使用对应动作权限，且创建不可跨租户。
func TestVPNOptionRoutes(t *testing.T) {
	system := &vpnOptionSystemMock{}
	s := &svc.ServiceContext{SystemClient: system, VPNClient: &vpnInventoryMock{}}
	bind := vpnOptionRoute(s, "/bind/users", v1.PermissionAccountBind, true, true, vpnUserOptionsVO)
	create := vpnOptionRoute(s, "/manage/create/users", v1.PermissionAccountCreate, false, false, vpnUserOptionsVO)
	call := func(handler http.HandlerFunc, query, tenantID, permission string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/"+query, nil)
		ctx := jwt.WithClaims(req.Context(), &jwt.BladeClaims{TenantID: tenantID, UserID: 17})
		ctx = middleware.WithPermissions(ctx, []string{permission})
		out := httptest.NewRecorder()
		handler(out, req.WithContext(ctx))
		return out
	}
	require.Equal(t, http.StatusForbidden, call(bind.Handler, "?tenantId=000000", "100001", v1.PermissionAccountBind).Code)
	require.Equal(t, http.StatusForbidden, call(create.Handler, "", "000000", v1.PermissionAccountBind).Code)
	require.Contains(t, call(bind.Handler, "?keyword=fixture", "000000", v1.PermissionAccountBind).Body.String(), `"success":false`)
	require.Contains(t, call(create.Handler, "?tenantId=100001", "000000", v1.PermissionAccountCreate).Body.String(), `"success":false`)
	require.Nil(t, system.request)
	out := call(bind.Handler, "?tenantId=100001&keyword=fixture", "000000", v1.PermissionAccountBind)
	require.Equal(t, "no-store", out.Header().Get("Cache-Control"))
	require.Contains(t, out.Body.String(), `"id":"9223372036854775806"`)
	require.Equal(t, "100001", system.request.GetTargetTenantId())
	require.Equal(t, "fixture", system.request.GetKeyword())
	require.Equal(t, v1.PermissionAccountBind, system.request.GetPermission())
	out = call(create.Handler, "", "100001", v1.PermissionAccountCreate)
	require.Contains(t, out.Body.String(), `"success":true`)
	require.Empty(t, system.request.GetTargetTenantId())
	require.Equal(t, v1.PermissionAccountCreate, system.request.GetPermission())
}
