// Package handler 验证 VPN 的网关授权、响应和就绪隔离。
package handler

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vpnSystemMock struct {
	systemv1.SystemServiceClient
}

func (vpnSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	result := &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{Id: req.UserId, TenantId: tenant.FromTenant(ctx), Status: 1}, Roles: []string{"operations"},
	}
	if !req.IdentityOnly && req.UserId == 1 {
		result.Permissions = []string{vpnv1.PermissionPanelView}
	}
	return result, nil
}

type vpnPanelMock struct {
	vpnv1.VPNServiceClient
	out *vpnv1.GetPanelStatusResponse
	err error
}

type vpnFixtureServer struct {
	vpnv1.UnimplementedVPNServiceServer
}

func (vpnFixtureServer) GetPanelStatus(ctx context.Context, _ *vpnv1.GetPanelStatusRequest) (*vpnv1.GetPanelStatusResponse, error) {
	if claims := jwt.FromClaims(ctx); claims == nil || claims.UserID != 1 || claims.TenantID != tenant.DefaultTenantID {
		return nil, status.Error(codes.Unauthenticated, "fixture identity missing")
	}
	return &vpnv1.GetPanelStatusResponse{Status: vpnv1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED, Version: "0.8.4"}, nil
}

// TestVPNPlainUpstream 验证 Gateway 只配地址即可通过普通 gRPC 向 VPN 传递身份。
func TestVPNPlainUpstream(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	srv := rpc.NewServer()
	vpnv1.RegisterVPNServiceServer(srv, vpnFixtureServer{})
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(srv.Stop)

	c := config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-gateway-secret-only-for-test"}}
	c.Upstreams.VPN = rpc.ClientConfig{Target: listener.Addr().String(), Timeout: 2000}
	gateway := svc.NewServiceContext(c)
	t.Cleanup(gateway.Close)
	require.NotNil(t, gateway.VPNClient)
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), tenant.DefaultTenantID), &jwt.BladeClaims{
		UserID: 1, TenantID: tenant.DefaultTenantID,
	})
	result, err := gateway.VPNClient.GetPanelStatus(ctx, &vpnv1.GetPanelStatusRequest{})
	require.NoError(t, err)
	require.Equal(t, "0.8.4", result.GetVersion())
}

func (v vpnPanelMock) GetPanelStatus(context.Context, *vpnv1.GetPanelStatusRequest, ...grpc.CallOption) (*vpnv1.GetPanelStatusResponse, error) {
	return v.out, v.err
}

// TestVPNPanelRoute 验证网关入口及可选面板故障不影响就绪探针。
func TestVPNPanelRoute(t *testing.T) {
	c := config.Config{Auth: config.AuthConfig{AccessSecret: "fixture-vpn-gateway-secret-only-for-test"}}
	s := svc.NewServiceContext(c)
	t.Cleanup(s.Close)
	s.SystemClient = vpnSystemMock{}
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)
	RegisterHandlers(web, s)
	call := func(path, tid string, uid int64) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if uid != 0 {
			token, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: tid, UserID: uid})
			require.NoError(t, err)
			r.Header.Set("Blade-Auth", "bearer "+token.AccessToken)
			r.Header.Set("Blade-Tenant-Id", tid)
		}
		out := httptest.NewRecorder()
		web.ServeHTTP(out, r)
		return out
	}
	const path = "/blade-vpn/panel/status"
	platform := tenant.DefaultTenantID
	require.Equal(t, http.StatusUnauthorized, call(path, "", 0).Code)
	require.Equal(t, http.StatusForbidden, call(path, "100001", 1).Code)
	require.Equal(t, http.StatusForbidden, call(path, platform, 2).Code)
	require.Contains(t, call(path, platform, 1).Body.String(), `"status":"disabled"`)
	require.Equal(t, http.StatusOK, call("/healthz/ready", "", 0).Code)

	s.VPNClient = vpnPanelMock{out: &vpnv1.GetPanelStatusResponse{
		Status: vpnv1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED, Version: "0.8.4", SampledAt: "2026-11-19T00:00:00Z",
	}}
	out := call(path, platform, 1)
	require.Equal(t, "no-store", out.Result().Header.Get("Cache-Control"))
	require.Contains(t, out.Body.String(), `"status":"connected","version":"0.8.4","sampledAt":"2026-11-19T00:00:00Z"`)
	require.Contains(t, call(path+"?origin=https://invalid.example", platform, 1).Body.String(), `"code":400`)

	s.VPNClient = vpnPanelMock{out: &vpnv1.GetPanelStatusResponse{
		Status: vpnv1.GetPanelStatusResponse_PANEL_STATUS_AUTH_FAILED, Version: "should-be-omitted",
	}}
	out = call(path, platform, 1)
	require.Contains(t, out.Body.String(), `"status":"auth_failed"`)
	require.NotContains(t, out.Body.String(), "should-be-omitted")
	s.VPNClient = vpnPanelMock{err: status.Error(codes.Unavailable, "private-diagnostic")}
	out = call(path, platform, 1)
	require.Contains(t, out.Body.String(), `"status":"service_unavailable"`)
	require.NotContains(t, out.Body.String(), "private-diagnostic")
	require.Equal(t, http.StatusOK, call("/healthz/ready", "", 0).Code)
	require.Contains(t, call("/ping", "", 0).Body.String(), "pong")
}
