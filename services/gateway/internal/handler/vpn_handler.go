// Package handler 将 VPN 面板采样映射为网关的只读状态接口。
package handler

import (
	"context"
	"net/http"
	"slices"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vpnPanelStatus struct {
	Status    string `json:"status"`
	Version   string `json:"version,omitempty"`
	SampledAt string `json:"sampledAt,omitempty"`
}

func handleGetPanelStatus(s *svc.ServiceContext) http.HandlerFunc {
	bridge := HandleQueryToGRPC(
		func() any { return s.VPNClient },
		"VPN 服务暂不可用",
		func(r *http.Request) (*v1.GetPanelStatusRequest, error) {
			if r.URL.RawQuery != "" {
				return nil, xerr.NewCodeError(xerr.RequestParamError, "面板状态查询不接受参数")
			}
			return &v1.GetPanelStatusRequest{}, nil
		},
		func(ctx context.Context, req *v1.GetPanelStatusRequest, opts ...grpc.CallOption) (*v1.GetPanelStatusResponse, error) {
			result, err := s.VPNClient.GetPanelStatus(ctx, req, opts...)
			if status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded {
				return nil, nil
			}
			return result, err
		},
		vpnPanelView,
	)
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		w.Header().Set("Cache-Control", "no-store")
		claims := jwt.FromClaims(ctx)
		if claims == nil || claims.TenantID != tenant.DefaultTenantID ||
			!slices.Contains(pkgmiddleware.FromPermissions(ctx), v1.PermissionPanelView) {
			response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, "面板状态仅限平台运维")
			return
		}
		if s.VPNClient == nil {
			state := "service_unavailable"
			if s.Config.Upstreams.VPN.Target == "" {
				state = "disabled"
			}
			response.ResultResponse(ctx, w, vpnPanelStatus{Status: state}, nil)
			return
		}
		bridge(w, r)
	}
}

func vpnPanelView(result *v1.GetPanelStatusResponse) vpnPanelStatus {
	out := vpnPanelStatus{Status: "service_unavailable", SampledAt: result.GetSampledAt()}
	switch result.GetStatus() {
	case v1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED:
		out.Status, out.Version = "connected", result.GetVersion()
	case v1.GetPanelStatusResponse_PANEL_STATUS_AUTH_FAILED:
		out.Status = "auth_failed"
	case v1.GetPanelStatusResponse_PANEL_STATUS_UNREACHABLE:
		out.Status = "unreachable"
	case v1.GetPanelStatusResponse_PANEL_STATUS_INVALID_RESPONSE:
		out.Status = "invalid_response"
	}
	return out
}
