// Package handler 将 VPN 选择项查询转发给 System。
package handler

import (
	"context"
	"net/http"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
)

type vpnUserOption struct {
	ID      snowflake.ID `json:"id"`
	Account string       `json:"account"`
	Name    string       `json:"name"`
}

type vpnTenantOption struct {
	TenantID   string `json:"tenantId"`
	TenantName string `json:"tenantName"`
}

func handleListVPNOptions(s *svc.ServiceContext) http.HandlerFunc {
	routes := map[string]http.HandlerFunc{
		vpnAccountsPath + "/bind/tenants":        vpnOptionRoute(s, vpnAccountsPath+"/bind/tenants", v1.PermissionAccountBind, true, false, vpnTenantOptionsVO).Handler,
		vpnAccountsPath + "/bind/users":          vpnOptionRoute(s, vpnAccountsPath+"/bind/users", v1.PermissionAccountBind, true, true, vpnUserOptionsVO).Handler,
		vpnAccountsPath + "/manage/create/users": vpnOptionRoute(s, vpnAccountsPath+"/manage/create/users", v1.PermissionAccountCreate, false, false, vpnUserOptionsVO).Handler,
		vpnSubscriptionsPath + "/grant/users":    vpnOptionRoute(s, vpnSubscriptionsPath+"/grant/users", v1.PermissionSubscriptionGrant, false, false, vpnUserOptionsVO).Handler,
		vpnPanelPath + "/tenant-options":         vpnOptionRoute(s, vpnPanelPath+"/tenant-options", v1.PermissionPanelPlanView, true, false, vpnTenantOptionsVO).Handler,
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if h, ok := routes[r.URL.Path]; ok {
			h(w, r)
			return
		}
		response.FailJsonWithStatus(r.Context(), w, http.StatusNotFound, xerr.NotFound, "")
	}
}

func vpnOptionRoute[O any](s *svc.ServiceContext, path, permission string, platformOnly, needsTenant bool, toVO func(*systemv1.ListVPNOptionsResponse) O) rest.Route {
	client := func() any { return s.SystemClient }
	queryHandler := HandleQueryToGRPC(client, "系统服务暂不可用", vpnOptionRequest(permission, needsTenant),
		func(ctx context.Context, req *systemv1.ListVPNOptionsRequest, opts ...grpc.CallOption) (*systemv1.ListVPNOptionsResponse, error) {
			return s.SystemClient.ListVPNOptions(ctx, req, opts...)
		}, toVO)
	return rest.Route{
		Method: http.MethodGet, Path: path,
		Handler: requireVPNPermission(s, permission, platformOnly, "无 VPN 选择项查询权限", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			queryHandler(w, r)
		}),
	}
}

func vpnOptionRequest(permission string, needsTenant bool) func(*http.Request) (*systemv1.ListVPNOptionsRequest, error) {
	allowed := []string{"keyword"}
	if needsTenant {
		allowed = append(allowed, "tenantId")
	}
	return func(r *http.Request) (*systemv1.ListVPNOptionsRequest, error) {
		query, err := vpnQuery(r, allowed...)
		if err != nil {
			return nil, err
		}
		target := query.Get("tenantId")
		if needsTenant && target == "" {
			return nil, xerr.NewCodeError(xerr.RequestParamError, "请选择目标租户")
		}
		return &systemv1.ListVPNOptionsRequest{Permission: permission, TargetTenantId: target, Keyword: query.Get("keyword")}, nil
	}
}

func vpnUserOptionsVO(out *systemv1.ListVPNOptionsResponse) []vpnUserOption {
	rows := make([]vpnUserOption, 0, len(out.GetUsers()))
	for _, row := range out.GetUsers() {
		rows = append(rows, vpnUserOption{ID: snowflake.ID(row.GetId()), Account: row.GetAccount(), Name: row.GetName()})
	}
	return rows
}

func vpnTenantOptionsVO(out *systemv1.ListVPNOptionsResponse) []vpnTenantOption {
	rows := make([]vpnTenantOption, 0, len(out.GetTenants()))
	for _, row := range out.GetTenants() {
		rows = append(rows, vpnTenantOption{TenantID: row.GetTenantId(), TenantName: row.GetTenantName()})
	}
	return rows
}
