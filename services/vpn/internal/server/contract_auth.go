package server

import (
	"context"

	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewVPNContractAuthInterceptor 构造校验 VPNService (REALTIME_RESOLVE) 与 FulfillmentService (GATEWAY_DELEGATED) 的契约拦截器。
func NewVPNContractAuthInterceptor(authorizer rpc.BusinessAuthorizer) (grpc.UnaryServerInterceptor, error) {
	return rpc.NewServiceContractAuthInterceptor(
		rpc.ContractAuthOptions{
			Services: []string{
				v1.VPNService_ServiceDesc.ServiceName,
				fulfillmentv1.FulfillmentService_ServiceDesc.ServiceName,
			},
			Authorizer: authorizer,
		},
		v1.File_api_proto_vpn_v1_vpn_proto,
		fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
	)
}

// ContractAuthorizer 返回复用 pkg/rpc.NewBusinessAuthorizer 并注入 VPN 契约规则的授权器。
func (s *Server) ContractAuthorizer() rpc.BusinessAuthorizer {
	if s == nil {
		return rpc.NewBusinessAuthorizer(rpc.BusinessAuthorizerOptions{})
	}
	return rpc.NewBusinessAuthorizer(rpc.BusinessAuthorizerOptions{
		Client:     s.access,
		DeptColumn: "owner_dept_id",
		UserColumn: "owner_user_id",
		PrepareRequest: func(ctx context.Context, mode contract.PermissionMode, req *systemv1.ResolveBusinessAccessRequest) (bool, error) {
			if mode == contract.PermissionModeAny {
				// 在 ANY 模式下跳过与 targetUserID 语义不匹配的权限探测，避免触发 ResolveBusinessAccess 的 InvalidArgument 误判。
				switch req.GetPermission() {
				case v1.PermissionAccountCreate:
					if req.GetTargetUserId() == 0 {
						return true, nil
					}
				case v1.PermissionAccountState, v1.PermissionAccountQuota, v1.PermissionAccountExpiry:
					if req.GetTargetUserId() > 0 {
						return true, nil
					}
				}
			}
			switch req.GetPermission() {
			case v1.PermissionAccountBind:
				if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
					return false, status.Error(codes.PermissionDenied, i18n.Text(ctx, "存量认领需要获授权的平台运营", "Only authorized platform operators can claim an existing account"))
				}
				if req.GetTargetUserId() == 0 {
					req.CheckPermissionOnly = true
				}
			case v1.PermissionPanelView, v1.PermissionPanelEdit, v1.PermissionPanelProbe:
				if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
					return false, status.Error(codes.PermissionDenied, "面板管理仅限获授权的平台运维")
				}
			case v1.PermissionPanelPlanView, v1.PermissionPanelPlanEdit:
				if tenant.FromTenant(ctx) != tenant.DefaultTenantID {
					return false, status.Error(codes.PermissionDenied, "面板管理仅限获授权的平台运维")
				}
				if req.GetTargetTenantId() == "" {
					req.TargetTenantId = tenant.DefaultTenantID
				}
			}
			return false, nil
		},
		AdjustScope: func(req *systemv1.ResolveBusinessAccessRequest, resp *systemv1.ResolveBusinessAccessResponse, scope *database.DataScope) {
			if req.GetPermission() == v1.PermissionAccountBind && !resp.GetAllData() {
				scope.IncludeSelf = true
			}
		},
	})
}
