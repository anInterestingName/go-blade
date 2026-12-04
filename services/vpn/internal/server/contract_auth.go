package server

import (
	"context"
	"slices"
	"strings"
	"time"

	fulfillmentv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type vpnContractAuthorizer struct {
	server *Server
}

// NewVPNContractAuthInterceptor 构造校验 VPNService 与 FulfillmentService 契约身份、租户与实时权限的服务端拦截器。
func NewVPNContractAuthInterceptor(authorizer pkgrpc.BusinessAuthorizer) (grpc.UnaryServerInterceptor, error) {
	reg, err := contract.Load(
		v1.File_api_proto_vpn_v1_vpn_proto,
		fulfillmentv1.File_api_proto_fulfillment_v1_fulfillment_proto,
	)
	if err != nil {
		return nil, err
	}
	return pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: reg,
		Services: []string{
			v1.VPNService_ServiceDesc.ServiceName,
			fulfillmentv1.FulfillmentService_ServiceDesc.ServiceName,
		},
		Authorizer: authorizer,
	})
}

// ContractAuthorizer 返回适配 pkg/rpc.BusinessAuthorizer 契约的 VPN 实时授权器。
func (s *Server) ContractAuthorizer() pkgrpc.BusinessAuthorizer {
	return vpnContractAuthorizer{server: s}
}

// Authorize 按契约权限集合与组合模式调用 System 实时授权，返回注入 DataScope 与目标部门后的上下文。
func (a vpnContractAuthorizer) Authorize(
	ctx context.Context,
	permissions []string,
	mode contract.PermissionMode,
	targetUserID snowflake.ID,
) (context.Context, snowflake.ID, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	claims := jwt.FromClaims(ctx)
	if claims == nil || claims.UserID <= 0 || claims.TenantID == "" || claims.TenantID != tenant.FromTenant(ctx) {
		return ctx, 0, status.Error(codes.Unauthenticated, i18n.Text(ctx, "身份无效", "Invalid user identity"))
	}
	if a.server == nil || a.server.access == nil {
		return ctx, 0, status.Error(codes.Unavailable, i18n.Text(ctx, "权限服务暂不可用", "The permissions service is temporarily unavailable"))
	}
	if targetUserID < 0 {
		return ctx, 0, status.Error(codes.InvalidArgument, i18n.Text(ctx, "目标用户参数无效", "Invalid target user"))
	}
	if len(permissions) == 0 {
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
	}
	for _, perm := range permissions {
		if strings.TrimSpace(perm) == "" {
			return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
		}
	}

	switch mode {
	case contract.PermissionModeUnspecified, contract.PermissionModeAll:
		var (
			authorizedCtx context.Context
			targetDept    snowflake.ID
		)
		for i, perm := range permissions {
			nextCtx, dept, err := a.authorizeSingle(ctx, claims, perm, targetUserID)
			if err != nil {
				return ctx, 0, err
			}
			if i == 0 {
				authorizedCtx = nextCtx
				targetDept = dept
				continue
			}
			if prevScope, ok := database.FromDataScope(authorizedCtx); ok && prevScope.Type == database.DataScopeAll {
				if nextScope, ok := database.FromDataScope(nextCtx); ok && nextScope.Type != database.DataScopeAll {
					authorizedCtx = nextCtx
					targetDept = dept
				}
			}
		}
		return authorizedCtx, targetDept, nil

	case contract.PermissionModeAny:
		var (
			lastDenied     error
			invalidArgErr  error
			unavailableErr error
		)
		for _, perm := range permissions {
			// SubmitAccountChange 中 create 动作必传正数 owner_user_id，state/quota/expiry 动作必传 0；
			// 在 ANY 模式下跳过与 targetUserID 语义不匹配的权限探测，避免触发 ResolveBusinessAccess 的 InvalidArgument 误判。
			if perm == v1.PermissionAccountCreate && targetUserID == 0 {
				lastDenied = status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
				continue
			}
			if (perm == v1.PermissionAccountState || perm == v1.PermissionAccountQuota || perm == v1.PermissionAccountExpiry) && targetUserID > 0 {
				lastDenied = status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))
				continue
			}

			nextCtx, dept, err := a.authorizeSingle(ctx, claims, perm, targetUserID)
			if err == nil {
				return nextCtx, dept, nil
			}
			switch status.Code(err) {
			case codes.Unauthenticated:
				return ctx, 0, err
			case codes.PermissionDenied:
				lastDenied = err
			case codes.InvalidArgument:
				invalidArgErr = err
			default:
				if unavailableErr == nil {
					unavailableErr = err
				}
			}
		}
		if unavailableErr != nil {
			return ctx, 0, unavailableErr
		}
		if lastDenied != nil {
			return ctx, 0, lastDenied
		}
		if invalidArgErr != nil {
			return ctx, 0, invalidArgErr
		}
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))

	default:
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "权限模式不受支持", "Unsupported permission mode"))
	}
}

func (a vpnContractAuthorizer) authorizeSingle(
	ctx context.Context,
	claims *jwt.BladeClaims,
	perm string,
	targetUserID snowflake.ID,
) (context.Context, snowflake.ID, error) {
	req := &systemv1.ResolveBusinessAccessRequest{
		Permission:   perm,
		TargetUserId: targetUserID.Int64(),
	}
	if perm == v1.PermissionAccountBind && targetUserID == 0 {
		req.CheckPermissionOnly = true
	}
	if perm == v1.PermissionPanelPlanView || perm == v1.PermissionPanelPlanEdit {
		// 面板套餐绑定在拦截器阶段无请求体中的 targetTenantId，先以平台租户校验操作者平台资质与动作权限，
		// 业务处理器内的 panelBindingDB 仍会使用实际请求的 tenantId 执行跨租户有效性校验。
		req.TargetTenantId = tenant.DefaultTenantID
	}

	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	r, err := a.server.access.ResolveBusinessAccess(callCtx, req)
	if err != nil {
		switch status.Code(err) {
		case codes.PermissionDenied:
			return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限或目标不可用", "You do not have permission to perform this action, or the target is unavailable"))
		case codes.Unauthenticated:
			return ctx, 0, status.Error(codes.Unauthenticated, i18n.Text(ctx, "账号已失效", "This account is no longer active"))
		case codes.InvalidArgument:
			return ctx, 0, err
		default:
			return ctx, 0, status.Error(codes.Unavailable, i18n.Text(ctx, "权限服务暂不可用", "The permissions service is temporarily unavailable"))
		}
	}

	if r == nil || !r.GetAllowed() || r.GetUserId() != claims.UserID || r.GetDeptId() < 0 ||
		(targetUserID > 0 && (!r.GetTargetUserValid() || r.GetTargetDeptId() < 0)) || len(r.GetDeptIds()) > 10000 {
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "数据范围不可用", "The data scope could not be verified"))
	}

	var deptIDs []int64
	if len(r.GetDeptIds()) > 0 {
		deptIDs = make([]int64, 0, len(r.GetDeptIds()))
		for _, id := range r.GetDeptIds() {
			if id <= 0 {
				return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "数据范围不可用", "The data scope could not be verified"))
			}
			deptIDs = append(deptIDs, id)
		}
	}

	scope := database.DataScope{
		Type:        database.DataScopeUnion,
		UserID:      claims.UserID,
		DeptID:      r.GetDeptId(),
		IncludeSelf: r.GetIncludeSelf(),
		DeptIDs:     slices.Clone(deptIDs),
		DeptColumn:  "owner_dept_id",
		UserColumn:  "owner_user_id",
	}
	if r.GetAllData() {
		scope = database.DataScope{Type: database.DataScopeAll}
	} else if perm == v1.PermissionAccountBind {
		// PermissionAccountBind 在未传入目标租户时返回空范围，显式置为 IncludeSelf=true 以通过拦截器非空范围校验，
		// 实际跨租户绑定校验由 PreviewAccount/BindAccount 内部的 bindingTarget 完成。
		scope = database.DataScope{
			Type:        database.DataScopeUnion,
			UserID:      claims.UserID,
			DeptID:      r.GetDeptId(),
			IncludeSelf: true,
			DeptColumn:  "owner_dept_id",
			UserColumn:  "owner_user_id",
		}
	}

	current := *claims
	current.DeptID = r.GetDeptId()
	nextCtx := database.WithDataScope(jwt.WithClaims(ctx, &current), scope)
	return nextCtx, snowflake.ID(r.GetTargetDeptId()), nil
}
