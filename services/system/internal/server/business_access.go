// Package server 提供实时业务授权与数据范围解析。
package server

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// ResolveBusinessAccess 实时核对账号、角色权限、数据范围及目标身份。
func (s *SystemServer) ResolveBusinessAccess(ctx context.Context, req *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
	if err := validateBusinessIdentity(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "业务授权参数无效")
	}
	bindAccount := req.Permission == vpnv1.PermissionAccountBind
	bindLookup := bindAccount && req.GetCheckPermissionOnly()
	if req.GetCheckPermissionOnly() && (!bindLookup || req.GetTargetTenantId() != "" || req.GetTargetUserId() != 0) {
		return nil, status.Error(codes.InvalidArgument, "业务授权参数无效")
	}
	createAccount := req.Permission == vpnv1.PermissionAccountCreate
	grantSubscription := req.Permission == vpnv1.PermissionSubscriptionGrant
	panelBindingAction := req.Permission == vpnv1.PermissionPanelPlanView || req.Permission == vpnv1.PermissionPanelPlanEdit
	perm := strings.TrimSpace(req.Permission)
	if perm == "" || perm != req.Permission || strings.ContainsAny(perm, "* \t\r\n") ||
		req.TargetUserId < 0 || (vpnv1.IsVPNPermission(perm) && req.TargetUserId > 0 && !bindAccount && !createAccount && !grantSubscription) ||
		((createAccount || grantSubscription) && req.TargetUserId == 0) ||
		(req.TargetTenantId != "" && !bindAccount && !panelBindingAction) ||
		(((bindAccount && !bindLookup) || panelBindingAction) && req.TargetTenantId == "") ||
		(bindAccount && !bindLookup && req.TargetUserId == 0) {
		return nil, status.Error(codes.InvalidArgument, "业务授权参数无效")
	}
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	var result *v1.ResolveBusinessAccessResponse
	err := s.svcCtx.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var e error
		result, e = NewSystemServer(&svc.ServiceContext{DB: tx}).resolveBusinessAccess(ctx, req)
		return e
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	return result, err
}

func validateBusinessIdentity(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	tids, uids := md.Get(rpc.MetadataTenantID), md.Get(rpc.MetadataUserID)
	c, err := jwt.RequireTenantClaims(ctx)
	if err != nil || len(tids) != 1 || len(uids) != 1 || c.TenantID != tids[0] || strconv.FormatInt(c.UserID, 10) != uids[0] {
		return status.Error(codes.Unauthenticated, "缺少明确身份")
	}
	return nil
}

func commercePaymentOperationAction(action string) bool {
	switch action {
	case commercev1.PermissionRechargeView, commercev1.PermissionRechargeRefund,
		commercev1.PermissionPaymentReconcileView, commercev1.PermissionPaymentReconcileResolve:
		return true
	default:
		return false
	}
}

func commerceSelfServiceAction(action string) bool {
	switch action {
	case commercev1.PermissionShopView, commercev1.PermissionShopRedeem, commercev1.PermissionMyAssets,
		commercev1.PermissionMyOrders, commercev1.PermissionMyDelivery, commercev1.PermissionMyRecharge:
		return true
	default:
		return false
	}
}

func commerceLegacyWildcardAction(action string) bool {
	switch action {
	case commercev1.PermissionCatalogView, commercev1.PermissionCatalogEdit, commercev1.PermissionCatalogDelete,
		commercev1.PermissionCatalogPublish, commercev1.PermissionCatalogFile,
		commercev1.PermissionInventoryView, commercev1.PermissionInventoryImport, commercev1.PermissionInventoryEdit,
		commercev1.PermissionAssetView, commercev1.PermissionAssetAdjust, commercev1.PermissionAssetReverse,
		commercev1.PermissionAssetFreeze, commercev1.PermissionOrderView, commercev1.PermissionReconcileView,
		commercev1.PermissionShopView, commercev1.PermissionShopRedeem, commercev1.PermissionMyAssets,
		commercev1.PermissionMyOrders, commercev1.PermissionMyDelivery:
		return true
	default:
		return false
	}
}

func isTenantSettingsPermission(action string) bool {
	switch action {
	case authv1.PermissionSettingsView,
		authv1.PermissionSettingsEdit,
		"system:settings:general:view",
		"system:settings:general:edit",
		"system:settings:security:view",
		"system:settings:security:edit",
		"system:settings:legal:view",
		"system:settings:legal:edit",
		vpnv1.PermissionSettingsView,
		vpnv1.PermissionSettingsEdit,
		commercev1.PermissionSettingsView,
		commercev1.PermissionSettingsEdit:
		return true
	default:
		return false
	}
}

func (s *SystemServer) resolveBusinessAccess(ctx context.Context, req *v1.ResolveBusinessAccessRequest) (*v1.ResolveBusinessAccessResponse, error) {
	// 范围仅从当前数据库解析，忽略调用方携带的本地范围。
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	if s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	var operating model.Tenant
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx)).Take(&operating).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.Unauthenticated, "租户不可用")
		}
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	actor, err := s.currentActor(ctx)
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound, codes.PermissionDenied, codes.Unauthenticated:
			return nil, status.Error(codes.Unauthenticated, "账号已失效")
		default:
			return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
		}
	}
	if actor.User.TenantId != tenant.FromTenant(ctx) {
		return nil, status.Error(codes.Unauthenticated, "身份无效")
	}
	out := &v1.ResolveBusinessAccessResponse{Allowed: true, UserId: actor.User.Id, DeptId: actor.User.DeptId}
	if vpnv1.IsPanelPermission(req.Permission) {
		if actor.User.TenantId != tenant.DefaultTenantID || !slices.Contains(actor.Permissions, req.Permission) {
			return nil, status.Error(codes.PermissionDenied, "面板管理仅限获授权的平台运维")
		}
		if req.TargetTenantId != "" {
			if err := s.checkBusinessTargetTenant(tenant.WithTenant(ctx, req.TargetTenantId), req.TargetTenantId); err != nil {
				return nil, err
			}
		}
		out.AllData = true
		return out, nil
	}
	if vpnv1.IsPlanPermission(req.Permission) {
		if !slices.Contains(actor.Permissions, req.Permission) {
			return nil, status.Error(codes.PermissionDenied, "无套餐操作权限")
		}
		// 套餐是租户共享目录，动作授权覆盖当前租户，不按创建部门分割。
		out.AllData = true
		return out, nil
	}
	switch req.Permission {
	case vpnv1.PermissionAccountBind:
		if actor.User.TenantId != tenant.DefaultTenantID || !slices.Contains(actor.Permissions, req.Permission) {
			return nil, status.Error(codes.PermissionDenied, "存量认领仅限获授权的平台运营")
		}
		if req.TargetTenantId == "" {
			return out, nil
		}
		targetCtx := tenant.WithTenant(ctx, req.TargetTenantId)
		if err := s.checkBusinessTargetTenant(targetCtx, req.TargetTenantId); err != nil {
			return nil, err
		}
		if req.TargetUserId > 0 {
			if err := s.resolveBusinessTarget(targetCtx, req.TargetUserId, out); err != nil {
				return nil, err
			}
		}
		return out, nil
	default:
		exact := !commerceLegacyWildcardAction(req.Permission)
		if (exact && !slices.Contains(actor.Permissions, req.Permission)) ||
			(!exact && !isSuperAdmin(strings.Join(actor.Roles, ",")) && !hasPermission(actor.Permissions, req.Permission)) {
			return nil, status.Error(codes.PermissionDenied, "无操作权限")
		}
	}
	if commercev1.IsPaymentSettingsPermission(req.Permission) ||
		commercev1.IsPromoPermission(req.Permission) ||
		isTenantSettingsPermission(req.Permission) {
		// 租户级系统设置、认证/VPN/商城设置、支付配置与充值优惠码运营是整租户共享配置，范围由当前租户的精确动作授权确定。
		out.AllData = true
		return out, nil
	}
	if commerceSelfServiceAction(req.Permission) || req.Permission == vpnv1.PermissionSubscriptionView || req.Permission == vpnv1.PermissionSubscriptionLink {
		out.IncludeSelf = true
		return out, nil
	}
	scoped, err := s.resolveUserDataScope(ctx)
	if err != nil {
		return nil, err
	}
	scope, ok := database.FromDataScope(scoped)
	if !ok || (scope.Type != database.DataScopeAll && scope.Type != database.DataScopeUnion) {
		return nil, status.Error(codes.PermissionDenied, "数据范围不可用")
	}
	out.AllData, out.DeptIds, out.IncludeSelf = scope.Type == database.DataScopeAll, scope.DeptIDs, scope.IncludeSelf
	if req.TargetUserId > 0 {
		if err := s.resolveBusinessTarget(ctx, req.TargetUserId, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *SystemServer) checkBusinessTargetTenant(ctx context.Context, tenantID string) error {
	var target model.Tenant
	err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).Take(&target).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return status.Error(codes.PermissionDenied, "目标租户不可用")
	}
	if err != nil {
		return status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	if target.TenantID != tenantID {
		return status.Error(codes.PermissionDenied, "目标租户不可用")
	}
	return nil
}

func (s *SystemServer) resolveBusinessTarget(ctx context.Context, userID int64, out *v1.ResolveBusinessAccessResponse) error {
	var target model.User
	err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id = ? AND status = 1 AND is_deleted = 0", tenant.FromTenant(ctx), userID).Take(&target).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return status.Error(codes.PermissionDenied, "目标用户不可用")
	}
	if err != nil {
		return status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	out.TargetUserValid = true
	out.TargetDeptId = target.DeptID.Int64()
	return nil
}
