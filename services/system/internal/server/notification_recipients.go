// Package server 提供按租户与精确动作权限解析活跃通知接收人的内部机器能力。
package server

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const maxNotificationPermissionLength = 128

// ResolveNotificationRecipients 按租户与精确动作权限解析活跃通知接收人用户 ID 列表。
func (s *SystemServer) ResolveNotificationRecipients(
	ctx context.Context,
	req *v1.ResolveNotificationRecipientsRequest,
) (*v1.ResolveNotificationRecipientsResponse, error) {
	if err := validateNotificationRecipientCaller(ctx); err != nil {
		return nil, err
	}
	tenantID, permission, err := validateNotificationRecipientRequest(ctx, req)
	if err != nil {
		return nil, err
	}
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}

	// 首期全租户权限解析；target_dept_id / target_user_id 为未来部门数据范围预留扩展位（DEC-008）。
	txCtx := database.WithDataScope(tenant.WithTenant(ctx, tenantID), database.DataScope{Type: database.DataScopeAll})
	var userIDs []int64
	err = s.svcCtx.DB.WithContext(txCtx).Transaction(func(tx *gorm.DB) error {
		var resolveErr error
		userIDs, resolveErr = resolveNotificationRecipientsTx(txCtx, tx, tenantID, permission)
		return resolveErr
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	return &v1.ResolveNotificationRecipientsResponse{UserIds: userIDs}, nil
}

func validateNotificationRecipientCaller(ctx context.Context) error {
	md, hasMD := metadata.FromIncomingContext(ctx)
	if jwt.FromClaims(ctx) != nil || (hasMD && rpc.HasUserIdentityMetadata(md)) {
		return status.Error(codes.PermissionDenied, "机器身份接口禁止携带用户上下文")
	}
	caller := rpc.MachineCaller(ctx)
	if caller == "" {
		return status.Error(codes.Unauthenticated, "缺少已授权的机器身份")
	}
	if caller != "commerce" && caller != "desk" {
		return status.Error(codes.PermissionDenied, "调用方无通知接收人解析权限")
	}
	return nil
}

func validateNotificationRecipientRequest(ctx context.Context, req *v1.ResolveNotificationRecipientsRequest) (string, string, error) {
	if req == nil {
		return "", "", status.Error(codes.InvalidArgument, "通知接收人查询参数无效")
	}
	tenantID := req.GetTenantId()
	if strings.TrimSpace(tenantID) != tenantID || jwt.RPCTenantScope(tenantID) == "" {
		return "", "", status.Error(codes.InvalidArgument, "租户标识无效")
	}
	if ctxTenant, ok := tenant.ExplicitFromTenant(ctx); ok && ctxTenant != tenantID {
		return "", "", status.Error(codes.PermissionDenied, "租户标识与调用上下文不匹配")
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if tids := md.Get(rpc.MetadataTenantID); len(tids) > 0 && (len(tids) != 1 || tids[0] != tenantID) {
			return "", "", status.Error(codes.PermissionDenied, "租户标识与调用上下文不匹配")
		}
	}
	permission := req.GetPermission()
	trimmedPerm := strings.TrimSpace(permission)
	if trimmedPerm == "" || trimmedPerm != permission || trimmedPerm == "*" || trimmedPerm == "*:*:*" || len(trimmedPerm) > maxNotificationPermissionLength {
		return "", "", status.Error(codes.InvalidArgument, "权限标识无效")
	}
	if req.GetTargetDeptId() < 0 || req.GetTargetUserId() < 0 {
		return "", "", status.Error(codes.InvalidArgument, "目标部门或用户参数无效")
	}
	return tenantID, trimmedPerm, nil
}

func resolveNotificationRecipientsTx(ctx context.Context, tx *gorm.DB, tenantID, permission string) ([]int64, error) {
	var operating model.Tenant
	if err := tx.WithContext(ctx).
		Select("id", "tenant_id", "status", "is_deleted").
		Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).
		Take(&operating).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.PermissionDenied, "租户不可用")
		}
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	// PostgreSQL blade_tenant.tenant_id 使用 blade_ci_ai，需在应用侧再次确认精确字节匹配。
	if operating.TenantID != tenantID {
		return nil, status.Error(codes.PermissionDenied, "租户不可用")
	}

	var roles []model.Role
	if err := tx.WithContext(ctx).
		Select("id", "tenant_id", "role_alias").
		Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).
		Find(&roles).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}

	activeRoleIDs := make([]int64, 0, len(roles))
	eligibleRoles := make(map[int64]struct{}, len(roles))
	for _, r := range roles {
		if r.TenantID != tenantID || r.ID <= 0 {
			continue
		}
		rid := r.ID.Int64()
		activeRoleIDs = append(activeRoleIDs, rid)
		if strings.EqualFold(strings.TrimSpace(r.RoleAlias), "administrator") {
			eligibleRoles[rid] = struct{}{}
		}
	}
	if len(activeRoleIDs) == 0 {
		return nil, nil
	}

	type roleActionRow struct {
		RoleID int64
		Action string
	}
	var grantedRows []roleActionRow
	if err := tx.WithContext(ctx).
		Table("blade_role_menu AS rm").
		Select("rm.role_id AS role_id, m.action AS action").
		Joins("INNER JOIN blade_menu AS m ON m.id = rm.menu_id").
		Where("rm.role_id IN ? AND m.action = ? AND m.category = 2 AND m.status = 1 AND m.is_deleted = 0", activeRoleIDs, permission).
		Scan(&grantedRows).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	for _, row := range grantedRows {
		if row.RoleID > 0 && strings.TrimSpace(row.Action) == permission {
			eligibleRoles[row.RoleID] = struct{}{}
		}
	}
	if len(eligibleRoles) == 0 {
		return nil, nil
	}

	eligibleRoleIDs := make([]int64, 0, len(eligibleRoles))
	for rid := range eligibleRoles {
		if rid > 0 {
			eligibleRoleIDs = append(eligibleRoleIDs, rid)
		}
	}
	if len(eligibleRoleIDs) == 0 {
		return nil, nil
	}
	slices.Sort(eligibleRoleIDs)

	if isPostgresDB(tx) {
		var users []model.User
		if err := tx.WithContext(ctx).
			Select("id", "tenant_id").
			Where("tenant_id = ? AND status = 1 AND is_deleted = 0 AND role_id IS NOT NULL AND TRIM(role_id) <> ''", tenantID).
			Where("string_to_array(role_id, ',') && ?::text[]", pgTextArray(eligibleRoleIDs)).
			Order("id ASC").
			Find(&users).Error; err != nil {
			return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
		}
		userIDs := make([]int64, 0, len(users))
		for _, u := range users {
			if u.TenantID == tenantID && u.ID > 0 {
				userIDs = append(userIDs, u.ID.Int64())
			}
		}
		slices.Sort(userIDs)
		return slices.Compact(userIDs), nil
	}

	var users []model.User
	if err := tx.WithContext(ctx).
		Select("id", "tenant_id", "role_id").
		Where("tenant_id = ? AND status = 1 AND is_deleted = 0 AND role_id IS NOT NULL AND TRIM(role_id) <> ''", tenantID).
		Order("id ASC").
		Find(&users).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}

	userIDs := make([]int64, 0, len(users))
	for _, u := range users {
		if u.TenantID != tenantID || u.ID <= 0 {
			continue
		}
		for _, rid := range parseRoleIDList(u.RoleID) {
			if _, ok := eligibleRoles[rid]; ok {
				userIDs = append(userIDs, u.ID.Int64())
				break
			}
		}
	}
	slices.Sort(userIDs)
	return slices.Compact(userIDs), nil
}
