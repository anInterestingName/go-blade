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

const (
	maxNotificationPermissionLength = 128
	maxNotificationTargetsLimit     = 1000
)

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
			Where("tenant_id = ? AND status = 1 AND is_deleted = 0 AND role_id <> ''", tenantID).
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

// ResolveNotificationTargets 内部机器接口（仅允许 desk 调用）：按 user_ids / role_ids / permission / dept_ids 联合解析活跃用户并返回邮箱与偏好语言。
func (s *SystemServer) ResolveNotificationTargets(
	ctx context.Context,
	req *v1.ResolveNotificationTargetsRequest,
) (*v1.ResolveNotificationTargetsResponse, error) {
	if err := validateNotificationTargetsCaller(ctx); err != nil {
		return nil, err
	}
	tenantID, limit, err := validateNotificationTargetsRequest(ctx, req)
	if err != nil {
		return nil, err
	}
	if s == nil || s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}

	txCtx := database.WithDataScope(tenant.WithTenant(ctx, tenantID), database.DataScope{Type: database.DataScopeAll})
	var targets []*v1.NotificationTarget
	err = s.svcCtx.DB.WithContext(txCtx).Transaction(func(tx *gorm.DB) error {
		var resolveErr error
		targets, resolveErr = resolveNotificationTargetsTx(txCtx, tx, tenantID, req, limit)
		return resolveErr
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}
	return &v1.ResolveNotificationTargetsResponse{Targets: targets}, nil
}

func validateNotificationTargetsCaller(ctx context.Context) error {
	md, hasMD := metadata.FromIncomingContext(ctx)
	if jwt.FromClaims(ctx) != nil || (hasMD && rpc.HasUserIdentityMetadata(md)) {
		return status.Error(codes.PermissionDenied, "机器身份接口禁止携带用户上下文")
	}
	caller := rpc.MachineCaller(ctx)
	if caller == "" {
		return status.Error(codes.Unauthenticated, "缺少已授权的机器身份")
	}
	if caller != "desk" {
		return status.Error(codes.PermissionDenied, "调用方无通知受众解析权限")
	}
	return nil
}

func validateNotificationTargetsRequest(ctx context.Context, req *v1.ResolveNotificationTargetsRequest) (string, int, error) {
	if req == nil {
		return "", 0, status.Error(codes.InvalidArgument, "通知受众查询参数无效")
	}
	tenantID := req.GetTenantId()
	if strings.TrimSpace(tenantID) != tenantID || jwt.RPCTenantScope(tenantID) == "" {
		return "", 0, status.Error(codes.InvalidArgument, "租户标识无效")
	}
	if ctxTenant, ok := tenant.ExplicitFromTenant(ctx); ok && ctxTenant != tenantID {
		return "", 0, status.Error(codes.PermissionDenied, "租户标识与调用上下文不匹配")
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if tids := md.Get(rpc.MetadataTenantID); len(tids) > 0 && (len(tids) != 1 || tids[0] != tenantID) {
			return "", 0, status.Error(codes.PermissionDenied, "租户标识与调用上下文不匹配")
		}
	}
	if req.GetLimit() < 0 {
		return "", 0, status.Error(codes.InvalidArgument, "limit 不能为负数")
	}
	limit := int(req.GetLimit())
	if limit == 0 || limit > maxNotificationTargetsLimit {
		limit = maxNotificationTargetsLimit
	}
	perm := req.GetPermission()
	if perm != "" {
		trimmed := strings.TrimSpace(perm)
		if trimmed != perm || trimmed == "*" || trimmed == "*:*:*" || len(trimmed) > maxNotificationPermissionLength {
			return "", 0, status.Error(codes.InvalidArgument, "权限标识无效")
		}
	}
	if !req.GetTenantAll() && len(req.GetUserIds()) == 0 && len(req.GetRoleIds()) == 0 && len(req.GetDeptIds()) == 0 && strings.TrimSpace(perm) == "" {
		return "", 0, status.Error(codes.InvalidArgument, "至少指定一个受众筛选维度")
	}
	return tenantID, limit, nil
}

func resolveNotificationTargetsTx(
	ctx context.Context,
	tx *gorm.DB,
	tenantID string,
	req *v1.ResolveNotificationTargetsRequest,
	limit int,
) ([]*v1.NotificationTarget, error) {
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
	if operating.TenantID != tenantID {
		return nil, status.Error(codes.PermissionDenied, "租户不可用")
	}

	targetSet := make(map[int64]struct{})
	addIDs := func(ids []int64) {
		for _, id := range ids {
			if id > 0 {
				targetSet[id] = struct{}{}
			}
		}
	}

	// 0. tenant_all（按 ID 升序有界查询本租户全部活跃用户）
	if req.GetTenantAll() {
		var tenantUsers []model.User
		if err := tx.WithContext(ctx).
			Select("id", "tenant_id").
			Where("tenant_id = ? AND status = 1 AND is_deleted = 0", tenantID).
			Order("id ASC").
			Limit(limit).
			Find(&tenantUsers).Error; err != nil {
			return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
		}
		for _, u := range tenantUsers {
			if u.TenantID == tenantID && u.ID > 0 {
				targetSet[u.ID.Int64()] = struct{}{}
			}
		}
	}

	// 1. user_ids
	addIDs(req.GetUserIds())

	// 2. permission
	if perm := strings.TrimSpace(req.GetPermission()); perm != "" {
		permIDs, err := resolveNotificationRecipientsTx(ctx, tx, tenantID, perm)
		if err != nil {
			return nil, err
		}
		addIDs(permIDs)
	}

	// 3. role_ids（仅匹配当前租户有效角色）
	if len(req.GetRoleIds()) > 0 {
		roleIDSet := make(map[int64]struct{}, len(req.GetRoleIds()))
		reqRoleIDs := make([]int64, 0, len(req.GetRoleIds()))
		for _, rid := range req.GetRoleIds() {
			if rid > 0 {
				if _, dup := roleIDSet[rid]; !dup {
					roleIDSet[rid] = struct{}{}
					reqRoleIDs = append(reqRoleIDs, rid)
				}
			}
		}
		if len(reqRoleIDs) > 0 {
			var activeRoles []model.Role
			if err := tx.WithContext(ctx).
				Select("id", "tenant_id").
				Where("tenant_id = ? AND id IN ? AND status = 1 AND is_deleted = 0", tenantID, reqRoleIDs).
				Find(&activeRoles).Error; err != nil {
				return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
			}
			validRoleIDs := make([]int64, 0, len(activeRoles))
			validRoleMap := make(map[int64]struct{}, len(activeRoles))
			for _, r := range activeRoles {
				if r.TenantID == tenantID && r.ID > 0 {
					rid := r.ID.Int64()
					validRoleIDs = append(validRoleIDs, rid)
					validRoleMap[rid] = struct{}{}
				}
			}
			if len(validRoleIDs) > 0 {
				if isPostgresDB(tx) {
					var roleUsers []model.User
					if err := tx.WithContext(ctx).
						Select("id", "tenant_id").
						Where("tenant_id = ? AND status = 1 AND is_deleted = 0 AND role_id <> ''", tenantID).
						Where("string_to_array(role_id, ',') && ?::text[]", pgTextArray(validRoleIDs)).
						Find(&roleUsers).Error; err != nil {
						return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
					}
					for _, u := range roleUsers {
						if u.TenantID == tenantID && u.ID > 0 {
							targetSet[u.ID.Int64()] = struct{}{}
						}
					}
				} else {
					var roleUsers []model.User
					if err := tx.WithContext(ctx).
						Select("id", "tenant_id", "role_id").
						Where("tenant_id = ? AND status = 1 AND is_deleted = 0 AND role_id IS NOT NULL AND TRIM(role_id) <> ''", tenantID).
						Find(&roleUsers).Error; err != nil {
						return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
					}
					for _, u := range roleUsers {
						if u.TenantID != tenantID || u.ID <= 0 {
							continue
						}
						for _, rid := range parseRoleIDList(u.RoleID) {
							if _, ok := validRoleMap[rid]; ok {
								targetSet[u.ID.Int64()] = struct{}{}
								break
							}
						}
					}
				}
			}
		}
	}

	// 4. dept_ids
	if len(req.GetDeptIds()) > 0 {
		deptIDs := make([]int64, 0, len(req.GetDeptIds()))
		for _, did := range req.GetDeptIds() {
			if did > 0 {
				deptIDs = append(deptIDs, did)
			}
		}
		if len(deptIDs) > 0 {
			var deptUsers []model.User
			if err := tx.WithContext(ctx).
				Select("id", "tenant_id").
				Where("tenant_id = ? AND dept_id IN ? AND status = 1 AND is_deleted = 0", tenantID, deptIDs).
				Find(&deptUsers).Error; err != nil {
				return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
			}
			for _, u := range deptUsers {
				if u.TenantID == tenantID && u.ID > 0 {
					targetSet[u.ID.Int64()] = struct{}{}
				}
			}
		}
	}

	if len(targetSet) == 0 {
		return nil, nil
	}

	candidateIDs := make([]int64, 0, len(targetSet))
	for uid := range targetSet {
		candidateIDs = append(candidateIDs, uid)
	}
	slices.Sort(candidateIDs)

	var users []model.User
	if err := tx.WithContext(ctx).
		Select("id", "tenant_id", "email").
		Where("tenant_id = ? AND id IN ? AND status = 1 AND is_deleted = 0", tenantID, candidateIDs).
		Order("id ASC").
		Limit(limit).
		Find(&users).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "权限服务暂不可用")
	}

	targets := make([]*v1.NotificationTarget, 0, len(users))
	for _, u := range users {
		if u.TenantID != tenantID || u.ID <= 0 {
			continue
		}
		targets = append(targets, &v1.NotificationTarget{
			UserId:          u.ID.Int64(),
			Email:           strings.TrimSpace(u.Email),
			PreferredLocale: "",
		})
	}
	return targets, nil
}
