// Package server 实现系统管理服务的角色授权校验。
package server

import (
	"context"
	"slices"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *SystemServer) currentActor(ctx context.Context) (*systemv1.GetUserResponse, error) {
	actor, _, err := s.currentActorWithScope(ctx)
	return actor, err
}

func (s *SystemServer) currentActorWithScope(ctx context.Context) (*systemv1.GetUserResponse, context.Context, error) {
	return s.loadActorWithScope(ctx, false)
}

func (s *SystemServer) currentIdentityActorWithScope(ctx context.Context) (*systemv1.GetUserResponse, context.Context, error) {
	return s.loadActorWithScope(ctx, true)
}

func (s *SystemServer) loadActorWithScope(ctx context.Context, identityOnly bool) (*systemv1.GetUserResponse, context.Context, error) {
	claims, err := jwt.RequireTenantClaims(ctx)
	if err != nil {
		return nil, ctx, status.Error(codes.Unauthenticated, "缺少有效用户身份")
	}
	if s.svcCtx == nil || s.svcCtx.DB == nil {
		return nil, ctx, status.Error(codes.Internal, "system database not initialized")
	}
	snap, err := s.getUserSnapshot(ctx, claims.UserID, identityOnly)
	if err != nil {
		return nil, ctx, err
	}
	if snap.User.GetTenantId() != claims.TenantID {
		return nil, ctx, status.Error(codes.Unauthenticated, "缺少有效用户身份")
	}
	actor := &systemv1.GetUserResponse{
		User:           snap.User,
		Roles:          snap.Roles,
		Permissions:    snap.Permissions,
		DataScopeTypes: snap.DataScopeTypes,
	}
	return actor, withCustomScopeDeptIDs(ctx, snap.CustomScopeDeptIDs), nil
}

func normalizeRoleIDs(raw string) (string, []int64, error) {
	parsed, err := snowflake.ParseIDList(raw, snowflake.WithDedup())
	if err != nil {
		return "", nil, status.Error(codes.InvalidArgument, "角色ID格式错误")
	}
	slices.Sort(parsed)
	ids := snowflake.IDsToInt64(parsed)
	parts := make([]string, len(parsed))
	for i, id := range parsed {
		parts[i] = id.String()
	}
	normalized := strings.Join(parts, ",")
	if len(normalized) > 255 {
		return "", nil, status.Error(codes.InvalidArgument, "角色ID列表过长")
	}
	return normalized, ids, nil
}

func hasPermission(perms []string, required string) bool {
	return jwt.HasPermission(perms, required)
}

func actorCanRead(actor *systemv1.GetUserResponse, permission string) bool {
	return isSuperAdmin(strings.Join(actor.GetRoles(), ",")) || hasPermission(actor.GetPermissions(), permission)
}

func (s *SystemServer) validateUserRoles(ctx context.Context, targetID int64, raw string) (string, error) {
	actor, err := s.currentActor(ctx)
	if err != nil {
		return "", err
	}
	return s.validateUserRolesWithActor(ctx, actor, targetID, raw)
}

func (s *SystemServer) validateUserRolesWithActor(ctx context.Context, actor *systemv1.GetUserResponse, targetID int64, raw string) (string, error) {
	normalized, ids, err := normalizeRoleIDs(raw)
	if err != nil {
		return "", err
	}
	if len(ids) > 0 {
		var count int64
		if err := s.svcCtx.DB.WithContext(ctx).Model(&model.Role{}).Where("id IN ? AND is_deleted = 0", ids).Count(&count).Error; err != nil {
			return "", status.Error(codes.Internal, "查询角色失败")
		}
		if count != int64(len(ids)) {
			return "", status.Error(codes.InvalidArgument, "角色不存在或不属于当前租户")
		}
	}
	if isSuperAdmin(strings.Join(actor.Roles, ",")) {
		return normalized, nil
	}
	previous := ""
	if targetID > 0 {
		target, err := s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: targetID})
		if err != nil {
			if status.Code(err) == codes.NotFound {
				return "", status.Error(codes.PermissionDenied, "目标用户不在可操作范围内")
			}
			return "", err
		}
		var targetRoles []model.Role
		if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", parseRoleIDList(target.User.RoleId)).Find(&targetRoles).Error; err != nil {
			return "", status.Error(codes.Internal, "查询目标角色失败")
		}
		for _, role := range targetRoles {
			if isSuperAdmin(role.RoleAlias) {
				return "", status.Error(codes.PermissionDenied, "不能修改管理员账号")
			}
		}
		previous, _, err = normalizeRoleIDs(target.User.RoleId)
		if err != nil {
			return "", err
		}
	}
	if previous == normalized {
		return normalized, nil
	}
	if actor.User.Id == targetID || !hasPermission(actor.Permissions, "role:grant") {
		return "", status.Error(codes.PermissionDenied, "无权修改角色分配")
	}
	owned := map[int64]bool{}
	for _, id := range parseRoleIDList(actor.User.RoleId) {
		owned[id] = true
	}
	for _, id := range parseRoleIDList(previous) {
		if !owned[id] {
			return "", status.Error(codes.PermissionDenied, "不能变更拥有更高授权的账号角色")
		}
	}
	for _, id := range ids {
		if !owned[id] {
			return "", status.Error(codes.PermissionDenied, "只能分配本人已拥有的普通角色")
		}
	}
	return normalized, nil
}

func (s *SystemServer) validateRoleChange(ctx context.Context, req *systemv1.SaveRoleRequest) error {
	actor, err := s.currentActor(ctx)
	if err != nil {
		return err
	}
	if req.DataScopeType < 0 || req.DataScopeType > 5 {
		return status.Error(codes.InvalidArgument, "数据权限类型必须为 1 到 5")
	}
	if strings.Contains(req.RoleAlias, ",") {
		return status.Error(codes.InvalidArgument, "角色别名不能包含逗号")
	}
	if isSuperAdmin(strings.Join(actor.Roles, ",")) {
		return nil
	}
	if isSuperAdmin(req.RoleAlias) || req.DataScopeType != 0 || req.DataScopeDeptIds != "" {
		return status.Error(codes.PermissionDenied, "无权配置管理员角色或数据范围")
	}
	if req.Id > 0 {
		var role model.Role
		if err := s.svcCtx.DB.WithContext(ctx).Where("id = ? AND is_deleted = 0", req.Id).First(&role).Error; err != nil {
			return status.Error(codes.NotFound, "角色不存在")
		}
		if isSuperAdmin(role.RoleAlias) {
			return status.Error(codes.PermissionDenied, "无权修改管理员角色")
		}
	}
	return nil
}

func (s *SystemServer) protectAdminUsers(ctx context.Context, ids []int64) error {
	actor, err := s.currentActor(ctx)
	if err != nil {
		return err
	}
	return s.protectAdminUsersWithActor(ctx, actor, ids)
}

func (s *SystemServer) protectAdminUsersWithActor(ctx context.Context, actor *systemv1.GetUserResponse, ids []int64) error {
	if isSuperAdmin(strings.Join(actor.Roles, ",")) {
		return nil
	}
	owned := map[int64]bool{}
	for _, id := range parseRoleIDList(actor.User.RoleId) {
		owned[id] = true
	}
	var users []model.User
	if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", ids).Find(&users).Error; err != nil {
		return status.Error(codes.Internal, "查询用户失败")
	}
	roleIDs := map[int64]bool{}
	for _, user := range users {
		for _, id := range parseRoleIDList(user.RoleID) {
			roleIDs[id] = true
		}
	}
	idsToCheck := make([]int64, 0, len(roleIDs))
	for id := range roleIDs {
		idsToCheck = append(idsToCheck, id)
	}
	if len(idsToCheck) == 0 {
		return nil
	}
	var roles []model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", idsToCheck).Find(&roles).Error; err != nil {
		return status.Error(codes.Internal, "查询角色失败")
	}
	for _, role := range roles {
		if isSuperAdmin(role.RoleAlias) || !owned[role.ID.Int64()] {
			return status.Error(codes.PermissionDenied, "不能操作拥有更高授权的账号")
		}
	}
	return nil
}

func (s *SystemServer) validateMenuGrant(ctx context.Context, roleIDs, menuIDs []int64) error {
	actor, err := s.currentActor(ctx)
	if err != nil {
		return err
	}
	var roles []model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", roleIDs).Find(&roles).Error; err != nil {
		return status.Error(codes.Internal, "查询角色失败")
	}
	validRoles := map[int64]bool{}
	admin := isSuperAdmin(strings.Join(actor.Roles, ","))
	for _, role := range roles {
		validRoles[role.ID.Int64()] = true
		if !admin && isSuperAdmin(role.RoleAlias) {
			return status.Error(codes.PermissionDenied, "无权修改管理员授权")
		}
	}
	for _, id := range roleIDs {
		if !validRoles[id] {
			return status.Error(codes.InvalidArgument, "角色不存在或不属于当前租户")
		}
	}
	if !admin && !hasPermission(actor.Permissions, "role:grant") {
		return status.Error(codes.PermissionDenied, "无权分配菜单权限")
	}
	if !admin {
		if err := s.ensureGrantWithinActorPermissions(ctx, actor, roleIDs); err != nil {
			return err
		}
	}
	var menus []model.Menu
	if len(menuIDs) > 0 {
		if err := s.svcCtx.DB.WithContext(ctx).Where("id IN ? AND is_deleted = 0", menuIDs).Find(&menus).Error; err != nil {
			return status.Error(codes.Internal, "查询菜单失败")
		}
	}
	validMenus := map[int64]bool{}
	for _, menu := range menus {
		validMenus[menu.ID.Int64()] = true
		if !admin && menu.Category == 2 && !hasPermission(actor.Permissions, strings.TrimSpace(menu.Action)) {
			return status.Error(codes.PermissionDenied, "不能授予本人未拥有的权限")
		}
	}
	for _, id := range menuIDs {
		if !validMenus[id] {
			return status.Error(codes.InvalidArgument, "菜单不存在或已删除")
		}
	}
	if tenant.FromTenant(ctx) != tenant.DefaultTenantID && len(menus) > 0 {
		excludedMenus, err := s.loadPlatformExclusiveMenuIDs(ctx)
		if err != nil {
			return err
		}
		for _, menu := range menus {
			if excludedMenus[menu.ID.Int64()] || isPlatformExclusiveMenuItem(menu) {
				return status.Error(codes.PermissionDenied, "普通租户不可授予平台独占菜单或权限")
			}
		}
	}
	return nil
}

func (s *SystemServer) ensureGrantWithinActorPermissions(ctx context.Context, actor *systemv1.GetUserResponse, roleIDs []int64) error {
	var existingRoleMenus []model.RoleMenu
	if err := s.svcCtx.DB.WithContext(ctx).Where("role_id IN ?", roleIDs).Find(&existingRoleMenus).Error; err != nil {
		return status.Error(codes.Internal, "查询角色已有授权失败")
	}
	existingMenuIDs := extractMenuIDs(existingRoleMenus)
	if len(existingMenuIDs) == 0 {
		return nil
	}
	var existingMenus []model.Menu
	if err := s.svcCtx.DB.WithContext(ctx).
		Where("id IN ? AND status = 1 AND is_deleted = 0", existingMenuIDs).
		Find(&existingMenus).Error; err != nil {
		return status.Error(codes.Internal, "查询角色已有菜单权限失败")
	}
	for _, m := range existingMenus {
		if m.Category == 2 {
			act := strings.TrimSpace(m.Action)
			if act != "" && !hasPermission(actor.Permissions, act) {
				return status.Error(codes.PermissionDenied, "无权修改拥有更高权限的角色授权")
			}
		}
	}
	return nil
}
