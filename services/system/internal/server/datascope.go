// Package server 解析当前用户多角色数据范围并按集合合并。
package server

import (
	"context"
	"strings"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/services/system/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *SystemServer) resolveUserDataScope(ctx context.Context) (context.Context, error) {
	actor, err := s.currentActor(ctx)
	if err != nil {
		return ctx, err
	}
	return s.resolveUserDataScopeForActor(ctx, actor)
}

func (s *SystemServer) resolveUserDataScopeForActor(ctx context.Context, actor *systemv1.GetUserResponse) (context.Context, error) {
	user := actor.User
	current := *jwt.FromClaims(ctx)
	current.RoleID, current.RoleName, current.DeptID = user.RoleId, strings.Join(actor.Roles, ","), user.DeptId
	ctx = jwt.WithClaims(ctx, &current)
	if isSuperAdmin(strings.Join(actor.Roles, ",")) {
		return database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), nil
	}
	ids := parseRoleIDList(user.RoleId)
	if len(ids) == 0 {
		return ctx, status.Error(codes.PermissionDenied, "未分配有效角色")
	}
	var roles []model.Role
	if err := s.svcCtx.DB.WithContext(ctx).Where("tenant_id = ? AND id IN ? AND status = 1 AND is_deleted = 0", user.TenantId, ids).Find(&roles).Error; err != nil {
		return ctx, status.Error(codes.Internal, "查询数据权限失败")
	}
	if len(roles) == 0 {
		return ctx, status.Error(codes.PermissionDenied, "未分配有效角色")
	}
	scope := database.DataScope{Type: database.DataScopeUnion, UserID: user.Id}
	seen := map[int64]bool{}
	addDept := func(id int64) {
		if id > 0 && !seen[id] {
			seen[id] = true
			scope.DeptIDs = append(scope.DeptIDs, id)
		}
	}
	all := false
	for _, role := range roles {
		switch database.DataScopeType(role.DataScopeType) {
		case database.DataScopeAll:
			all = true
		case database.DataScopeCustom:
			for _, id := range parseRoleIDList(role.DataScopeDeptIDs) {
				addDept(id)
			}
		case database.DataScopeDept:
			addDept(user.DeptId)
		case database.DataScopeDeptAndChild:
			if user.DeptId > 0 {
				deptIDs, err := s.collectDeptAndChildIDs(ctx, user.DeptId)
				if err != nil {
					return ctx, err
				}
				for _, id := range deptIDs {
					addDept(id)
				}
			}
		case database.DataScopeSelf:
			scope.IncludeSelf = true
		default:
			return ctx, status.Error(codes.PermissionDenied, "角色数据权限配置无效")
		}
	}
	if all {
		scope = database.DataScope{Type: database.DataScopeAll}
	}
	return database.WithDataScope(ctx, scope), nil
}

func validateUserDestination(ctx context.Context, targetID, previousDept, destination int64) error {
	claims := jwt.FromClaims(ctx)
	if claims == nil {
		return status.Error(codes.Unauthenticated, "缺少有效身份")
	}
	if isSuperAdmin(claims.RoleName) {
		return nil
	}
	if targetID == claims.UserID && previousDept != destination {
		return status.Error(codes.PermissionDenied, "不能修改本人所属部门")
	}
	if targetID != 0 && previousDept == destination {
		return nil
	}
	scope, ok := database.FromDataScope(ctx)
	if !ok {
		return status.Error(codes.PermissionDenied, "缺少数据权限范围")
	}
	if scope.Type == database.DataScopeAll {
		return nil
	}
	for _, id := range scope.DeptIDs {
		if destination > 0 && destination == id {
			return nil
		}
	}
	if scope.IncludeSelf && destination > 0 && destination == claims.DeptID {
		return nil
	}
	return status.Error(codes.PermissionDenied, "目标部门不在可操作范围内")
}
