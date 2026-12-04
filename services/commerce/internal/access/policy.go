// Package access 将System实时授权结果转换为Commerce显式数据范围。
package access

import (
	"context"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BusinessClient 是System业务授权内部RPC的最小依赖。
type BusinessClient interface {
	ResolveBusinessAccess(context.Context, *v1.ResolveBusinessAccessRequest, ...grpc.CallOption) (*v1.ResolveBusinessAccessResponse, error)
}

// BusinessPolicy 将 System 实时授权结果适配为商城数据范围。
type BusinessPolicy struct {
	// System 是查询实时权限与数据范围的System客户端。
	System BusinessClient
}

// Authorize 校验角色权限并获取数据范围及有效目标部门。
func (p BusinessPolicy) Authorize(ctx context.Context, action string, target snowflake.ID) (context.Context, snowflake.ID, error) {
	c := jwt.FromClaims(ctx)
	if c == nil || c.UserID <= 0 || c.TenantID == "" || c.TenantID != tenant.FromTenant(ctx) {
		return ctx, 0, status.Error(codes.Unauthenticated, i18n.Text(ctx, "身份无效", "Invalid user identity"))
	}
	if p.System == nil {
		return ctx, 0, status.Error(codes.Unavailable, i18n.Text(ctx, "权限服务暂不可用", "The permissions service is temporarily unavailable"))
	}
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	r, err := p.System.ResolveBusinessAccess(call, &v1.ResolveBusinessAccessRequest{Permission: action, TargetUserId: target.Int64()})
	if err != nil {
		switch status.Code(err) {
		case codes.PermissionDenied:
			return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限或目标不可用", "You do not have permission to perform this action, or the target is unavailable"))
		case codes.Unauthenticated:
			return ctx, 0, status.Error(codes.Unauthenticated, i18n.Text(ctx, "账号已失效", "This account is no longer active"))
		default:
			return ctx, 0, status.Error(codes.Unavailable, i18n.Text(ctx, "权限服务暂不可用", "The permissions service is temporarily unavailable"))
		}
	}
	if r == nil || !r.Allowed || r.UserId != c.UserID || r.DeptId < 0 || (target > 0 && (!r.TargetUserValid || r.TargetDeptId < 0)) || len(r.DeptIds) > 10000 {
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "数据范围不可用", "The data scope could not be verified"))
	}
	scope := database.DataScope{Type: database.DataScopeUnion, UserID: c.UserID, DeptID: r.DeptId, IncludeSelf: r.IncludeSelf}
	for _, id := range r.DeptIds {
		if id <= 0 {
			return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "数据范围不可用", "The data scope could not be verified"))
		}
		scope.DeptIDs = append(scope.DeptIDs, id)
	}
	if r.AllData {
		scope = database.DataScope{Type: database.DataScopeAll}
	}
	current := *c
	current.DeptID = r.DeptId
	return database.WithDataScope(jwt.WithClaims(ctx, &current), scope), snowflake.ID(r.TargetDeptId), nil
}

type contractAuthRecordKey struct{}

type contractAuthRecord struct {
	tenantID     string
	userID       int64
	targetUserID snowflake.ID
	permissions  map[string]struct{}
}

func withContractAuthRecord(ctx context.Context, tenantID string, userID int64, targetUserID snowflake.ID, perms ...string) context.Context {
	set := make(map[string]struct{}, len(perms))
	for _, perm := range perms {
		if perm != "" {
			set[perm] = struct{}{}
		}
	}
	return context.WithValue(ctx, contractAuthRecordKey{}, contractAuthRecord{
		tenantID:     tenantID,
		userID:       userID,
		targetUserID: targetUserID,
		permissions:  set,
	})
}

// HasContractPermission 判断当前上下文是否已由契约鉴权拦截器完成指定权限、目标用户与数据范围授权。
func HasContractPermission(ctx context.Context, permission string, targetUserID snowflake.ID) bool {
	if ctx == nil || permission == "" {
		return false
	}
	rec, ok := ctx.Value(contractAuthRecordKey{}).(contractAuthRecord)
	if !ok {
		return false
	}
	c := jwt.FromClaims(ctx)
	if c == nil || c.UserID <= 0 || c.UserID != rec.userID || c.TenantID == "" || c.TenantID != rec.tenantID || c.TenantID != tenant.FromTenant(ctx) {
		return false
	}
	scope, ok := database.FromDataScope(ctx)
	if !ok || scope.Type == 0 {
		return false
	}
	if rec.targetUserID != targetUserID {
		return false
	}
	_, allowed := rec.permissions[permission]
	return allowed
}

// ContractAuthorizer 将 BusinessPolicy 适配为 pkg/rpc 契约鉴权拦截器所需的 BusinessAuthorizer。
type ContractAuthorizer struct {
	// Policy 是底层商城实时授权策略。
	Policy BusinessPolicy
}

// ContractAuthorizer 返回适配 pkg/rpc.BusinessAuthorizer 契约的适配器实例。
func (p BusinessPolicy) ContractAuthorizer() ContractAuthorizer {
	return ContractAuthorizer{Policy: p}
}

// Authorize 按契约权限集合与组合模式调用 System 实时授权，返回注入 DataScope 与目标部门后的上下文。
func (a ContractAuthorizer) Authorize(ctx context.Context, permissions []string, mode contract.PermissionMode, targetUserID snowflake.ID) (context.Context, snowflake.ID, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c := jwt.FromClaims(ctx)
	if c == nil || c.UserID <= 0 || c.TenantID == "" || c.TenantID != tenant.FromTenant(ctx) {
		return ctx, 0, status.Error(codes.Unauthenticated, i18n.Text(ctx, "身份无效", "Invalid user identity"))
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
			nextCtx, dept, err := a.Policy.Authorize(ctx, perm, targetUserID)
			if err != nil {
				return ctx, 0, err
			}
			if i == 0 {
				authorizedCtx = nextCtx
				targetDept = dept
				continue
			}
			// 多权限模式下若返回不同数据范围，优先保留非 AllData 的受限范围。
			if prevScope, ok := database.FromDataScope(authorizedCtx); ok && prevScope.Type == database.DataScopeAll {
				if nextScope, ok := database.FromDataScope(nextCtx); ok && nextScope.Type != database.DataScopeAll {
					authorizedCtx = nextCtx
					targetDept = dept
				}
			}
		}
		return withContractAuthRecord(authorizedCtx, c.TenantID, c.UserID, targetUserID, permissions...), targetDept, nil

	case contract.PermissionModeAny:
		var (
			lastDenied     error
			unavailableErr error
		)
		for _, perm := range permissions {
			nextCtx, dept, err := a.Policy.Authorize(ctx, perm, targetUserID)
			if err == nil {
				return withContractAuthRecord(nextCtx, c.TenantID, c.UserID, targetUserID, perm), dept, nil
			}
			switch status.Code(err) {
			case codes.Unauthenticated:
				return ctx, 0, err
			case codes.PermissionDenied:
				lastDenied = err
			default:
				if unavailableErr == nil {
					unavailableErr = err
				}
				if a.Policy.System == nil {
					return ctx, 0, unavailableErr
				}
			}
		}
		if unavailableErr != nil {
			return ctx, 0, unavailableErr
		}
		if lastDenied != nil {
			return ctx, 0, lastDenied
		}
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "无操作权限", "You do not have permission to perform this action"))

	default:
		return ctx, 0, status.Error(codes.PermissionDenied, i18n.Text(ctx, "权限模式不受支持", "Unsupported permission mode"))
	}
}
