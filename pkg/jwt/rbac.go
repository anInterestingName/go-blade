package jwt

import (
	"context"
	"strings"

	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// SuperAdminRoleAdministrator SpringBlade 默认超级管理员角色别名 ("administrator")。
	SuperAdminRoleAdministrator = "administrator"
	// SuperAdminRoleAdmin 常用超级管理员角色简写 ("admin")。
	SuperAdminRoleAdmin = "admin"
)

type tenantClaimsError struct {
	code codes.Code
	msg  string
}

func (e *tenantClaimsError) Error() string {
	return e.msg
}

// GRPCStatus 将认证或跨租户校验失败映射为对应的标准 gRPC 状态码。
func (e *tenantClaimsError) GRPCStatus() *status.Status {
	return status.New(e.code, e.msg)
}

var (
	// ErrMissingTenantClaims 表示上下文缺少有效登录态或 Claims 缺失租户声明（映射为 gRPC Unauthenticated）。
	ErrMissingTenantClaims error = &tenantClaimsError{
		code: codes.Unauthenticated,
		msg:  "缺少有效身份或租户上下文",
	}
	// ErrTenantMismatch 表示已认证用户的 Claims 租户与当前请求上下文租户不一致（映射为 gRPC PermissionDenied）。
	ErrTenantMismatch error = &tenantClaimsError{
		code: codes.PermissionDenied,
		msg:  "租户身份不匹配，拒绝跨租户访问",
	}
)

// IsSuperAdminRole 判断逗号分隔的角色字符串中是否包含超级管理员角色（administrator 或 admin，忽略大小写与空白）。
func IsSuperAdminRole(roleNames string) bool {
	if strings.TrimSpace(roleNames) == "" {
		return false
	}
	for _, role := range strings.Split(roleNames, ",") {
		lower := strings.ToLower(strings.TrimSpace(role))
		if lower == SuperAdminRoleAdministrator || lower == SuperAdminRoleAdmin {
			return true
		}
	}
	return false
}

// HasGlobalWildcardPermission 判断权限码集合中是否包含全局通配权限码（"*"、"*/*"、"*:*" 或 "*:*:*"）。
func HasGlobalWildcardPermission(userPerms []string) bool {
	for _, perm := range userPerms {
		switch strings.TrimSpace(perm) {
		case "*", "*/*", "*:*", "*:*:*":
			return true
		}
	}
	return false
}

// HasPermission 判断用户权限码集合是否覆盖全部所需权限 required；
// 支持全局通配权限码 "*"、"*/*"、"*:*" 与 "*:*:*"。若 required 为空或全为空白，返回 false。
func HasPermission(userPerms []string, required ...string) bool {
	return matchPermissions(userPerms, true, true, required...)
}

// HasAnyPermission 判断用户权限码集合是否覆盖任意一个所需权限 required；
// 支持全局通配权限码 "*"、"*/*"、"*:*" 与 "*:*:*"。若 required 为空或全为空白，返回 false。
func HasAnyPermission(userPerms []string, required ...string) bool {
	return matchPermissions(userPerms, false, true, required...)
}

// HasExactPermission 按精确权限码匹配 required（禁止全局通配权限绕过）；
// all=true 时要求全部命中，all=false 时要求至少命中一项。
func HasExactPermission(userPerms []string, all bool, required ...string) bool {
	return matchPermissions(userPerms, all, false, required...)
}

func matchPermissions(userPerms []string, all, allowWildcard bool, required ...string) bool {
	normalizedRequired := make([]string, 0, len(required))
	for _, req := range required {
		if trimmed := strings.TrimSpace(req); trimmed != "" {
			normalizedRequired = append(normalizedRequired, trimmed)
		}
	}
	if len(normalizedRequired) == 0 || len(userPerms) == 0 {
		return false
	}

	permSet := make(map[string]struct{}, len(userPerms))
	for _, perm := range userPerms {
		if trimmed := strings.TrimSpace(perm); trimmed != "" {
			permSet[trimmed] = struct{}{}
		}
	}
	if len(permSet) == 0 {
		return false
	}

	if allowWildcard {
		for _, wc := range []string{"*", "*/*", "*:*", "*:*:*"} {
			if _, ok := permSet[wc]; ok {
				return true
			}
		}
	}

	if all {
		for _, req := range normalizedRequired {
			if _, ok := permSet[req]; !ok {
				return false
			}
		}
		return true
	}
	for _, req := range normalizedRequired {
		if _, ok := permSet[req]; ok {
			return true
		}
	}
	return false
}

// RequireTenantClaims 从上下文提取并校验登录态 Claims 与当前租户上下文的一致性：
// 要求 claims != nil、claims.UserID > 0、claims.TenantID 非空且严格等于 tenant.FromTenant(ctx)。
// 未登录或缺失租户声明返回 ErrMissingTenantClaims（Unauthenticated）；跨租户不一致返回 ErrTenantMismatch（PermissionDenied）。
func RequireTenantClaims(ctx context.Context) (*BladeClaims, error) {
	claims := FromClaims(ctx)
	if claims == nil || claims.UserID <= 0 || strings.TrimSpace(claims.TenantID) == "" {
		return nil, ErrMissingTenantClaims
	}
	if claims.TenantID != tenant.FromTenant(ctx) {
		return nil, ErrTenantMismatch
	}
	return claims, nil
}
