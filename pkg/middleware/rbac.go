// Package middleware 提供微服务通用的 HTTP 中间件，包括 JWT 鉴权拦截、RBAC 权限校验、上下文注入与跨域支持。
package middleware

import (
	"context"
	"net/http"
	"strings"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
)

const (
	// SuperAdminRoleAdministrator SpringBlade 默认超级管理员角色别名 ("administrator")。
	SuperAdminRoleAdministrator = jwt.SuperAdminRoleAdministrator
	// SuperAdminRoleAdmin 常用超级管理员角色简写 ("admin")。
	SuperAdminRoleAdmin = jwt.SuperAdminRoleAdmin
)

// IsSuperAdminRole 判断给定的逗号分隔角色字符串中是否包含超级管理员角色（administrator 或 admin）。
func IsSuperAdminRole(roleNames string) bool {
	return jwt.IsSuperAdminRole(roleNames)
}

// HasGlobalWildcardPermission 判断权限码集合中是否包含全局通配权限码（"*"、"*/*"、"*:*" 或 "*:*:*"）。
func HasGlobalWildcardPermission(userPerms []string) bool {
	return jwt.HasGlobalWildcardPermission(userPerms)
}

// HasPermission 判断用户权限码集合是否覆盖全部所需权限 required，支持全局通配权限码。
func HasPermission(userPerms []string, required ...string) bool {
	return jwt.HasPermission(userPerms, required...)
}

// HasAnyPermission 判断用户权限码集合是否覆盖任意一个所需权限 required，支持全局通配权限码。
func HasAnyPermission(userPerms []string, required ...string) bool {
	return jwt.HasAnyPermission(userPerms, required...)
}

type permissionsCtxKeyType struct{}

var permissionsCtxKey = permissionsCtxKeyType{}

// WithPermissions 将当前用户拥有的权限码集合（如 ["user:add", "user:edit"]）注入到 context.Context 中。
func WithPermissions(ctx context.Context, perms []string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	copied := make([]string, 0, len(perms))
	for _, p := range perms {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			copied = append(copied, trimmed)
		}
	}
	return context.WithValue(ctx, permissionsCtxKey, copied)
}

// FromPermissions 从 context.Context 中提取当前用户拥有的权限码切片。
// 若未设置权限上下文，返回 nil。
func FromPermissions(ctx context.Context) []string {
	if ctx == nil {
		return nil
	}
	if perms, ok := ctx.Value(permissionsCtxKey).([]string); ok {
		return perms
	}
	return nil
}

// RequirePermissions 构造接口级权限码校验 HTTP 中间件。
// 检查当前请求上下文中的权限码集合 FromPermissions(r.Context())（或超级管理员角色 administrator / admin）：
// 当具备全部 requiredPerms（或拥有全局通配权限 "*"、"*/*"、"*:*"、"*:*:*" / 超级管理员身份）时放行，否则返回 HTTP 403 Forbidden。
func RequirePermissions(requiredPerms ...string) func(http.HandlerFunc) http.HandlerFunc {
	normalizedRequired := make([]string, 0, len(requiredPerms))
	for _, perm := range requiredPerms {
		if trimmed := strings.TrimSpace(perm); trimmed != "" {
			normalizedRequired = append(normalizedRequired, trimmed)
		}
	}

	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			claims := FromClaims(ctx)

			// 超级管理员角色直接豁免权限码检查
			if claims != nil && jwt.IsSuperAdminRole(claims.RoleName) {
				next(w, r)
				return
			}

			if len(normalizedRequired) == 0 {
				next(w, r)
				return
			}

			if !jwt.HasPermission(FromPermissions(ctx), normalizedRequired...) {
				response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, "权限不足，拒绝访问")
				return
			}

			next(w, r)
		}
	}
}
