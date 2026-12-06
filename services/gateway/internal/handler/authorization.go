// Package handler 提供网关接口权限组合校验。
package handler

import (
	"context"
	"net/http"

	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/xerr"
)

func hasRequestPermission(ctx context.Context, required string) bool {
	claims := pkgmiddleware.FromClaims(ctx)
	if claims == nil {
		return false
	}
	if jwt.IsSuperAdminRole(claims.RoleName) {
		return true
	}
	return jwt.HasPermission(pkgmiddleware.FromPermissions(ctx), required)
}

func requireAnyPerm(perms ...string) func(http.HandlerFunc) http.HandlerFunc {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			for _, perm := range perms {
				if hasRequestPermission(r.Context(), perm) {
					next(w, r)
					return
				}
			}
			response.FailJsonWithStatus(r.Context(), w, http.StatusForbidden, xerr.Forbidden, "权限不足，拒绝访问")
		}
	}
}
