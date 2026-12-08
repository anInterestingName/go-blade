// Package middleware 提供基于公共鉴权底座的网关统一鉴权与内置基础设施白名单装配。
package middleware

import (
	"net/http"
	"strings"

	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
)

// DefaultBuiltinWhitelist 网关始终保留的系统内置免鉴权白名单路径集合。
var DefaultBuiltinWhitelist = []string{
	"/ping",
	"/metrics",
	"/openapi.yaml",
	"/healthz/live",
	"/healthz/ready",
}

// BuildGatewayWhitelist 将网关内置基础白名单与用户自定义白名单合并去重。
func BuildGatewayWhitelist(custom []string) []string {
	return pkgmiddleware.BuildWhitelist(DefaultBuiltinWhitelist, custom)
}

// BuildGatewayWhitelistWithDisabled 将网关内置基础白名单与自定义白名单合并去重后，
// 精确剔除所有已在当前环境关闭的内置端点路径，防止自定义配置误配置将其重新放行。
func BuildGatewayWhitelistWithDisabled(custom []string, disabled ...string) []string {
	merged := BuildGatewayWhitelist(custom)
	if len(disabled) == 0 {
		return merged
	}
	blocked := make(map[string]struct{}, len(disabled))
	for _, raw := range disabled {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			blocked[trimmed] = struct{}{}
		}
	}
	if len(blocked) == 0 {
		return merged
	}
	filtered := make([]string, 0, len(merged))
	for _, p := range merged {
		if _, skip := blocked[p]; skip {
			continue
		}
		filtered = append(filtered, p)
	}
	return filtered
}

// GatewayAuthMiddleware 网关统一鉴权与租户提取中间件（复用 pkg/middleware.DynamicAuthMiddleware）。
type GatewayAuthMiddleware = pkgmiddleware.DynamicAuthMiddleware

// NewGatewayAuthMiddleware 构造网关鉴权中间件（支持任意 TokenValidator，含 JWTHandler、JWKSValidator 或 CompositeValidator）。
func NewGatewayAuthMiddleware(validator jwt.TokenValidator, whitelist []string) *GatewayAuthMiddleware {
	return pkgmiddleware.NewDynamicAuthMiddlewareWithOptions(validator, whitelist, pkgmiddleware.AuthMiddlewareOptions{
		ForbiddenHTTPStatus: http.StatusOK,
	})
}
