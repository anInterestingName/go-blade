// Package middleware 提供统一网关层的核心中间件（租户提取、跨域与鉴权拦截）。
package middleware

import (
	"net/http"
	"strings"
	"sync"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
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
	seen := make(map[string]struct{}, len(DefaultBuiltinWhitelist)+len(custom))
	merged := make([]string, 0, len(DefaultBuiltinWhitelist)+len(custom))
	for _, p := range DefaultBuiltinWhitelist {
		seen[p] = struct{}{}
		merged = append(merged, p)
	}
	for _, raw := range custom {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		if _, exists := seen[p]; !exists {
			seen[p] = struct{}{}
			merged = append(merged, p)
		}
	}
	return merged
}

// GatewayAuthMiddleware 网关统一鉴权与租户提取中间件（支持运行时并发安全热更新鉴权白名单与可选鉴权路径）。
type GatewayAuthMiddleware struct {
	validator         jwt.TokenValidator
	mu                sync.RWMutex
	whitelist         []string
	optionalAuthPaths []string
}

// NewGatewayAuthMiddleware 构造网关鉴权中间件（支持任意 TokenValidator，含 JWTHandler、JWKSValidator 或 CompositeValidator）。
func NewGatewayAuthMiddleware(validator jwt.TokenValidator, whitelist []string) *GatewayAuthMiddleware {
	cp := make([]string, len(whitelist))
	copy(cp, whitelist)
	return &GatewayAuthMiddleware{
		validator: validator,
		whitelist: cp,
	}
}

// UpdateWhitelist 在运行时并发安全地原子替换网关免鉴权白名单路径列表。
func (m *GatewayAuthMiddleware) UpdateWhitelist(whitelist []string) {
	if m == nil {
		return
	}
	cp := make([]string, len(whitelist))
	copy(cp, whitelist)
	m.mu.Lock()
	m.whitelist = cp
	m.mu.Unlock()
}

// Whitelist 返回当前生效的免鉴权白名单副本。
func (m *GatewayAuthMiddleware) Whitelist() []string {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := make([]string, len(m.whitelist))
	copy(cp, m.whitelist)
	return cp
}

// UpdateOptionalAuthPaths 在运行时并发安全地原子替换支持可选鉴权（有认证头时强制验签、无认证头时放行）的公开路径列表。
func (m *GatewayAuthMiddleware) UpdateOptionalAuthPaths(paths []string) {
	if m == nil {
		return
	}
	seen := make(map[string]struct{}, len(paths))
	cp := make([]string, 0, len(paths))
	for _, raw := range paths {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		cp = append(cp, p)
	}
	m.mu.Lock()
	m.optionalAuthPaths = cp
	m.mu.Unlock()
}

// OptionalAuthPaths 返回当前生效的可选鉴权公开路径副本。
func (m *GatewayAuthMiddleware) OptionalAuthPaths() []string {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := make([]string, len(m.optionalAuthPaths))
	copy(cp, m.optionalAuthPaths)
	return cp
}

// Handle 执行 HTTP 请求前置拦截。
func (m *GatewayAuthMiddleware) Handle(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		// 1. 提取请求头中的原始 Blade-Tenant-Id
		rawHeaderTenant := strings.TrimSpace(r.Header.Get(tenant.HeaderTenantID))

		// 2. 检查是否匹配白名单路径
		path := r.URL.Path
		hasAuthHeader := strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderBladeAuth)) != "" ||
			strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderAuthorization)) != ""
		authenticatedOptional := m.isOptionalAuthPath(path) && hasAuthHeader
		if m.isWhitelisted(path) && !authenticatedOptional {
			tenantID := rawHeaderTenant
			if tenantID == "" {
				tenantID = tenant.DefaultTenantID
			}
			ctx = tenant.WithTenant(ctx, tenantID)
			next(w, r.WithContext(ctx))
			return
		}

		// 3. 提取 Token (优先 Blade-Auth，次选 Authorization)
		token := strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderBladeAuth))
		if token == "" {
			token = strings.TrimSpace(r.Header.Get(pkgmiddleware.HeaderAuthorization))
		}

		if token == "" {
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.Unauthorized, i18n.Text(ctx, "未提供认证令牌", "An access token is required"))
			return
		}

		if m.validator == nil {
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenInvalid, i18n.Text(ctx, "令牌校验器未就绪", "Token validation is temporarily unavailable"))
			return
		}

		// 4. 解析与校验 Token
		claims, err := m.validator.ValidateToken(ctx, token)
		if err != nil {
			if err == jwt.ErrTokenExpired {
				response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenExpired, i18n.Text(ctx, "令牌已过期，请重新登录", "Your access token has expired. Please sign in again."))
				return
			}
			if err == jwt.ErrTokenRevoked {
				response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.Unauthorized, i18n.Text(ctx, "令牌已注销，请重新登录", "Your session has ended. Please sign in again."))
				return
			}
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenInvalid, i18n.Text(ctx, "令牌无效或签名不匹配", "Invalid access token"))
			return
		}

		// 5. 严格校验租户一致性（防止跨租户越权操作，绝不豁免 "000000"）
		if rawHeaderTenant != "" && claims.TenantID != "" && rawHeaderTenant != claims.TenantID {
			response.ResultResponse(ctx, w, nil, xerr.NewLocalizedCodeError(ctx, xerr.Forbidden, "租户信息不匹配，拒绝跨租户访问", "The requested tenant does not match your session"))
			return
		}

		// 6. 强制以已验证的 claims.TenantID 作为当前上下文租户，防止未传 Header 时退回 "000000"
		if claims.TenantID != "" {
			ctx = tenant.WithTenant(ctx, claims.TenantID)
		} else if rawHeaderTenant != "" {
			ctx = tenant.WithTenant(ctx, rawHeaderTenant)
		} else {
			ctx = tenant.WithTenant(ctx, tenant.DefaultTenantID)
		}

		// 7. 将当前用户 Claims 注入上下文传递给下游
		ctx = pkgmiddleware.WithClaims(ctx, claims)
		next(w, r.WithContext(ctx))
	}
}

// isWhitelisted 检查目标路径是否属于白名单。
func (m *GatewayAuthMiddleware) isWhitelisted(path string) bool {
	m.mu.RLock()
	list := m.whitelist
	m.mu.RUnlock()
	for _, pattern := range list {
		if pkgmiddleware.MatchWhitelist(path, pattern) {
			return true
		}
	}
	return false
}

// isOptionalAuthPath 检查目标路径是否启用了可选鉴权双模策略。
func (m *GatewayAuthMiddleware) isOptionalAuthPath(path string) bool {
	m.mu.RLock()
	list := m.optionalAuthPaths
	m.mu.RUnlock()
	for _, pattern := range list {
		if pkgmiddleware.MatchWhitelist(path, pattern) {
			return true
		}
	}
	return false
}
