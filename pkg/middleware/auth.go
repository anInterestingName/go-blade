package middleware

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
)

const (
	// HeaderBladeAuth SpringBlade 自定义凭证请求头名称 ("Blade-Auth")
	HeaderBladeAuth = "Blade-Auth"
	// HeaderAuthorization 标准 HTTP 鉴权请求头名称 ("Authorization")
	HeaderAuthorization = "Authorization"
)

// WithClaims 将解析后的 JWT 载荷写入请求上下文（委托至 pkg/jwt.WithClaims 统一存储键）。
func WithClaims(ctx context.Context, claims *jwt.BladeClaims) context.Context {
	return jwt.WithClaims(ctx, claims)
}

// FromClaims 从请求上下文提取已验证的用户声明（委托至 pkg/jwt.FromClaims）。
func FromClaims(ctx context.Context) *jwt.BladeClaims {
	return jwt.FromClaims(ctx)
}

func hasPathPrefix(path, prefix string) bool {
	return path == prefix || (len(path) > len(prefix) && path[len(prefix)] == '/' && strings.HasPrefix(path, prefix))
}

// MatchWhitelist 判断请求路径 path 是否匹配白名单规则 pattern。
// 支持精确匹配、/* 通配后缀及目录前缀边界匹配，避免 /oauth/captcha 误放行 /oauth/captcha_secret。
func MatchWhitelist(path, pattern string) bool {
	if pattern == "" {
		return false
	}
	if pattern == "/*" {
		return true
	}
	if strings.HasSuffix(pattern, "/*") {
		prefix := strings.TrimSuffix(pattern, "/*")
		if prefix == "" {
			return true
		}
		return hasPathPrefix(path, prefix)
	}
	if path == pattern {
		return true
	}
	clean := strings.TrimSuffix(pattern, "/")
	if clean == "" {
		return path == "/"
	}
	return hasPathPrefix(path, clean)
}

// BuildWhitelist 将内置基础白名单与自定义白名单合并、裁剪空白并去重。
func BuildWhitelist(builtin, custom []string) []string {
	seen := make(map[string]struct{}, len(builtin)+len(custom))
	merged := make([]string, 0, len(builtin)+len(custom))
	appendUnique := func(items []string) {
		for _, raw := range items {
			p := strings.TrimSpace(raw)
			if p == "" {
				continue
			}
			if _, ok := seen[p]; ok {
				continue
			}
			seen[p] = struct{}{}
			merged = append(merged, p)
		}
	}
	appendUnique(builtin)
	appendUnique(custom)
	return merged
}

// AuthMiddlewareOptions 配置动态鉴权中间件的可选响应行为。
type AuthMiddlewareOptions struct {
	// ForbiddenHTTPStatus 指定跨租户拒绝时写入的 HTTP 状态码（默认 http.StatusForbidden，网关兼容模式下可设为 http.StatusOK）。
	ForbiddenHTTPStatus int
}

// DynamicAuthMiddleware 提供支持运行时并发安全热更新白名单与可选鉴权路径的 HTTP 统一鉴权中间件。
type DynamicAuthMiddleware struct {
	validator           jwt.TokenValidator
	forbiddenHTTPStatus int
	whitelist           atomic.Pointer[[]string]
	optionalAuthPaths   atomic.Pointer[[]string]
}

// NewDynamicAuthMiddleware 构造支持任意 TokenValidator 与运行时热更新白名单的 HTTP 鉴权中间件。
func NewDynamicAuthMiddleware(validator jwt.TokenValidator, whitelist []string) *DynamicAuthMiddleware {
	return NewDynamicAuthMiddlewareWithOptions(validator, whitelist, AuthMiddlewareOptions{})
}

// NewDynamicAuthMiddlewareWithOptions 使用自定义响应选项构造动态 HTTP 鉴权中间件。
func NewDynamicAuthMiddlewareWithOptions(validator jwt.TokenValidator, whitelist []string, opts AuthMiddlewareOptions) *DynamicAuthMiddleware {
	statusCode := opts.ForbiddenHTTPStatus
	if statusCode == 0 {
		statusCode = http.StatusForbidden
	}
	m := &DynamicAuthMiddleware{
		validator:           validator,
		forbiddenHTTPStatus: statusCode,
	}
	m.UpdateWhitelist(whitelist)
	return m
}

// UpdateWhitelist 在运行时并发安全地原子替换免鉴权白名单路径列表。
func (m *DynamicAuthMiddleware) UpdateWhitelist(whitelist []string) {
	if m == nil {
		return
	}
	cleaned := BuildWhitelist(nil, whitelist)
	m.whitelist.Store(&cleaned)
}

// Whitelist 返回当前生效的免鉴权白名单副本。
func (m *DynamicAuthMiddleware) Whitelist() []string {
	if m == nil {
		return nil
	}
	ptr := m.whitelist.Load()
	if ptr == nil {
		return nil
	}
	out := make([]string, len(*ptr))
	copy(out, *ptr)
	return out
}

// UpdateOptionalAuthPaths 在运行时并发安全地更新可选鉴权公开路径（无令牌放行，携带令牌时严格验签）。
func (m *DynamicAuthMiddleware) UpdateOptionalAuthPaths(paths []string) {
	if m == nil {
		return
	}
	cleaned := BuildWhitelist(nil, paths)
	m.optionalAuthPaths.Store(&cleaned)
}

// OptionalAuthPaths 返回当前生效的可选鉴权公开路径副本。
func (m *DynamicAuthMiddleware) OptionalAuthPaths() []string {
	if m == nil {
		return nil
	}
	ptr := m.optionalAuthPaths.Load()
	if ptr == nil {
		return nil
	}
	out := make([]string, len(*ptr))
	copy(out, *ptr)
	return out
}

// Handle 包装下游 HTTP 处理器，执行白名单、可选鉴权、JWT 验签与跨租户一致性校验。
func (m *DynamicAuthMiddleware) Handle(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		path := r.URL.Path
		tokenStr := extractBearerToken(r)

		authenticatedOptional := tokenStr != "" && m.isOptionalAuthPath(path)
		if !authenticatedOptional && m.isWhitelisted(path) {
			if headerTenant := strings.TrimSpace(r.Header.Get(tenant.HeaderTenantID)); headerTenant != "" && tenant.IsValidTenantID(headerTenant) {
				ctx = tenant.WithTenant(ctx, headerTenant)
			}
			next(w, r.WithContext(ctx))
			return
		}

		if tokenStr == "" {
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.Unauthorized,
				i18n.Text(ctx, "缺少访问令牌", "An access token is required"))
			return
		}
		if isNilTokenValidator(m.validator) {
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenInvalid,
				i18n.Text(ctx, "令牌校验器未配置", "Token validator is not configured"))
			return
		}

		claims, err := m.validator.ValidateToken(ctx, tokenStr)
		if err != nil {
			switch {
			case errors.Is(err, jwt.ErrTokenExpired):
				response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenExpired,
					i18n.Text(ctx, "登录已过期，请重新登录", "Session expired, please sign in again"))
			case errors.Is(err, jwt.ErrTokenRevoked):
				response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.Unauthorized,
					i18n.Text(ctx, "登录已注销，请重新登录", "Session revoked, please sign in again"))
			default:
				response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenInvalid,
					i18n.Text(ctx, "令牌无效或已过期", "Invalid or expired access token"))
			}
			return
		}

		if claims == nil || claims.UserID <= 0 || !tenant.IsValidTenantID(claims.TenantID) {
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.TokenInvalid,
				i18n.Text(ctx, "令牌载荷缺少有效身份", "Token claims missing valid identity"))
			return
		}

		headerTenant := strings.TrimSpace(r.Header.Get(tenant.HeaderTenantID))
		if headerTenant != "" && headerTenant != claims.TenantID {
			response.FailJsonWithStatus(ctx, w, m.forbiddenHTTPStatus, xerr.Forbidden,
				i18n.Text(ctx, "租户信息不匹配，拒绝跨租户访问", "Tenant mismatch, cross-tenant access denied"))
			return
		}

		ctx = WithClaims(ctx, claims)
		ctx = tenant.WithTenant(ctx, claims.TenantID)
		next(w, r.WithContext(ctx))
	}
}

func (m *DynamicAuthMiddleware) isWhitelisted(path string) bool {
	if m == nil {
		return false
	}
	ptr := m.whitelist.Load()
	if ptr == nil {
		return false
	}
	for _, pattern := range *ptr {
		if MatchWhitelist(path, pattern) {
			return true
		}
	}
	return false
}

func (m *DynamicAuthMiddleware) isOptionalAuthPath(path string) bool {
	if m == nil {
		return false
	}
	ptr := m.optionalAuthPaths.Load()
	if ptr == nil {
		return false
	}
	for _, pattern := range *ptr {
		if MatchWhitelist(path, pattern) {
			return true
		}
	}
	return false
}

// AuthMiddleware 构造 HTTP 统一鉴权拦截中间件（基于对称 JWTHandler）。
func AuthMiddleware(jwtHandler *jwt.JWTHandler, whiteList ...string) func(http.HandlerFunc) http.HandlerFunc {
	return AuthMiddlewareWithValidator(jwtHandler, whiteList...)
}

// AuthMiddlewareWithValidator 构造支持任意 TokenValidator（含 JWTHandler、JWKSValidator 及 CompositeValidator）的 HTTP 鉴权中间件。
func AuthMiddlewareWithValidator(validator jwt.TokenValidator, whiteList ...string) func(http.HandlerFunc) http.HandlerFunc {
	return NewDynamicAuthMiddleware(validator, whiteList).Handle
}

func extractBearerToken(r *http.Request) string {
	if r == nil {
		return ""
	}
	if token := parseAuthHeaderValue(r.Header.Get(HeaderBladeAuth)); token != "" {
		return token
	}
	return parseAuthHeaderValue(r.Header.Get(HeaderAuthorization))
}

func parseAuthHeaderValue(headerVal string) string {
	raw := strings.TrimSpace(headerVal)
	if raw == "" {
		return ""
	}
	if len(raw) >= 7 && strings.EqualFold(raw[:7], "Bearer ") {
		return strings.TrimSpace(raw[7:])
	}
	return raw
}

func isNilTokenValidator(v jwt.TokenValidator) bool {
	if v == nil {
		return true
	}
	if jh, ok := v.(*jwt.JWTHandler); ok && jh == nil {
		return true
	}
	return false
}
