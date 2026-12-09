// Package handler 提供声明式网关契约运行时与 ServiceContext 的适配层。
package handler

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/gateway"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	gwmiddleware "github.com/go-blade/services/gateway/internal/middleware"
	"github.com/go-blade/services/gateway/internal/svc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type (
	exactPermsLoadedKey            struct{}
	identityPermsLoadedKey         struct{}
	contractExactPermKey           struct{}
	contractBypassReplayKey        struct{}
	contractHeaderKeyIdempotentKey struct{}
	contractSkipAuditKey           struct{}
	contractSkipErrorLogKey        struct{}
	routeLookupKey                 struct{}
)

type routeLookupResult struct {
	runtime *ContractRuntime
	route   contract.HTTPRouteSpec
	found   bool
}

type paramRouteEntry struct {
	segments []string
	route    contract.HTTPRouteSpec
}

// ContractRuntime 将网关 ServiceContext 基础设施适配为 pkg/gateway.RuntimeAdapters，
// 并维护已注册契约路由的治理元数据索引（供全局前置中间件与公开白名单同步使用）。
type ContractRuntime struct {
	svcCtx            *svc.ServiceContext
	mu                sync.RWMutex
	whitelistMu       sync.Mutex
	trustedMu         sync.RWMutex
	trustedRawCIDRs   []string
	trustedNets       []*net.IPNet
	staticRoutes      map[string]contract.HTTPRouteSpec
	paramRoutes       map[string][]paramRouteEntry
	publicPaths       map[string]struct{}
	optionalAuthPaths map[string]struct{}
	publicGuards      map[string]func(*http.Request) bool
	adapters          *gateway.RuntimeAdapters
}

// NewContractRuntime 构造并初始化与 ServiceContext 绑定的契约网关运行时适配器。
func NewContractRuntime(svcCtx *svc.ServiceContext) *ContractRuntime {
	rt := &ContractRuntime{
		svcCtx:            svcCtx,
		staticRoutes:      make(map[string]contract.HTTPRouteSpec),
		paramRoutes:       make(map[string][]paramRouteEntry),
		publicPaths:       make(map[string]struct{}),
		optionalAuthPaths: make(map[string]struct{}),
		publicGuards:      make(map[string]func(*http.Request) bool),
	}
	rt.adapters = &gateway.RuntimeAdapters{
		RegisterRoute:      rt.registerRoute,
		EnsurePermissions:  rt.ensurePermissions,
		VerifyTenant:       rt.verifyTenant,
		MapError:           rt.mapError,
		UnavailableMessage: unavailableMessageForService,
		ClientIP:           rt.clientIP,
	}
	if svcCtx != nil {
		svcCtx.ContractPublicPaths = rt.PublicWhitelistPatterns
		svcCtx.ContractOptionalAuthPaths = rt.OptionalAuthPaths
	}
	return rt
}

// Adapters 返回可注入 pkg/gateway.Endpoint 的运行时基础设施适配器。
func (c *ContractRuntime) Adapters() *gateway.RuntimeAdapters {
	if c == nil {
		return nil
	}
	return c.adapters
}

// WrapCustomHandler 为标注 custom_handler=true 的处理器套用契约治理包装器。
func (c *ContractRuntime) WrapCustomHandler(route contract.HTTPRouteSpec, handler http.HandlerFunc) (http.HandlerFunc, error) {
	return gateway.WrapCustomHandlerE(route, c.Adapters(), handler)
}

// GovernanceMiddleware 返回用于全局 server.Use 链的前置契约治理中间件。
// 该中间件在 AuditMiddleware、ErrorLogMiddleware、IdempotentMiddleware 与鉴权加载前执行，
// 负责提前注入 Cache-Control: no-store、auditlog.WithPayloadOmitted（保留外层 *operationMetadata 指针）、
// 请求体大小限制（omit_audit_payload=true 时注入 http.MaxBytesReader；否则已知超长直接返回 413，流式/分块请求交由下游 Stage 1 拦截以免 AuditMiddleware 吞掉 MaxBytesError）
// 与路由级精确权限/幂等跳过标记。
func (c *ContractRuntime) GovernanceMiddleware() func(http.HandlerFunc) http.HandlerFunc {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if c != nil && r != nil {
				ctx := r.Context()
				route, ok := c.lookupRouteUncached(r)
				ctx = context.WithValue(ctx, routeLookupKey{}, routeLookupResult{
					runtime: c,
					route:   route,
					found:   ok,
				})
				ctx = httputil.WithClientIP(ctx, httputil.ExtractClientIPWithNets(r, c.trustedProxyNets()))
				if ok {
					if route.Binding.NoStore {
						w.Header().Set("Cache-Control", "no-store")
					}
					if route.Binding.OmitAuditPayload && !auditlog.PayloadOmitted(ctx) {
						ctx = auditlog.WithPayloadOmitted(ctx)
					}
					if route.Binding.MaxBodyBytes > 0 && r.Body != nil && !route.Binding.OmitAuditPayload && r.ContentLength > route.Binding.MaxBodyBytes {
						response.FailJsonWithStatus(ctx, w, http.StatusRequestEntityTooLarge, http.StatusRequestEntityTooLarge, "请求体超过允许大小限制")
						return
					}
					if route.Binding.IdempotentMode == contract.IdempotentBypassReplay {
						ctx = context.WithValue(ctx, contractBypassReplayKey{}, true)
					}
					if route.Binding.IdempotentMode == contract.IdempotentHeaderKey {
						ctx = context.WithValue(ctx, contractHeaderKeyIdempotentKey{}, true)
					}
					if route.EffectiveAuth().ExactPermission {
						ctx = context.WithValue(ctx, contractExactPermKey{}, true)
					}
					if route.Binding.SkipAudit {
						ctx = context.WithValue(ctx, contractSkipAuditKey{}, true)
					}
					if route.Binding.SkipErrorLog {
						ctx = context.WithValue(ctx, contractSkipErrorLogKey{}, true)
					}
				}
				r = r.WithContext(ctx)
				if ok && route.Binding.MaxBodyBytes > 0 && r.Body != nil && route.Binding.OmitAuditPayload {
					r.Body = http.MaxBytesReader(w, r.Body, route.Binding.MaxBodyBytes)
				}
			}
			next(w, r)
		}
	}
}

// LookupRoute 根据请求方法与路径查找已登记的契约路由元数据（支持静态路径与 :param 路径参数路由）。
// 若请求经过 GovernanceMiddleware，将直接复用上下文中同运行时实例缓存的 3 态结果（命中/未命中）避免重复查表。
func (c *ContractRuntime) LookupRoute(r *http.Request) (contract.HTTPRouteSpec, bool) {
	if c == nil || r == nil || r.URL == nil {
		return contract.HTTPRouteSpec{}, false
	}
	if cached, ok := r.Context().Value(routeLookupKey{}).(routeLookupResult); ok && cached.runtime == c {
		return cached.route, cached.found
	}
	return c.lookupRouteUncached(r)
}

func (c *ContractRuntime) lookupRouteUncached(r *http.Request) (contract.HTTPRouteSpec, bool) {
	if c == nil || r == nil || r.URL == nil {
		return contract.HTTPRouteSpec{}, false
	}
	method := strings.ToUpper(strings.TrimSpace(r.Method))
	reqPath := r.URL.Path

	c.mu.RLock()
	defer c.mu.RUnlock()

	if route, ok := c.staticRoutes[method+" "+reqPath]; ok {
		return route, true
	}

	candidates := c.paramRoutes[method]
	if len(candidates) == 0 {
		return contract.HTTPRouteSpec{}, false
	}
	reqSegs := splitCleanSegments(reqPath)
	for _, cand := range candidates {
		if matchParamSegments(cand.segments, reqSegs) {
			return cand.route, true
		}
	}
	return contract.HTTPRouteSpec{}, false
}

// IsOmitAuditPayload 判断当前请求匹配的契约路由是否要求省略操作审计请求载荷。
func (c *ContractRuntime) IsOmitAuditPayload(r *http.Request) bool {
	route, ok := c.LookupRoute(r)
	return ok && route.Binding.OmitAuditPayload
}

// IsBypassReplay 判断当前请求匹配的契约路由是否要求跳过网关防重放幂等中间件。
func (c *ContractRuntime) IsBypassReplay(r *http.Request) bool {
	if r != nil {
		if marked, _ := r.Context().Value(contractBypassReplayKey{}).(bool); marked {
			return true
		}
	}
	route, ok := c.LookupRoute(r)
	return ok && route.Binding.IdempotentMode == contract.IdempotentBypassReplay
}

// IsHeaderKeyIdempotent 判断当前请求匹配的契约路由是否采用由 Stage 1 校验并透传单值 Idempotency-Key 的 HEADER_KEY 模式。
func (c *ContractRuntime) IsHeaderKeyIdempotent(r *http.Request) bool {
	if r != nil {
		if marked, _ := r.Context().Value(contractHeaderKeyIdempotentKey{}).(bool); marked {
			return true
		}
	}
	route, ok := c.LookupRoute(r)
	return ok && route.Binding.IdempotentMode == contract.IdempotentHeaderKey
}

// SkipGatewayIdempotentMiddleware 判断当前请求是否应跳过全局前置 IdempotentMiddleware（包含 BYPASS_REPLAY 与 HEADER_KEY）。
func (c *ContractRuntime) SkipGatewayIdempotentMiddleware(r *http.Request) bool {
	return c.IsBypassReplay(r) || c.IsHeaderKeyIdempotent(r)
}

// SkipAuditMiddleware 判断当前请求匹配的契约路由是否声明跳过网关操作审计中间件。
func (c *ContractRuntime) SkipAuditMiddleware(r *http.Request) bool {
	if r != nil {
		if marked, _ := r.Context().Value(contractSkipAuditKey{}).(bool); marked {
			return true
		}
	}
	route, ok := c.LookupRoute(r)
	return ok && route.Binding.SkipAudit
}

// SkipErrorLogMiddleware 判断当前请求匹配的契约路由是否声明跳过网关异常日志采集中间件。
func (c *ContractRuntime) SkipErrorLogMiddleware(r *http.Request) bool {
	if r != nil {
		if marked, _ := r.Context().Value(contractSkipErrorLogKey{}).(bool); marked {
			return true
		}
	}
	route, ok := c.LookupRoute(r)
	return ok && route.Binding.SkipErrorLog
}

// PublicGuardDecision 表示公开路由自定义匿名守卫的判定结果。
type PublicGuardDecision uint8

const (
	// PublicGuardNone 表示该路由未注册匿名守卫，沿用标准鉴权流程。
	PublicGuardNone PublicGuardDecision = iota
	// PublicGuardAllow 表示匿名守卫已放行，跳过用户认证与请求头租户注入。
	PublicGuardAllow
	// PublicGuardDeny 表示匿名守卫拒绝放行，要求执行严格用户鉴权。
	PublicGuardDeny
)

// RegisterPublicGuard 为指定 PUBLIC 契约方法注册额外的请求级匿名放行校验函数。
// 若校验返回 false，网关鉴权层将拒绝匿名穿透并强制校验用户令牌。
func (c *ContractRuntime) RegisterPublicGuard(fullMethod string, guard func(*http.Request) bool) {
	if c == nil || fullMethod == "" || guard == nil {
		return
	}
	c.mu.Lock()
	c.publicGuards[fullMethod] = guard
	c.mu.Unlock()
}

// EvaluatePublicGuard 判定当前请求在命中 PUBLIC 契约路由时的匿名守卫策略。
func (c *ContractRuntime) EvaluatePublicGuard(r *http.Request) PublicGuardDecision {
	if c == nil || r == nil {
		return PublicGuardNone
	}
	route, ok := c.LookupRoute(r)
	if !ok || route.EffectiveAuth().Access != contract.AccessPublic {
		return PublicGuardNone
	}
	c.mu.RLock()
	guard := c.publicGuards[route.FullMethod]
	c.mu.RUnlock()
	if guard == nil {
		return PublicGuardNone
	}
	if guard(r) {
		return PublicGuardAllow
	}
	return PublicGuardDeny
}

// IsExactPermission 判断当前请求匹配的契约路由是否要求实时精确权限校验。
func (c *ContractRuntime) IsExactPermission(r *http.Request) bool {
	if r != nil {
		if marked, _ := r.Context().Value(contractExactPermKey{}).(bool); marked {
			return true
		}
	}
	route, ok := c.LookupRoute(r)
	return ok && route.EffectiveAuth().ExactPermission
}

// IsNoStore 判断当前请求匹配的契约路由是否要求输出 Cache-Control: no-store。
func (c *ContractRuntime) IsNoStore(r *http.Request) bool {
	route, ok := c.LookupRoute(r)
	return ok && route.Binding.NoStore
}

// RateLimitGroup 返回当前请求匹配的契约路由独立限流分组名（未配置时返回空字符串）。
func (c *ContractRuntime) RateLimitGroup(r *http.Request) string {
	route, ok := c.LookupRoute(r)
	if !ok {
		return ""
	}
	return route.Binding.RateLimitGroup
}

// PublicPaths 返回已登记的 PUBLIC 路由路径列表副本（按字典序排序）。
func (c *ContractRuntime) PublicPaths() []string {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.publicPaths))
	for p := range c.publicPaths {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// PublicWhitelistPatterns 返回已登记 PUBLIC 路由对应的鉴权白名单路径模式列表（按字典序排序）。
func (c *ContractRuntime) PublicWhitelistPatterns() []string {
	paths := c.PublicPaths()
	if len(paths) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		pattern := whitelistPatternForPublicPath(p)
		if _, ok := seen[pattern]; ok {
			continue
		}
		seen[pattern] = struct{}{}
		out = append(out, pattern)
	}
	sort.Strings(out)
	return out
}

// RegisterNativePublicPath 将网关原生非 RPC 公开路由登记至契约公开路径集合并同步刷新鉴权白名单。
func (c *ContractRuntime) RegisterNativePublicPath(path string) {
	if c == nil {
		return
	}
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return
	}
	restPath := gateway.RestPath(trimmed)

	c.mu.Lock()
	c.publicPaths[restPath] = struct{}{}
	syncWhitelist := c.svcCtx != nil && c.svcCtx.AuthMiddleware != nil
	c.mu.Unlock()

	if syncWhitelist {
		c.syncAuthMiddlewareWhitelist()
	}
}

// OptionalAuthPaths 返回已登记的支持可选鉴权（带认证头时强制验签、无认证头时放行）的公开路径模式列表（按字典序排序）。
func (c *ContractRuntime) OptionalAuthPaths() []string {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.optionalAuthPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(c.optionalAuthPaths))
	out := make([]string, 0, len(c.optionalAuthPaths))
	for p := range c.optionalAuthPaths {
		pattern := whitelistPatternForPublicPath(p)
		if _, ok := seen[pattern]; ok {
			continue
		}
		seen[pattern] = struct{}{}
		out = append(out, pattern)
	}
	sort.Strings(out)
	return out
}

func (c *ContractRuntime) registerRoute(route contract.HTTPRouteSpec) {
	if c == nil {
		return
	}
	restPath := gateway.RestPath(route.Path)
	method := strings.ToUpper(strings.TrimSpace(route.HTTPMethod))

	c.mu.Lock()
	if strings.Contains(restPath, ":") {
		segs := splitCleanSegments(restPath)
		entries := c.paramRoutes[method]
		replaced := false
		for i := range entries {
			if len(entries[i].segments) == len(segs) && strings.Join(entries[i].segments, "/") == strings.Join(segs, "/") {
				entries[i].route = route
				replaced = true
				break
			}
		}
		if !replaced {
			entries = append(entries, paramRouteEntry{segments: segs, route: route})
			// 字面量段数量更多者优先匹配，确保更具体的路径优先于宽泛参数路径。
			sort.SliceStable(entries, func(i, j int) bool {
				li := literalSegmentCount(entries[i].segments)
				lj := literalSegmentCount(entries[j].segments)
				if li != lj {
					return li > lj
				}
				return entries[i].route.NormalizedPath < entries[j].route.NormalizedPath
			})
			c.paramRoutes[method] = entries
		}
	} else {
		c.staticRoutes[method+" "+restPath] = route
	}

	authSpec := route.EffectiveAuth()
	syncWhitelist := false
	syncOptionalAuth := false
	if authSpec.Access == contract.AccessPublic {
		c.publicPaths[restPath] = struct{}{}
		if c.svcCtx != nil && c.svcCtx.AuthMiddleware != nil {
			syncWhitelist = true
		}
		if authSpec.OptionalAuth {
			c.optionalAuthPaths[restPath] = struct{}{}
			if c.svcCtx != nil && c.svcCtx.AuthMiddleware != nil {
				syncOptionalAuth = true
			}
		}
	}
	c.mu.Unlock()

	if syncWhitelist {
		c.syncAuthMiddlewareWhitelist()
	}
	if syncOptionalAuth {
		c.syncAuthMiddlewareOptionalAuth()
	}
}

func (c *ContractRuntime) syncAuthMiddlewareWhitelist() {
	if c == nil || c.svcCtx == nil || c.svcCtx.AuthMiddleware == nil {
		return
	}
	c.whitelistMu.Lock()
	c.mu.RLock()
	whitelistPatterns := make([]string, 0, len(c.svcCtx.Config.Auth.Whitelist)+len(c.publicPaths))
	whitelistPatterns = append(whitelistPatterns, c.svcCtx.Config.Auth.Whitelist...)
	for p := range c.publicPaths {
		whitelistPatterns = append(whitelistPatterns, whitelistPatternForPublicPath(p))
	}
	c.mu.RUnlock()
	sort.Strings(whitelistPatterns)
	c.svcCtx.AuthMiddleware.UpdateWhitelist(gwmiddleware.BuildGatewayWhitelist(whitelistPatterns))
	c.whitelistMu.Unlock()
}

func (c *ContractRuntime) syncAuthMiddlewareOptionalAuth() {
	if c == nil || c.svcCtx == nil || c.svcCtx.AuthMiddleware == nil {
		return
	}
	patterns := c.OptionalAuthPaths()
	c.whitelistMu.Lock()
	c.svcCtx.AuthMiddleware.UpdateOptionalAuthPaths(patterns)
	c.whitelistMu.Unlock()
}

func (c *ContractRuntime) ensurePermissions(ctx context.Context, exact bool) (context.Context, error) {
	claims := pkgmiddleware.FromClaims(ctx)
	if claims == nil || claims.UserID <= 0 {
		return ctx, xerr.NewCodeError(xerr.Unauthorized, "请先登录")
	}
	if exact {
		if already, _ := ctx.Value(exactPermsLoadedKey{}).(bool); already {
			return ctx, nil
		}
	} else {
		if already, _ := ctx.Value(identityPermsLoadedKey{}).(bool); already {
			return ctx, nil
		}
		if already, _ := ctx.Value(exactPermsLoadedKey{}).(bool); already {
			return ctx, nil
		}
	}
	if c == nil || c.svcCtx == nil || isClientNil(c.svcCtx.SystemClient) {
		return ctx, xerr.NewCodeError(xerr.ServiceUnavailable, "权限服务暂不可用")
	}

	identity, err := c.svcCtx.SystemClient.GetUser(ctx, &systemv1.GetUserRequest{
		UserId:       claims.UserID,
		IdentityOnly: !exact,
	})
	if err != nil {
		code := status.Code(err)
		if code == codes.NotFound || code == codes.PermissionDenied || code == codes.Unauthenticated {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "账号不可用或权限已变更")
		}
		return ctx, xerr.NewCodeError(xerr.ServiceUnavailable, "权限服务暂不可用")
	}

	user := identity.GetUser()
	if user == nil || user.Id != claims.UserID || user.TenantId != claims.TenantID || user.Status != 1 {
		return ctx, xerr.NewCodeError(xerr.Forbidden, "用户身份已失效")
	}

	current := *claims
	current.RoleID = user.RoleId
	current.RoleName = strings.Join(identity.Roles, ",")
	current.DeptID = user.DeptId
	current.Account = user.Account
	current.UserName = user.Name
	ctx = jwt.WithClaims(ctx, &current)

	if exact {
		ctx = pkgmiddleware.WithPermissions(ctx, identity.GetPermissions())
		ctx = context.WithValue(ctx, exactPermsLoadedKey{}, true)
		ctx = context.WithValue(ctx, identityPermsLoadedKey{}, true)
		return ctx, nil
	}

	if !isSuperAdmin(current.RoleName) {
		cacheKey := fmt.Sprintf("%s:%d:%s", current.TenantID, current.UserID, current.RoleID)
		loader := func(loadCtx context.Context) ([]string, error) {
			rpcResp, rpcErr := c.svcCtx.SystemClient.GetUserRoutes(loadCtx, &systemv1.GetUserRoutesRequest{
				UserId:  current.UserID,
				RoleIds: current.RoleID,
			})
			if rpcErr != nil {
				return nil, rpcErr
			}
			if rpcResp == nil || rpcResp.GetButtons() == nil {
				return []string{}, nil
			}
			return rpcResp.GetButtons(), nil
		}
		var perms []string
		var loadErr error
		if c.svcCtx.PermCache != nil {
			perms, loadErr = c.svcCtx.PermCache.GetOrLoad(ctx, cacheKey, 5*time.Minute, loader)
		} else {
			perms, loadErr = loader(ctx)
		}
		if loadErr != nil {
			return ctx, xerr.NewCodeError(xerr.ServiceUnavailable, "权限服务暂不可用")
		}
		ctx = pkgmiddleware.WithPermissions(ctx, perms)
	}
	ctx = context.WithValue(ctx, identityPermsLoadedKey{}, true)
	return ctx, nil
}

func (c *ContractRuntime) verifyTenant(ctx context.Context, access contract.AccessLevel, mode contract.TenantMode) (context.Context, error) {
	switch mode {
	case contract.TenantModeOptional, contract.TenantModeUnspecified:
		return ctx, nil
	case contract.TenantModeCommerceFixed:
		commerceTID := ""
		if c != nil && c.svcCtx != nil {
			commerceTID = strings.TrimSpace(c.svcCtx.Config.CommerceTenantID)
		}
		if commerceTID == "" {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "经营租户不匹配")
		}
		if access == contract.AccessPublic {
			if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != commerceTID && explicit != tenant.DefaultTenantID {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "经营租户不匹配")
			}
			return tenant.WithTenant(ctx, commerceTID), nil
		}
		claims, err := jwt.RequireTenantClaims(ctx)
		if err != nil || claims.TenantID != commerceTID {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "经营租户不匹配")
		}
		return ctx, nil
	case contract.TenantModePlatformOnly:
		if access == contract.AccessPublic {
			if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != tenant.DefaultTenantID {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "仅平台租户允许访问该接口")
			}
			return tenant.WithTenant(ctx, tenant.DefaultTenantID), nil
		}
		claims, err := jwt.RequireTenantClaims(ctx)
		if err != nil || claims.TenantID != tenant.DefaultTenantID {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "仅平台租户允许访问该接口")
		}
		return ctx, nil
	case contract.TenantModeRequired:
		claims := jwt.FromClaims(ctx)
		if claims != nil {
			if _, err := jwt.RequireTenantClaims(ctx); err != nil {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "租户信息不匹配，拒绝跨租户访问")
			}
			return ctx, nil
		}
		if explicit, ok := tenant.ExplicitFromTenant(ctx); !ok || explicit == "" {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "缺少租户标识")
		}
		return ctx, nil
	default:
		return ctx, xerr.NewCodeError(xerr.Forbidden, "未知租户策略")
	}
}

func (c *ContractRuntime) mapError(_ context.Context, profile contract.ErrorProfile, err error) error {
	if err == nil {
		return nil
	}
	var ce *xerr.CodeError
	if errors.As(err, &ce) && ce != nil {
		return err
	}
	switch profile {
	case contract.ErrorProfileCommerce:
		return commerceSafeError(err)
	case contract.ErrorProfilePayment:
		return paymentSafeError(err)
	case contract.ErrorProfileVPNAccount:
		return mapVPNRPCError(err, vpnAccountRPCErrOpts)
	case contract.ErrorProfileVPNManaged:
		return mapVPNRPCError(err, vpnManagedRPCErrOpts)
	case contract.ErrorProfileVPNPanel:
		return mapVPNRPCError(err, vpnPanelRPCErrOpts)
	case contract.ErrorProfileVPNPlan:
		return mapVPNRPCError(err, vpnPlanRPCErrOpts)
	case contract.ErrorProfileVPNSubscription:
		return mapVPNRPCError(err, vpnSubscriptionRPCErrOpts)
	default:
		return err
	}
}

func (c *ContractRuntime) trustedProxyNets() []*net.IPNet {
	if c == nil || c.svcCtx == nil {
		return nil
	}
	current := c.svcCtx.Config.TrustedProxyCIDRs
	c.trustedMu.RLock()
	if slices.Equal(c.trustedRawCIDRs, current) {
		nets := c.trustedNets
		c.trustedMu.RUnlock()
		return nets
	}
	c.trustedMu.RUnlock()

	c.trustedMu.Lock()
	defer c.trustedMu.Unlock()
	if slices.Equal(c.trustedRawCIDRs, current) {
		return c.trustedNets
	}
	c.trustedRawCIDRs = slices.Clone(current)
	c.trustedNets = httputil.ParseTrustedCIDRs(current)
	return c.trustedNets
}

func (c *ContractRuntime) clientIP(r *http.Request) string {
	if r == nil {
		return ""
	}
	if ip, ok := httputil.ClientIPFromContext(r.Context()); ok {
		return ip
	}
	return httputil.ExtractClientIPWithNets(r, c.trustedProxyNets())
}

func unavailableMessageForService(logicalService string) string {
	switch strings.ToLower(strings.TrimSpace(logicalService)) {
	case "commerce":
		return "商城服务暂不可用"
	case "vpn":
		return "VPN 服务暂不可用"
	case "auth":
		return "下游 Auth 认证服务不可用"
	case "system":
		return "下游 System 系统服务不可用"
	case "desk":
		return "下游 Desk 工作台服务不可用"
	case "resource":
		return "下游 Resource 资源服务不可用"
	case "ai":
		return "下游 AI 服务不可用"
	default:
		return "下游服务暂不可用"
	}
}

func whitelistPatternForPublicPath(restPath string) string {
	segs := splitCleanSegments(restPath)
	for i, seg := range segs {
		if strings.HasPrefix(seg, ":") {
			if i == 0 {
				return "/*"
			}
			return "/" + strings.Join(segs[:i], "/") + "/*"
		}
	}
	return restPath
}

func splitCleanSegments(path string) []string {
	trimmed := strings.Trim(path, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

func literalSegmentCount(segs []string) int {
	count := 0
	for _, seg := range segs {
		if !strings.HasPrefix(seg, ":") {
			count++
		}
	}
	return count
}

func matchParamSegments(patternSegs, reqSegs []string) bool {
	if len(patternSegs) != len(reqSegs) {
		return false
	}
	for i, ps := range patternSegs {
		if strings.HasPrefix(ps, ":") {
			if reqSegs[i] == "" {
				return false
			}
			continue
		}
		if ps != reqSegs[i] {
			return false
		}
	}
	return true
}
