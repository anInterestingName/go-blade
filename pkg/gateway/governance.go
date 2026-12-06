package gateway

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/zeromicro/go-zero/rest"
)

// WrapCustomHandler 为标注 custom_handler=true 的逃生舱处理器套用外层契约治理管道（白名单登记、no-store、审计载荷省略、请求体上限、幂等校验、认证与 RBAC、租户校验）。
// 若 handler 为 nil 或路由契约缺少方法元信息，将立即 panic（Fail-Fast）。
func WrapCustomHandler(route contract.HTTPRouteSpec, adapters *RuntimeAdapters, handler http.HandlerFunc) http.HandlerFunc {
	wrapped, err := WrapCustomHandlerE(route, adapters, handler)
	if err != nil {
		panic(err.Error())
	}
	return wrapped
}

// WrapCustomHandlerE 为标注 custom_handler=true 的逃生舱处理器套用外层契约治理管道，并在装配不合法时返回明确错误。
func WrapCustomHandlerE(route contract.HTTPRouteSpec, adapters *RuntimeAdapters, handler http.HandlerFunc) (http.HandlerFunc, error) {
	if handler == nil {
		return nil, errors.New("gateway: custom handler cannot be nil")
	}
	if route.Method == nil {
		return nil, errors.New("gateway: custom handler route requires non-nil Method metadata")
	}
	adapters.registerRoute(route)
	return func(w http.ResponseWriter, r *http.Request) {
		nextReq, ok := applyGovernance(w, r, route, adapters)
		if !ok {
			return
		}
		handler(w, nextReq)
	}, nil
}

// CustomRestRoute 为 custom_handler=true 路由生成带外层契约治理的 go-zero rest.Route 与 RouteOption 列表。
func CustomRestRoute(route contract.HTTPRouteSpec, adapters *RuntimeAdapters, handler http.HandlerFunc) (rest.Route, []rest.RouteOption) {
	return rest.Route{
		Method:  route.HTTPMethod,
		Path:    RestPath(route.Path),
		Handler: WrapCustomHandler(route, adapters, handler),
	}, RouteOptions(route)
}

// RouteOptions 根据 HTTP 路由契约生成 go-zero 路由级选项（如 WithMaxBytes 与 WithTimeout）。
func RouteOptions(route contract.HTTPRouteSpec) []rest.RouteOption {
	var opts []rest.RouteOption
	if route.Binding.MaxBodyBytes > 0 {
		opts = append(opts, rest.WithMaxBytes(route.Binding.MaxBodyBytes))
	}
	if route.Method != nil && route.Method.RPC.TimeoutMs > 0 {
		d := time.Duration(route.Method.RPC.TimeoutMs) * time.Millisecond
		// 给 HTTP 写超时预留缓冲窗口，避免先于 Stage 3 RPC 超时拦截而丢失统一 JSON 响应。
		opts = append(opts, rest.WithTimeout(d+5*time.Second))
	}
	return opts
}

func applyGovernance(w http.ResponseWriter, r *http.Request, route contract.HTTPRouteSpec, adapters *RuntimeAdapters) (*http.Request, bool) {
	ctx := r.Context()

	// 1. Cache-Control: no-store
	if route.Binding.NoStore {
		w.Header().Set("Cache-Control", "no-store")
	}

	// 2. 审计请求载荷省略：仅在上下文尚未标记时写入，避免覆盖外层 AuditMiddleware 持有的 *operationMetadata 指针。
	if route.Binding.OmitAuditPayload && !auditlog.PayloadOmitted(ctx) {
		ctx = auditlog.WithPayloadOmitted(ctx)
		r = r.WithContext(ctx)
	}

	// 3. 请求体大小限制
	if route.Binding.MaxBodyBytes > 0 && r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, route.Binding.MaxBodyBytes)
	}

	// 4. 幂等防重放治理
	switch route.Binding.IdempotentMode {
	case contract.IdempotentBypassReplay:
		// 跳过网关统一防重放拦截，交由下游业务按幂等键处理或重放。
	case contract.IdempotentHeaderKey:
		keys := r.Header.Values(pkgmiddleware.HeaderIdempotencyKey)
		if len(keys) > 1 {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "幂等请求头重复"))
			return nil, false
		}
		if len(r.Header.Values(pkgmiddleware.HeaderBladeIdempotentToken)) > 0 {
			response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "不支持的幂等请求头"))
			return nil, false
		}
		if len(keys) == 1 {
			trimmed := strings.TrimSpace(keys[0])
			if trimmed == "" {
				response.ResultResponse(ctx, w, nil, xerr.NewCodeError(xerr.RequestParamError, "幂等请求头不能为空"))
				return nil, false
			}
			ctx = WithIdempotencyKey(ctx, trimmed)
			r = r.WithContext(ctx)
		}
	default:
		if adapters != nil && adapters.ValidateIdempotency != nil {
			nextCtx, err := adapters.ValidateIdempotency(ctx, r, route.Binding.IdempotentMode)
			if err != nil {
				writeGovernanceError(ctx, w, err)
				return nil, false
			}
			if nextCtx != nil {
				ctx = nextCtx
				r = r.WithContext(ctx)
			}
		}
	}

	// 5. 认证与 RBAC 权限校验
	if route.Method == nil {
		response.FailJsonWithStatus(ctx, w, http.StatusInternalServerError, xerr.ServerCommonError, "路由契约配置缺失")
		return nil, false
	}

	authSpec := route.EffectiveAuth()
	if authSpec.Access != contract.AccessPublic {
		claims := pkgmiddleware.FromClaims(ctx)
		if claims == nil || claims.UserID <= 0 {
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, xerr.Unauthorized, "请先登录")
			return nil, false
		}

		if adapters != nil && adapters.EnsurePermissions != nil {
			nextCtx, err := adapters.EnsurePermissions(ctx, authSpec.ExactPermission)
			if err != nil {
				writeGovernanceError(ctx, w, err)
				return nil, false
			}
			if nextCtx != nil {
				ctx = nextCtx
				r = r.WithContext(ctx)
			}
		}

		if authSpec.Access == contract.AccessPermission {
			if adapters != nil && adapters.CheckPermissions != nil {
				if err := adapters.CheckPermissions(ctx, authSpec); err != nil {
					writeForbiddenError(ctx, w, err)
					return nil, false
				}
			} else if !checkContractPermissions(ctx, authSpec) {
				response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, "权限不足，拒绝访问")
				return nil, false
			}
		}
	}

	// 6. 租户上下文一致性校验
	if adapters != nil && adapters.VerifyTenant != nil {
		nextCtx, err := adapters.VerifyTenant(ctx, authSpec.Access, authSpec.TenantMode)
		if err != nil {
			writeGovernanceError(ctx, w, err)
			return nil, false
		}
		if nextCtx != nil {
			ctx = nextCtx
			r = r.WithContext(ctx)
		}
	} else {
		nextCtx, err := defaultVerifyTenant(ctx, r, authSpec.Access, authSpec.TenantMode)
		if err != nil {
			writeGovernanceError(ctx, w, err)
			return nil, false
		}
		if nextCtx != nil {
			ctx = nextCtx
			r = r.WithContext(ctx)
		}
	}

	return r, true
}

func checkContractPermissions(ctx context.Context, auth contract.AuthSpec) bool {
	claims := pkgmiddleware.FromClaims(ctx)
	if claims == nil {
		return false
	}

	userPerms := pkgmiddleware.FromPermissions(ctx)

	// 当 exact_permission=false 时沿用标准超级管理员与全局通配符豁免；
	// 当 exact_permission=true 时严禁任何超管或通配符绕过，必须精确匹配声明的权限码。
	if !auth.ExactPermission {
		if jwt.IsSuperAdminRole(claims.RoleName) || jwt.HasGlobalWildcardPermission(userPerms) {
			return true
		}
		if auth.PermissionMode == contract.PermissionModeAny {
			return jwt.HasAnyPermission(userPerms, auth.Permissions...)
		}
		return jwt.HasPermission(userPerms, auth.Permissions...)
	}

	return jwt.HasExactPermission(userPerms, auth.PermissionMode != contract.PermissionModeAny, auth.Permissions...)
}

func defaultVerifyTenant(ctx context.Context, r *http.Request, access contract.AccessLevel, mode contract.TenantMode) (context.Context, error) {
	claims := pkgmiddleware.FromClaims(ctx)
	hdrTenant := ""
	if r != nil {
		hdrTenant = strings.TrimSpace(r.Header.Get(tenant.HeaderTenantID))
	}

	switch mode {
	case contract.TenantModeOptional, contract.TenantModeUnspecified:
		return ctx, nil
	case contract.TenantModeRequired:
		if claims != nil {
			if strings.TrimSpace(claims.TenantID) == "" {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "用户租户身份无效")
			}
			if hdrTenant != "" && hdrTenant != claims.TenantID {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "租户信息不匹配，拒绝跨租户访问")
			}
			if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != claims.TenantID {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "租户信息不匹配，拒绝跨租户访问")
			}
			return tenant.WithTenant(ctx, claims.TenantID), nil
		}
		// PUBLIC 路由下的 REQUIRED 模式需显式提供非空租户上下文或请求头。
		if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != "" {
			if hdrTenant != "" && hdrTenant != explicit {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "租户信息不匹配")
			}
			return ctx, nil
		}
		if hdrTenant != "" {
			return tenant.WithTenant(ctx, hdrTenant), nil
		}
		return ctx, xerr.NewCodeError(xerr.Forbidden, "缺少租户标识")
	case contract.TenantModeCommerceFixed:
		if access == contract.AccessPublic {
			return ctx, nil
		}
		if claims == nil || strings.TrimSpace(claims.TenantID) == "" {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "经营租户不匹配")
		}
		if hdrTenant != "" && hdrTenant != claims.TenantID {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "经营租户不匹配")
		}
		if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != claims.TenantID {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "经营租户不匹配")
		}
		return tenant.WithTenant(ctx, claims.TenantID), nil
	case contract.TenantModePlatformOnly:
		if access == contract.AccessPublic {
			if hdrTenant != "" && hdrTenant != tenant.DefaultTenantID {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "仅平台租户允许访问该接口")
			}
			if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != tenant.DefaultTenantID {
				return ctx, xerr.NewCodeError(xerr.Forbidden, "仅平台租户允许访问该接口")
			}
			return tenant.WithTenant(ctx, tenant.DefaultTenantID), nil
		}
		if claims == nil || strings.TrimSpace(claims.TenantID) != tenant.DefaultTenantID {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "仅平台租户允许访问该接口")
		}
		if hdrTenant != "" && hdrTenant != tenant.DefaultTenantID {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "仅平台租户允许访问该接口")
		}
		if explicit, ok := tenant.ExplicitFromTenant(ctx); ok && explicit != tenant.DefaultTenantID {
			return ctx, xerr.NewCodeError(xerr.Forbidden, "仅平台租户允许访问该接口")
		}
		return tenant.WithTenant(ctx, tenant.DefaultTenantID), nil
	default:
		return ctx, xerr.NewCodeError(xerr.Forbidden, "未知租户策略")
	}
}

func writeGovernanceError(ctx context.Context, w http.ResponseWriter, err error) {
	var ce *xerr.CodeError
	if errors.As(err, &ce) && ce != nil {
		switch ce.GetCode() {
		case xerr.Unauthorized, xerr.TokenExpired, xerr.TokenInvalid:
			response.FailJsonWithStatus(ctx, w, http.StatusUnauthorized, ce.GetCode(), ce.GetMsg())
			return
		case xerr.Forbidden:
			response.FailJsonWithStatus(ctx, w, http.StatusForbidden, ce.GetCode(), ce.GetMsg())
			return
		case xerr.ServiceUnavailable:
			response.FailJsonWithStatus(ctx, w, http.StatusServiceUnavailable, ce.GetCode(), ce.GetMsg())
			return
		}
	}
	response.ResultResponse(ctx, w, nil, err)
}

func writeForbiddenError(ctx context.Context, w http.ResponseWriter, err error) {
	var ce *xerr.CodeError
	if errors.As(err, &ce) && ce != nil {
		response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, ce.GetMsg())
		return
	}
	response.FailJsonWithStatus(ctx, w, http.StatusForbidden, xerr.Forbidden, "权限不足，拒绝访问")
}
