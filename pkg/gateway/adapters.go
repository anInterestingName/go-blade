package gateway

import (
	"context"
	"net/http"
	"reflect"
	"strings"

	"github.com/go-blade/pkg/contract"
)

type idempotencyKeyCtxType struct{}

var idempotencyKeyCtxKey = idempotencyKeyCtxType{}

// ErrorMapper 定义将下游 gRPC 或内部错误转换为业务安全错误的领域映射函数。
type ErrorMapper func(ctx context.Context, profile contract.ErrorProfile, err error) error

// RuntimeAdapters 注入网关运行时基础设施回调，实现声明式路由内核与具体网关上下文的解耦。
type RuntimeAdapters struct {
	// RegisterRoute 在路由构建或注册期向网关登记公开白名单及路由级治理元数据。
	RegisterRoute func(route contract.HTTPRouteSpec)
	// EnsurePermissions 确保上下文中已加载用户实时或缓存权限；当 exact 为 true 时要求实时权限。
	EnsurePermissions func(ctx context.Context, exact bool) (context.Context, error)
	// CheckPermissions 可选自定义 RBAC 权限码校验器；为 nil 时使用内核标准校验逻辑。
	CheckPermissions func(ctx context.Context, auth contract.AuthSpec) error
	// VerifyTenant 校验并按需补充请求上下文租户（如 REQUIRED 或 COMMERCE_FIXED）。
	VerifyTenant func(ctx context.Context, access contract.AccessLevel, mode contract.TenantMode) (context.Context, error)
	// ValidateIdempotency 校验或执行幂等治理；为 nil 时按契约内建规则处理 HEADER_KEY。
	ValidateIdempotency func(ctx context.Context, r *http.Request, mode contract.IdempotentMode) (context.Context, error)
	// MapError 按服务 ErrorProfile 将 RPC 错误收敛为安全的对外业务错误。
	MapError ErrorMapper
	// UnavailableMessage 根据 logical_service 返回下游不可用时的友好提示语。
	UnavailableMessage func(logicalService string) string
	// ClientIP 提取经过受信任代理过滤的客户端真实 IP。
	ClientIP func(r *http.Request) string
}

// WithIdempotencyKey 将经契约校验的单值 Idempotency-Key 写入上下文。
func WithIdempotencyKey(ctx context.Context, key string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, idempotencyKeyCtxKey, key)
}

// IdempotencyKeyFromContext 从上下文读取单值 Idempotency-Key；未设置时返回空字符串。
func IdempotencyKeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	key, _ := ctx.Value(idempotencyKeyCtxKey).(string)
	return key
}

// IsClientNil 检查下游 gRPC 客户端或响应对象接口及其底层指针是否为 nil。
func IsClientNil(client any) bool {
	if client == nil {
		return true
	}
	v := reflect.ValueOf(client)
	for v.Kind() == reflect.Ptr || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return true
		}
		if v.Kind() == reflect.Interface {
			v = v.Elem()
			continue
		}
		return false
	}
	return false
}

// RestPath 将契约 HTTP 路径（可能包含 {param} 占位符）规范化为 go-zero 路由支持的 :param 形式。
func RestPath(rawPath string) string {
	if rawPath == "" || rawPath == "/" {
		return rawPath
	}
	parts := strings.Split(rawPath, "/")
	changed := false
	for i, seg := range parts {
		if len(seg) > 2 && strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			parts[i] = ":" + seg[1:len(seg)-1]
			changed = true
		}
	}
	if !changed {
		return rawPath
	}
	return strings.Join(parts, "/")
}

func (a *RuntimeAdapters) registerRoute(route contract.HTTPRouteSpec) {
	if a != nil && a.RegisterRoute != nil {
		a.RegisterRoute(route)
	}
}

func (a *RuntimeAdapters) unavailableMsg(logicalService string) string {
	if a != nil && a.UnavailableMessage != nil {
		if msg := strings.TrimSpace(a.UnavailableMessage(logicalService)); msg != "" {
			return msg
		}
	}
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
