// Package contract 提供基于 Protobuf 扩展选项的契约解析、Fail-Closed 校验与只读注册表。
package contract

import (
	"slices"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// RpcIdentity 表示内网 RPC 入口允许的调用主体身份类型。
type RpcIdentity int

const (
	// RpcIdentityUnspecified 表示未指定调用主体身份。
	RpcIdentityUnspecified RpcIdentity = iota
	// RpcIdentityUser 表示仅允许携带用户委托身份的调用。
	RpcIdentityUser
	// RpcIdentityMachine 表示仅允许纯机器凭据调用。
	RpcIdentityMachine
	// RpcIdentityEither 表示同时允许纯机器调用与用户委托调用。
	RpcIdentityEither
)

// String 返回 RpcIdentity 对应的契约策略字符串（user / machine / either）。
func (r RpcIdentity) String() string {
	switch r {
	case RpcIdentityUser:
		return "user"
	case RpcIdentityMachine:
		return "machine"
	case RpcIdentityEither:
		return "either"
	default:
		return "unspecified"
	}
}

// BackendAuthMode 表示下游服务端契约拦截器的 RBAC 复核模式。
type BackendAuthMode int

const (
	// BackendAuthUnspecified 表示未指定服务端复核模式。
	BackendAuthUnspecified BackendAuthMode = iota
	// BackendAuthRealtimeResolve 表示由服务端实时调用 System.ResolveBusinessAccess 复核权限。
	BackendAuthRealtimeResolve
	// BackendAuthGatewayDelegated 表示信任受保护网关已完成的实时身份与权限校验。
	BackendAuthGatewayDelegated
)

// String 返回 BackendAuthMode 的可读名称。
func (m BackendAuthMode) String() string {
	switch m {
	case BackendAuthRealtimeResolve:
		return "REALTIME_RESOLVE"
	case BackendAuthGatewayDelegated:
		return "GATEWAY_DELEGATED"
	default:
		return "UNSPECIFIED"
	}
}

// JsonNaming 表示网关 HTTP 编解码使用的 JSON 字段命名风格。
type JsonNaming int

const (
	// JsonNamingUnspecified 表示未指定 JSON 命名风格。
	JsonNamingUnspecified JsonNaming = iota
	// JsonNamingSnakeCase 表示使用 proto 下划线蛇形字段名。
	JsonNamingSnakeCase
	// JsonNamingCamelCase 表示使用小驼峰字段名。
	JsonNamingCamelCase
)

// String 返回 JsonNaming 的可读名称。
func (n JsonNaming) String() string {
	switch n {
	case JsonNamingSnakeCase:
		return "SNAKE_CASE"
	case JsonNamingCamelCase:
		return "CAMEL_CASE"
	default:
		return "UNSPECIFIED"
	}
}

// TenantMode 表示请求租户上下文校验策略。
type TenantMode int

const (
	// TenantModeUnspecified 表示未指定租户校验策略。
	TenantModeUnspecified TenantMode = iota
	// TenantModeRequired 表示必须提供合法且一致的租户标识。
	TenantModeRequired
	// TenantModeCommerceFixed 表示强制核验固定经营租户。
	TenantModeCommerceFixed
	// TenantModeOptional 表示允许未携带租户头。
	TenantModeOptional
	// TenantModePlatformOnly 表示仅允许平台默认租户（"000000"）访问。
	TenantModePlatformOnly
)

// String 返回 TenantMode 的可读名称。
func (t TenantMode) String() string {
	switch t {
	case TenantModeRequired:
		return "REQUIRED"
	case TenantModeCommerceFixed:
		return "COMMERCE_FIXED"
	case TenantModeOptional:
		return "OPTIONAL"
	case TenantModePlatformOnly:
		return "PLATFORM_ONLY"
	default:
		return "UNSPECIFIED"
	}
}

// ErrorProfile 表示网关统一错误映射配置。
type ErrorProfile int

const (
	// ErrorProfileUnspecified 表示未指定域错误映射配置。
	ErrorProfileUnspecified ErrorProfile = iota
	// ErrorProfileStandard 表示使用标准错误映射。
	ErrorProfileStandard
	// ErrorProfileCommerce 表示使用商城域错误映射。
	ErrorProfileCommerce
	// ErrorProfilePayment 表示使用支付域错误映射。
	ErrorProfilePayment
	// ErrorProfileVPNAccount 表示使用 VPN 账户域错误映射。
	ErrorProfileVPNAccount
	// ErrorProfileVPNManaged 表示使用 VPN 托管变更域错误映射。
	ErrorProfileVPNManaged
	// ErrorProfileVPNPanel 表示使用 VPN 面板管理域错误映射。
	ErrorProfileVPNPanel
	// ErrorProfileVPNPlan 表示使用 VPN 套餐与渠道域错误映射。
	ErrorProfileVPNPlan
	// ErrorProfileVPNSubscription 表示使用 VPN 订阅域错误映射。
	ErrorProfileVPNSubscription
)

// String 返回 ErrorProfile 的可读名称。
func (e ErrorProfile) String() string {
	switch e {
	case ErrorProfileStandard:
		return "STANDARD"
	case ErrorProfileCommerce:
		return "COMMERCE"
	case ErrorProfilePayment:
		return "PAYMENT"
	case ErrorProfileVPNAccount:
		return "VPN_ACCOUNT"
	case ErrorProfileVPNManaged:
		return "VPN_MANAGED"
	case ErrorProfileVPNPanel:
		return "VPN_PANEL"
	case ErrorProfileVPNPlan:
		return "VPN_PLAN"
	case ErrorProfileVPNSubscription:
		return "VPN_SUBSCRIPTION"
	default:
		return "UNSPECIFIED"
	}
}

// RequestMode 表示网关请求解码模式。
type RequestMode int

const (
	// RequestModeUnspecified 表示未指定请求解码模式。
	RequestModeUnspecified RequestMode = iota
	// RequestModeJSONStrict 表示严格 JSON Token 解码模式。
	RequestModeJSONStrict
	// RequestModeJSON 表示标准严格 JSON 解码模式。
	RequestModeJSON
	// RequestModeQuery 表示 URL 查询参数解析模式。
	RequestModeQuery
	// RequestModeIDList 表示批量标识列表解析模式。
	RequestModeIDList
	// RequestModeCustom 表示交由 custom_handler 自定义解析请求。
	RequestModeCustom
)

// String 返回 RequestMode 的可读名称。
func (r RequestMode) String() string {
	switch r {
	case RequestModeJSONStrict:
		return "JSON_STRICT"
	case RequestModeJSON:
		return "JSON"
	case RequestModeQuery:
		return "QUERY"
	case RequestModeIDList:
		return "ID_LIST"
	case RequestModeCustom:
		return "CUSTOM"
	default:
		return "UNSPECIFIED"
	}
}

// ResponseMode 表示网关响应编码模式。
type ResponseMode int

const (
	// ResponseModeUnspecified 表示未指定响应编码模式。
	ResponseModeUnspecified ResponseMode = iota
	// ResponseModeProtoJSON 表示标准 protojson 编码并包装响应信封。
	ResponseModeProtoJSON
	// ResponseModeVOAdapter 表示经历史 VO 适配器转换后包装响应信封。
	ResponseModeVOAdapter
	// ResponseModeCustom 表示交由 custom_handler 自定义输出响应。
	ResponseModeCustom
)

// String 返回 ResponseMode 的可读名称。
func (r ResponseMode) String() string {
	switch r {
	case ResponseModeProtoJSON:
		return "PROTO_JSON"
	case ResponseModeVOAdapter:
		return "VO_ADAPTER"
	case ResponseModeCustom:
		return "CUSTOM"
	default:
		return "UNSPECIFIED"
	}
}

// IdempotentMode 表示写接口幂等防重放治理模式。
type IdempotentMode int

const (
	// IdempotentModeUnspecified 表示未指定幂等模式。
	IdempotentModeUnspecified IdempotentMode = iota
	// IdempotentDefault 表示走标准网关幂等中间件治理。
	IdempotentDefault
	// IdempotentBypassReplay 表示跳过幂等重放拦截。
	IdempotentBypassReplay
	// IdempotentHeaderKey 表示使用 Idempotency-Key 头做幂等键校验。
	IdempotentHeaderKey
)

// String 返回 IdempotentMode 的可读名称。
func (i IdempotentMode) String() string {
	switch i {
	case IdempotentDefault:
		return "DEFAULT"
	case IdempotentBypassReplay:
		return "BYPASS_REPLAY"
	case IdempotentHeaderKey:
		return "HEADER_KEY"
	default:
		return "UNSPECIFIED"
	}
}

// AccessLevel 表示网关 HTTP 路由的对外访问控制级别。
type AccessLevel int

const (
	// AccessLevelUnspecified 表示未指定访问控制级别。
	AccessLevelUnspecified AccessLevel = iota
	// AccessPublic 表示公开白名单路由，免登录访问。
	AccessPublic
	// AccessAuthenticated 表示需已认证用户态访问。
	AccessAuthenticated
	// AccessPermission 表示需满足指定 RBAC 权限码集合。
	AccessPermission
)

// String 返回 AccessLevel 对应的 OpenAPI/鉴权小写标签（public / authenticated / permission）。
func (a AccessLevel) String() string {
	switch a {
	case AccessPublic:
		return "public"
	case AccessAuthenticated:
		return "authenticated"
	case AccessPermission:
		return "permission"
	default:
		return "unspecified"
	}
}

// PermissionMode 表示多个 RBAC 权限码的组合判定逻辑。
type PermissionMode int

const (
	// PermissionModeUnspecified 表示未指定权限组合逻辑。
	PermissionModeUnspecified PermissionMode = iota
	// PermissionModeAll 表示必须同时满足全部声明的权限码。
	PermissionModeAll
	// PermissionModeAny 表示满足任意一个声明的权限码即可。
	PermissionModeAny
)

// String 返回 PermissionMode 的可读名称。
func (p PermissionMode) String() string {
	switch p {
	case PermissionModeAll:
		return "ALL"
	case PermissionModeAny:
		return "ANY"
	default:
		return "UNSPECIFIED"
	}
}

// HTTPProfileSpec 描述服务级默认 HTTP 治理配置。
type HTTPProfileSpec struct {
	// JsonNaming 服务级默认 JSON 命名风格。
	JsonNaming JsonNaming
	// NoStore 是否默认响应 Cache-Control: no-store。
	NoStore bool
	// OmitAuditPayload 是否默认省略操作审计请求载荷。
	OmitAuditPayload bool
	// MaxBodyBytes 服务级默认最大请求体字节数。
	MaxBodyBytes int64
	// TenantMode 服务级默认租户校验策略。
	TenantMode TenantMode
	// ErrorProfile 服务级默认域错误映射配置。
	ErrorProfile ErrorProfile
}

// ServiceSpec 描述解析并校验通过的 Protobuf Service 契约视图。
type ServiceSpec struct {
	// FullName Protobuf Service 全名（如 commerce.v1.CommercePaymentService）。
	FullName string
	// ShortName Protobuf Service 短名（如 CommercePaymentService）。
	ShortName string
	// Package Protobuf 所属包名（如 commerce.v1）。
	Package string
	// LogicalService 所属逻辑部署服务名（如 commerce）。
	LogicalService string
	// DefaultRPCScope 默认内网 RPC 机器鉴权 scope。
	DefaultRPCScope string
	// DefaultRPCIdentity 默认调用主体身份策略。
	DefaultRPCIdentity RpcIdentity
	// GatewayExposed 是否允许网关按服务通配调用。
	GatewayExposed bool
	// BackendAuthMode 服务级默认服务端 RBAC 复核模式。
	BackendAuthMode BackendAuthMode
	// DefaultHTTPProfile 服务级默认 HTTP 治理配置。
	DefaultHTTPProfile HTTPProfileSpec
	// Methods 隶属该服务的有序方法契约切片。
	Methods []MethodSpec
	// Descriptor 原始 Protobuf 服务描述符。
	Descriptor protoreflect.ServiceDescriptor
}

// HTTPBindingSpec 描述单条 HTTP 路由绑定生效后的治理配置。
type HTTPBindingSpec struct {
	// Method HTTP 请求方法（GET / POST / PUT / DELETE）。
	Method string
	// Path 声明的 HTTP 路径。
	Path string
	// NormalizedPath 将 :param 规范化为 {param} 后的 OpenAPI 路径。
	NormalizedPath string
	// RequestMode 生效的请求解码模式。
	RequestMode RequestMode
	// ResponseMode 生效的响应编码模式。
	ResponseMode ResponseMode
	// CustomHandler 是否走非标准协议逃生舱。
	CustomHandler bool
	// JsonNaming 生效的 JSON 字段命名风格。
	JsonNaming JsonNaming
	// NoStore 是否输出 Cache-Control: no-store。
	NoStore bool
	// OmitAuditPayload 是否在操作审计中省略请求载荷。
	OmitAuditPayload bool
	// MaxBodyBytes 生效的最大请求体字节数。
	MaxBodyBytes int64
	// IdempotentMode 生效的幂等防重放模式。
	IdempotentMode IdempotentMode
	// AuditObjectField 审计对象 ID 输入字段名或路径。
	AuditObjectField string
	// AuditTargetField 审计目标标识输入字段名或路径。
	AuditTargetField string
	// RateLimitGroup 可选独立限流分组名。
	RateLimitGroup string
	// SkipAudit 是否在网关跳过操作审计中间件。
	SkipAudit bool
	// SkipErrorLog 是否在网关跳过异常日志采集中间件。
	SkipErrorLog bool
	// ErrorProfile 生效的域错误映射配置。
	ErrorProfile ErrorProfile
	// BeforeInvokeHook 是否要求网关代码生成器为该方法生成 BeforeInvoke 前置钩子。
	BeforeInvokeHook bool
	// Auth 该绑定生效的对外访问控制与租户策略（继承或覆写方法级 AuthPolicy）。
	Auth AuthSpec
}

// HTTPSpec 描述 RPC 方法的主 HTTP 绑定及附加绑定集合。
type HTTPSpec struct {
	// Method 主 HTTP 请求方法。
	Method string
	// Path 主 HTTP 声明路径。
	Path string
	// NormalizedPath 将 :param 规范化为 {param} 后的主路径。
	NormalizedPath string
	// AdditionalBindings 附加 HTTP 绑定集合。
	AdditionalBindings []HTTPBindingSpec
	// RequestMode 生效的请求解码模式。
	RequestMode RequestMode
	// ResponseMode 生效的响应编码模式。
	ResponseMode ResponseMode
	// CustomHandler 是否走非标准协议逃生舱。
	CustomHandler bool
	// JsonNaming 生效的 JSON 字段命名风格。
	JsonNaming JsonNaming
	// NoStore 是否输出 Cache-Control: no-store。
	NoStore bool
	// OmitAuditPayload 是否在操作审计中省略请求载荷。
	OmitAuditPayload bool
	// MaxBodyBytes 生效的最大请求体字节数。
	MaxBodyBytes int64
	// IdempotentMode 生效的幂等防重放模式。
	IdempotentMode IdempotentMode
	// AuditObjectField 审计对象 ID 输入字段名或路径。
	AuditObjectField string
	// AuditTargetField 审计目标标识输入字段名或路径。
	AuditTargetField string
	// RateLimitGroup 可选独立限流分组名。
	RateLimitGroup string
	// SkipAudit 是否在网关跳过操作审计中间件。
	SkipAudit bool
	// SkipErrorLog 是否在网关跳过异常日志采集中间件。
	SkipErrorLog bool
	// ErrorProfile 生效的域错误映射配置。
	ErrorProfile ErrorProfile
	// BeforeInvokeHook 是否要求网关代码生成器为该方法生成 BeforeInvoke 前置钩子。
	BeforeInvokeHook bool
	// PrimaryAuth 主 HTTP 绑定生效的访问控制与租户策略。
	PrimaryAuth AuthSpec
}

// AuthSpec 描述 RPC 方法生效后的访问认证与服务端分级复核策略。
type AuthSpec struct {
	// Access 网关对外访问认证级别。
	Access AccessLevel
	// Permissions 当 Access 为 AccessPermission 时的 RBAC 权限码列表。
	Permissions []string
	// PermissionMode 多权限码组合判定模式。
	PermissionMode PermissionMode
	// ExactPermission 是否强制网关执行实时精确权限校验。
	ExactPermission bool
	// BackendAuthMode 生效的服务端 RBAC 复核模式。
	BackendAuthMode BackendAuthMode
	// TenantMode 生效的租户校验策略。
	TenantMode TenantMode
	// TargetUserField 用于提取目标用户 ID 的输入字段名或路径。
	TargetUserField string
	// OptionalAuth 是否在 PUBLIC 路由上启用可选鉴权（携带令牌头时强制校验，未携带时匿名放行）。
	OptionalAuth bool
}

// RPCSpec 描述 RPC 方法生效后的内网机器策略与调用弹性配置。
type RPCSpec struct {
	// Identity 生效的调用主体身份策略。
	Identity RpcIdentity
	// Callers 允许横向调用的内部非网关服务名列表。
	Callers []string
	// Scope 生效的内网 RPC 机器鉴权 scope。
	Scope string
	// Retryable 是否允许客户端自动重试。
	Retryable bool
	// TimeoutMs 调用超时毫秒数（0 表示使用网关默认超时）。
	TimeoutMs int32
}

// FieldSpec 描述 Message 字段的契约注解与结构化元数据。
type FieldSpec struct {
	// Name Protobuf 原始蛇形字段名。
	Name string
	// JSONName Protobuf 默认小驼峰 JSON 字段名。
	JSONName string
	// Required 是否在严格校验与 OpenAPI 中强制必填。
	Required bool
	// Mask 生效的字段脱敏规则名。
	Mask string
	// WriteOnly 是否为禁止出现在响应中的写入专用字段。
	WriteOnly bool
	// ServerInjected 是否为禁止客户端提交的服务端注入字段。
	ServerInjected bool
	// IDString 是否为十进制雪花 ID 字符串字段。
	IDString bool
	// JSONNameOverride 可选单字段 JSON 名称兼容覆写。
	JSONNameOverride string
	// QueryAliases 可选查询或路径参数兼容别名列表。
	QueryAliases []string
	// Descriptor 原始 Protobuf 字段描述符。
	Descriptor protoreflect.FieldDescriptor
}

// MethodSpec 描述解析并校验通过的 RPC 方法完整契约视图。
type MethodSpec struct {
	// Name RPC 短方法名。
	Name string
	// FullMethod gRPC 完整方法路径（/<pkg>.<Service>/<Method>）。
	FullMethod string
	// ServiceFullName 所属 Protobuf Service 全名。
	ServiceFullName string
	// ServiceShortName 所属 Protobuf Service 短名。
	ServiceShortName string
	// LogicalService 所属逻辑部署服务名。
	LogicalService string
	// HasHTTP 是否声明了 HTTP 路由映射。
	HasHTTP bool
	// HTTP 主 HTTP 路由与治理配置。
	HTTP HTTPSpec
	// Auth 对外访问与服务端分级复核策略。
	Auth AuthSpec
	// RPC 内网机器策略与弹性配置。
	RPC RPCSpec
	// Input 请求消息描述符。
	Input protoreflect.MessageDescriptor
	// Output 响应消息描述符。
	Output protoreflect.MessageDescriptor
	// InputFields 请求消息顶层字段契约切片。
	InputFields []FieldSpec
	// OutputFields 响应消息顶层字段契约切片。
	OutputFields []FieldSpec
	// Descriptor 原始 Protobuf 方法描述符。
	Descriptor protoreflect.MethodDescriptor
}

// HTTPRouteSpec 描述注册表中展开后的单条 HTTP 路由索引项。
type HTTPRouteSpec struct {
	// HTTPMethod HTTP 请求方法。
	HTTPMethod string
	// Path 声明的 HTTP 路径。
	Path string
	// NormalizedPath 将 :param 规范化为 {param} 后的 OpenAPI 路径。
	NormalizedPath string
	// IsAdditionalBinding 是否来源于 additional_bindings。
	IsAdditionalBinding bool
	// BindingIndex 当来源于 additional_bindings 时的下标，主绑定为 -1。
	BindingIndex int
	// Binding 该路由生效的 HTTP 绑定配置。
	Binding HTTPBindingSpec
	// FullMethod 关联的 gRPC 完整方法路径。
	FullMethod string
	// Method 关联的方法契约副本。
	Method *MethodSpec
}

// EffectiveAuth 返回当前 HTTP 路由绑定生效的访问认证与租户策略（优先返回绑定级解析结果，回退方法级 Auth）。
func (r HTTPRouteSpec) EffectiveAuth() AuthSpec {
	if r.Binding.Auth.Access != AccessLevelUnspecified ||
		r.Binding.Auth.TenantMode != TenantModeUnspecified ||
		r.Binding.Auth.BackendAuthMode != BackendAuthUnspecified ||
		len(r.Binding.Auth.Permissions) > 0 ||
		r.Binding.Auth.OptionalAuth {
		return cloneAuthSpec(r.Binding.Auth)
	}
	if r.Method != nil {
		return cloneAuthSpec(r.Method.Auth)
	}
	return AuthSpec{}
}

func cloneAuthSpec(src AuthSpec) AuthSpec {
	out := src
	out.Permissions = slices.Clone(src.Permissions)
	return out
}

func cloneHTTPBindingSpec(src HTTPBindingSpec) HTTPBindingSpec {
	out := src
	out.Auth = cloneAuthSpec(src.Auth)
	return out
}

func cloneServiceSpec(src ServiceSpec) ServiceSpec {
	out := src
	if src.Methods != nil {
		out.Methods = make([]MethodSpec, len(src.Methods))
		for i := range src.Methods {
			out.Methods[i] = cloneMethodSpec(src.Methods[i])
		}
	}
	return out
}

func cloneMethodSpec(src MethodSpec) MethodSpec {
	out := src
	if src.HTTP.AdditionalBindings != nil {
		out.HTTP.AdditionalBindings = make([]HTTPBindingSpec, len(src.HTTP.AdditionalBindings))
		for i, ab := range src.HTTP.AdditionalBindings {
			out.HTTP.AdditionalBindings[i] = cloneHTTPBindingSpec(ab)
		}
	}
	out.HTTP.PrimaryAuth = cloneAuthSpec(src.HTTP.PrimaryAuth)
	out.Auth = cloneAuthSpec(src.Auth)
	out.RPC.Callers = slices.Clone(src.RPC.Callers)
	out.InputFields = cloneFieldSpecs(src.InputFields)
	out.OutputFields = cloneFieldSpecs(src.OutputFields)
	return out
}

func cloneFieldSpecs(src []FieldSpec) []FieldSpec {
	if src == nil {
		return nil
	}
	out := slices.Clone(src)
	for i := range out {
		out[i].QueryAliases = slices.Clone(src[i].QueryAliases)
	}
	return out
}
