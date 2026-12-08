// Package config 定义微服务统一网关的配置模型。
package config

import (
	"errors"
	"strings"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/oss"
	"github.com/go-blade/pkg/ratelimit"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
)

// Config 定义网关的核心配置项。
type Config struct {
	pkgconfig.BaseServiceConfig
	// CommerceTenantID 是商城唯一经营租户；配置商城上游时必填。
	CommerceTenantID string `json:"commerceTenantID,optional"`
	// CORSAllowedOrigins 是精确来源白名单，禁止通配符和任意来源凭据回显。
	CORSAllowedOrigins []string `json:",optional"`
	// BrowserSession 控制面向浏览器的受保护 Cookie 会话入口。
	BrowserSession BrowserSessionConfig `json:",optional"`
	// TrustedProxyCIDRs 限定可提供X-Forwarded-For的代理网段，缺省只使用连接对端IP。
	TrustedProxyCIDRs []string `json:"trustedProxyCIDRs,optional"`
	// Redis 分布式缓存、限流、Token 黑名单与 Redis Streams 消息队列连接配置（可选）
	Redis pkgredis.Config `json:"redis,optional"`
	// Auth JWT 鉴权配置
	Auth AuthConfig `json:"auth"`
	// Upstreams 下游服务 gRPC 连接配置列表
	Upstreams UpstreamConfig `json:"upstreams,optional"`
	// RateLimit 网关限流配置（可选）
	RateLimit ratelimit.Config `json:"rateLimit,optional"`
	// OSS 对象存储配置（可选）
	OSS oss.Config `json:"oss,optional"`
	// MQ 消息队列配置；Enabled=false 时关闭跨进程事件、权限缓存和实时通知。
	MQ mq.Config `json:"mq,optional"`
	// SSEEnabled 控制实时公告能力；缺省随 MQ 启用，false 时只提供公告列表。
	SSEEnabled *bool `json:"sseEnabled,optional"`
	// PublicEndpoints 控制网关业务 HTTP 端口上 /metrics、/openapi.yaml 与 /ping 的按环境分级暴露策略。
	PublicEndpoints PublicEndpointsConfig `json:"publicEndpoints,optional"`
}

// PublicEndpointsConfig 控制网关业务 HTTP 端口上基础设施及契约文档端点的暴露开关。
// 当字段为 nil 时，生产环境默认关闭（false），非生产环境默认开启（true）。
type PublicEndpointsConfig struct {
	// ExposeMetrics 控制业务 HTTP 端口是否注册并暴露 /metrics。
	ExposeMetrics *bool `json:"exposeMetrics,optional"`
	// ExposeOpenAPI 控制业务 HTTP 端口是否注册并暴露 /openapi.yaml。
	ExposeOpenAPI *bool `json:"exposeOpenAPI,optional"`
	// ExposePing 控制业务 HTTP 端口是否注册并暴露 /ping。
	ExposePing *bool `json:"exposePing,optional"`
}

// IsProdEnvironment 判断当前网关是否运行在生产环境。
// 仅在配置了 Nacos 且有效环境为 prod、显式声明 Nacos.Profile=prod，或 Mode 为 pro/prod 时返回 true；
// 对内存零值 Config{} 返回 false，保证本地单元测试与开发态兼容。
func (c Config) IsProdEnvironment() bool {
	if len(c.Nacos.ServerConfigs) > 0 && c.Nacos.EffectiveProfile() == pkgconfig.ProfileProd {
		return true
	}
	if strings.EqualFold(strings.TrimSpace(c.Nacos.Profile), pkgconfig.ProfileProd) {
		return true
	}
	mode := strings.TrimSpace(c.Mode)
	return strings.EqualFold(mode, "pro") || strings.EqualFold(mode, pkgconfig.ProfileProd)
}

func (c Config) shouldExposeEndpoint(flag *bool) bool {
	if flag != nil {
		return *flag
	}
	return !c.IsProdEnvironment()
}

// ShouldExposeMetrics 报告网关业务 HTTP 端口是否应暴露 /metrics。
func (c Config) ShouldExposeMetrics() bool {
	return c.shouldExposeEndpoint(c.PublicEndpoints.ExposeMetrics)
}

// ShouldExposeOpenAPI 报告网关业务 HTTP 端口是否应暴露 /openapi.yaml。
func (c Config) ShouldExposeOpenAPI() bool {
	return c.shouldExposeEndpoint(c.PublicEndpoints.ExposeOpenAPI)
}

// ShouldExposePing 报告网关业务 HTTP 端口是否应暴露 /ping。
func (c Config) ShouldExposePing() bool {
	return c.shouldExposeEndpoint(c.PublicEndpoints.ExposePing)
}

// DisabledBuiltinEndpoints 返回当前配置下已关闭的内置基础设施端点路径集合。
func (c Config) DisabledBuiltinEndpoints() []string {
	var disabled []string
	if !c.ShouldExposeMetrics() {
		disabled = append(disabled, "/metrics")
	}
	if !c.ShouldExposeOpenAPI() {
		disabled = append(disabled, "/openapi.yaml")
	}
	if !c.ShouldExposePing() {
		disabled = append(disabled, "/ping")
	}
	return disabled
}

// BrowserSessionConfig 约束 Cookie 安全策略；生产必须使用 HTTPS 来源。
type BrowserSessionConfig struct {
	// Enabled 显式开放浏览器会话，Auth 也必须独立启用。
	Enabled bool `json:",optional"`
	// Development 仅允许本机回环 HTTP 调试，不能用于生产来源。
	Development bool `json:",optional"`
	// CSRFSecret 是所有网关共享的至少 32 字节随机密钥。
	CSRFSecret string `json:",optional"`
}

// ValidateBrowserSession 校验浏览器会话安全配置；非 dev Nacos 环境禁止启用 Development 回环模式，
// 且非开发模式启用时要求注入至少 32 字节的 BLADE_CSRF_SECRET，防止静默降级。
func (c Config) ValidateBrowserSession() error {
	if !c.BrowserSession.Enabled {
		return nil
	}
	if len(c.Nacos.ServerConfigs) > 0 && !c.Nacos.IsDevProfile() && c.BrowserSession.Development {
		return errors.New("非 dev 环境禁止启用 BrowserSession.Development 回环调试模式")
	}
	if !c.BrowserSession.Development && len(c.BrowserSession.CSRFSecret) < 32 {
		return errors.New("生产模式启用 BrowserSession 必须提供至少 32 字节的独立随机 BLADE_CSRF_SECRET")
	}
	return nil
}

// Validate 校验网关日志与安全配置（供 pkgconfig.LoadService 自动执行）。
func (c Config) Validate() error {
	if err := c.Logging.Validate(); err != nil {
		return err
	}
	return c.ValidateBrowserSession()
}

// AuthConfig 包含 JWT 校验密钥、JWKS 远程公钥端点与鉴权白名单配置。
type AuthConfig struct {
	// AccessSecret JWT 校验签名私钥（对称 HMAC 验签）
	AccessSecret string `json:"accessSecret"`
	// JWKSURL Ory Hydra 等 OIDC 提供方的 JWKS 公钥集合 URL（如 http://localhost:4444/.well-known/jwks.json，可选）
	JWKSURL string `json:"jwksUrl,optional"`
	// JWKSIssuer 是 OIDC 发行者精确地址，启用 JWKS 时必填。
	JWKSIssuer string `json:"jwksIssuer,optional"`
	// JWKSAudience 是允许访问本 API 的令牌受众，不能使用 SPA client_id 代替。
	JWKSAudience string `json:"jwksAudience,optional"`
	// Whitelist 鉴权白名单路由列表（支持前缀匹配）
	Whitelist []string `json:"whitelist,optional"`
}

// UpstreamConfig 记录各下游微服务的 gRPC 寻址目标。
type UpstreamConfig struct {
	// VPN 是 VPN 上游，Nacos 模式通过 Enabled 开启。
	VPN pkgrpc.ClientConfig `json:"vpn,optional"`

	// Commerce 是积分商城的内部RPC上游。
	Commerce pkgrpc.ClientConfig `json:"commerce,optional"`
	// Auth 配置认证服务的 RPC 调用策略。
	Auth pkgrpc.ClientConfig `json:"auth,optional"`
	// System system 系统微服务的 gRPC 目标地址
	System pkgrpc.ClientConfig `json:"system,optional"`

	// Desk desk 协同工作台微服务的 gRPC 目标地址
	Desk pkgrpc.ClientConfig `json:"desk,optional"`
	// Resource resource 资源与附件管理微服务的 gRPC 目标地址
	Resource pkgrpc.ClientConfig `json:"resource,optional"`
	// AI ai 提示词管理与渲染微服务的 gRPC 目标地址
	AI pkgrpc.ClientConfig `json:"ai,optional"`
}

// ConfigureNacosUpstreams 按逻辑名解析必需服务和显式启用的可选服务。
func (c *Config) ConfigureNacosUpstreams() {
	c.Upstreams.Auth = c.Upstreams.Auth.ForService("auth")
	c.Upstreams.System = c.Upstreams.System.ForService("system")
	for name, upstream := range map[string]*pkgrpc.ClientConfig{
		"desk": &c.Upstreams.Desk, "resource": &c.Upstreams.Resource, "ai": &c.Upstreams.AI,
		"commerce": &c.Upstreams.Commerce, "vpn": &c.Upstreams.VPN,
	} {
		resolved := upstream.ForService(name)
		// 旧 dev-go 已发布的约定 Target 仍能开启功能，显式开关优先。
		enabled := upstream.Target == resolved.Target
		if upstream.Enabled != nil {
			enabled = *upstream.Enabled
		}
		if !enabled {
			resolved.Target = ""
		}
		*upstream = resolved
	}
}
