// Package config 定义认证微服务的配置结构。
package config

import (
	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	pkgredis "github.com/go-blade/pkg/redis"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/services/auth/internal/mail"
	"github.com/zeromicro/go-zero/rest"
)

// Config 包含 auth 微服务的所有配置项。
type Config struct {
	rest.RestConf
	RpcServer pkgrpc.ServerConfig   `json:"rpcServer,optional"`
	Nacos     pkgconfig.NacosConfig `json:"nacos,optional"`
	Auth      AuthConfig
	Redis     pkgredis.Config
	DB        database.Config
	// Email 定义默认关闭的邮箱登录与SMTP配置。
	Email mail.Config `json:"email,optional"`
	// Upstreams 定义实时身份和权限复核的服务连接。
	Upstreams struct {
		System pkgrpc.ClientConfig `json:"system,optional"`
	} `json:"upstreams,optional"`
}

// AuthConfig 包含 JWT 签发、鉴权与防暴力破解登录锁定相关配置。
type AuthConfig struct {
	// LegacyUserIdentity 临时启用迁移前的账号与图形码登录规则。
	LegacyUserIdentity bool `json:",optional"`
	// BrowserSessionEnabled 显式启用本地浏览器会话，依赖已迁移的共享数据库。
	BrowserSessionEnabled bool `json:",optional"`
	// BrowserSessionPolicyVersion 单调递增的认证策略修订；提升后旧会话不能刷新。
	BrowserSessionPolicyVersion int64 `json:",optional"`
	// PasswordEmailRequired 启用密码与邮箱码联合认证，配置失效时拒绝降级。
	PasswordEmailRequired bool `json:",optional"`
	AccessSecret          string
	AccessExpire          int64
	RefreshExpire         int64
	Issuer                string
	HydraAdminURL         string `json:",optional"`
	MaxLoginAttempts      int    `json:"maxLoginAttempts,optional"`
	LoginLockDuration     int64  `json:"loginLockDuration,optional"`
	RegisterEnabled       bool   `json:"registerEnabled,optional"`
	// ClientScopes 定义客户端可申请的协议 scope 白名单，不授予业务 RBAC。
	ClientScopes []string `json:",optional"`
	// ClientAudiences 定义供客户端管理员授予的精确受众白名单。
	ClientAudiences []string `json:",optional"`
	// ClientRedirectURIs 定义允许注册的完整 Web 回调地址白名单。
	ClientRedirectURIs []string `json:",optional"`
	// ClientSecretKey 用于幂等操作凭据派生，需独立随机密钥且至少 32 字节。
	ClientSecretKey string `json:",optional"`
}

// UsesEmailAccount 返回是否启用邮箱账号与密码登录。
func (c AuthConfig) UsesEmailAccount() bool {
	return !c.LegacyUserIdentity && !c.PasswordEmailRequired
}

// GetNacos 返回 Nacos 配置中心与服务注册配置，实现 pkgconfig 的 nacosHolder 接口。
func (c Config) GetNacos() pkgconfig.NacosConfig {
	return c.Nacos
}

// ConfigureNacosUpstreams 使用逻辑服务名配置 System 访问。
func (c *Config) ConfigureNacosUpstreams() {
	c.Upstreams.System = c.Upstreams.System.ForService("system")
}
