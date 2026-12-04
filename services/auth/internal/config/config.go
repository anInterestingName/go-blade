// Package config 定义认证微服务的配置结构。
package config

import (
	"time"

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
	// BrowserSessionCleanup 控制过期浏览器会话与已消费摘要的分布式小批量定时清理。
	BrowserSessionCleanup BrowserSessionCleanupConfig `json:",optional"`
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

// BrowserSessionCleanupConfig 定义过期浏览器会话与已消费凭据摘要的定时清理参数。
type BrowserSessionCleanupConfig struct {
	// Enabled 是否开启定时清理；省略时默认启用。
	Enabled *bool `json:",optional"`
	// IntervalSeconds 清理周期（秒）；未配置或非正值时默认 3600 秒（1 小时）。
	IntervalSeconds int64 `json:",optional"`
	// BatchSize 单批最大物理删除条数；未配置或非正值时默认 500。
	BatchSize int `json:",optional"`
	// MaxBatchesPerRun 单轮清理每张表的最大批次数上限；未配置或非正值时默认 20。
	MaxBatchesPerRun int `json:",optional"`
	// GracePeriodSeconds 到期后的额外安全缓冲保留时长（秒）；省略时默认 3600 秒（1 小时），负值按 0 处理。
	GracePeriodSeconds *int64 `json:",optional"`
}

// IsEnabled 返回是否启用过期浏览器会话定时清理（缺省为 true）。
func (c BrowserSessionCleanupConfig) IsEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// Interval 返回生效的定时清理周期。
func (c BrowserSessionCleanupConfig) Interval() time.Duration {
	if c.IntervalSeconds <= 0 {
		return time.Hour
	}
	return time.Duration(c.IntervalSeconds) * time.Second
}

// maxBrowserSessionCleanupBatchSize 限制单批清理条数上限，避免 PostgreSQL 复合主键元组 IN 超过 65535 参数限制或造成长事务锁表。
const maxBrowserSessionCleanupBatchSize = 5000

// EffectiveBatchSize 返回生效的单批删除条数上限。
func (c BrowserSessionCleanupConfig) EffectiveBatchSize() int {
	if c.BatchSize <= 0 {
		return 500
	}
	if c.BatchSize > maxBrowserSessionCleanupBatchSize {
		return maxBrowserSessionCleanupBatchSize
	}
	return c.BatchSize
}

// EffectiveMaxBatches 返回生效的单轮最大批次数上限。
func (c BrowserSessionCleanupConfig) EffectiveMaxBatches() int {
	if c.MaxBatchesPerRun <= 0 {
		return 20
	}
	return c.MaxBatchesPerRun
}

// GracePeriod 返回到期后的安全缓冲保留时长，永不为负。
func (c BrowserSessionCleanupConfig) GracePeriod() time.Duration {
	if c.GracePeriodSeconds == nil {
		return time.Hour
	}
	if *c.GracePeriodSeconds <= 0 {
		return 0
	}
	return time.Duration(*c.GracePeriodSeconds) * time.Second
}

// GetNacos 返回 Nacos 配置中心与服务注册配置，实现 pkgconfig 的 nacosHolder 接口。
func (c Config) GetNacos() pkgconfig.NacosConfig {
	return c.Nacos
}

// ConfigureNacosUpstreams 使用逻辑服务名配置 System 访问。
func (c *Config) ConfigureNacosUpstreams() {
	c.Upstreams.System = c.Upstreams.System.ForService("system")
}
