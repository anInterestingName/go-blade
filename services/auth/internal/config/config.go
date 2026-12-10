// Package config 定义认证微服务的配置结构。
package config

import (
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/auth/internal/mail"
)

// Config 包含 auth 微服务的所有配置项。
type Config struct {
	pkgconfig.BaseServiceConfig
	serviceboot.RPCServiceConfig
	Auth AuthConfig
	// River 定义认证服务分布式周期任务使用的独立 River Schema 与 PGX 连接池配置。
	River RiverConfig `json:",optional"`
	// Email 定义默认关闭的邮箱登录与SMTP配置。
	Email mail.Config `json:"email,optional"`
	// Upstreams 定义实时身份和权限复核的服务连接。
	Upstreams struct {
		System pkgrpc.ClientConfig `json:"system,optional"`
	} `json:"upstreams,optional"`
}

// RiverConfig 定义认证服务 River 运行时的独立 PostgreSQL Schema、连接池与并发配置。
type RiverConfig struct {
	// Schema 指定 River 独立 PostgreSQL Schema，留空时默认使用 job.RiverSchemaAuth（"river_auth"）。
	Schema string `json:",optional"`
	// MaxConns 指定独立 PGX 连接池最大连接数（<=0 时沿用 database.DefaultPGXPoolMaxConns）。
	MaxConns int32 `json:",optional"`
	// MinConns 指定独立 PGX 连接池最小保活连接数（<=0 时沿用 database.DefaultPGXPoolMinConns）。
	MinConns int32 `json:",optional"`
	// MaxWorkers 指定 River 默认队列最大并发 Worker 数（<=0 时沿用 job.DefaultRiverMaxWorkers）。
	MaxWorkers int `json:",optional"`
}

// EffectiveSchema 返回生效的 River PostgreSQL Schema 名称，未配置时默认回退至 river_auth。
func (c RiverConfig) EffectiveSchema() string {
	if s := strings.TrimSpace(c.Schema); s != "" {
		return s
	}
	return job.RiverSchemaAuth
}

// PGXPoolOptions 将 RiverConfig 中的有界连接池参数转换为 database.PGXPoolOption 列表。
func (c RiverConfig) PGXPoolOptions() []database.PGXPoolOption {
	var opts []database.PGXPoolOption
	if c.MaxConns > 0 {
		opts = append(opts, database.WithPGXMaxConns(c.MaxConns))
	}
	if c.MinConns > 0 {
		opts = append(opts, database.WithPGXMinConns(c.MinConns))
	}
	return opts
}

// EffectiveMaxWorkers 返回生效的 River 默认队列并发 Worker 数。
func (c RiverConfig) EffectiveMaxWorkers() int {
	if c.MaxWorkers > 0 {
		return c.MaxWorkers
	}
	return job.DefaultRiverMaxWorkers
}

// AuthConfig 包含 JWT 签发、鉴权与防暴力破解登录锁定相关配置。
type AuthConfig struct {
	// LegacyUserIdentity 临时启用迁移前的账号与图形码登录规则。
	LegacyUserIdentity bool `json:",optional"`
	// BrowserSessionEnabled 显式启用本地浏览器会话，依赖已迁移的共享数据库。
	BrowserSessionEnabled bool `json:",optional"`
	// BrowserSessionPolicyVersion 单调递增的认证策略修订；提升后旧会话不能刷新。
	BrowserSessionPolicyVersion int64 `json:",optional"`
	// BrowserSessionGraceSeconds 浏览器会话凭据轮换后的单次旧凭据宽限窗口（秒）；nil 默认 30，<=0 禁用，上限 60。
	BrowserSessionGraceSeconds *int64 `json:",optional"`
	// BrowserSessionCleanup 控制过期浏览器会话与已消费摘要的分布式小批量定时清理。
	BrowserSessionCleanup BrowserSessionCleanupConfig `json:",optional"`
	// EmailFlowCleanup 控制过期邮箱认证事务（blade_auth_email_flow）的分布式小批量定时清理（严禁触碰恢复审计表）。
	EmailFlowCleanup EmailFlowCleanupConfig `json:",optional"`
	// EmailCodeCleanup 控制过期单次邮箱验证码（blade_auth_email_code）的分布式小批量定时清理。
	EmailCodeCleanup EmailCodeCleanupConfig `json:",optional"`
	// EmailRateCleanup 控制过期邮箱发送频控窗口（blade_auth_email_rate）的分布式小批量定时清理。
	EmailRateCleanup EmailRateCleanupConfig `json:",optional"`
	// PasswordEmailRequired 启用密码与邮箱码联合认证，配置失效时拒绝降级。
	PasswordEmailRequired bool `json:",optional"`
	AccessSecret          string
	AccessExpire          int64
	RefreshExpire         int64
	Issuer                string
	JWKSURL               string `json:"jwksUrl,optional"`
	JWKSIssuer            string `json:"jwksIssuer,optional"`
	JWKSAudience          string `json:"jwksAudience,optional"`
	HydraAdminURL         string `json:",optional"`
	// MaxLoginAttempts 仅保留为历史配置兼容与本地兜底参考，运行期由 System 安全认证策略（auth_security）按租户动态下发。
	MaxLoginAttempts int `json:"maxLoginAttempts,optional"`
	// LoginLockDuration 仅保留为历史配置兼容与本地兜底参考，运行期由 System 安全认证策略（auth_security）按租户动态下发。
	LoginLockDuration int64 `json:"loginLockDuration,optional"`
	// Deprecated: 自助注册开关已统一收敛至 System 受管设置 auth.register.enabled，本字段仅保留以兼容历史 YAML 反序列化，不再参与运行期判定。
	RegisterEnabled bool `json:"registerEnabled,optional"`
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

const (
	defaultBrowserSessionGraceSeconds int64 = 30
	maxBrowserSessionGraceSeconds     int64 = 60
)

// EffectiveBrowserSessionGraceSeconds 返回生效的浏览器会话单次旧凭据宽限窗口秒数。
// 省略（nil）时默认 30 秒，<=0 时禁用宽限返回 0，超过 60 秒时收敛至 60 秒。
func (c AuthConfig) EffectiveBrowserSessionGraceSeconds() int64 {
	if c.BrowserSessionGraceSeconds == nil {
		return defaultBrowserSessionGraceSeconds
	}
	if *c.BrowserSessionGraceSeconds <= 0 {
		return 0
	}
	if *c.BrowserSessionGraceSeconds > maxBrowserSessionGraceSeconds {
		return maxBrowserSessionGraceSeconds
	}
	return *c.BrowserSessionGraceSeconds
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

// EmailFlowCleanupConfig 定义过期邮箱认证事务（blade_auth_email_flow）的定时清理参数。
// 该清理器仅物理删除已超宽限期的临时事务，绝不触碰不可变审计表 blade_auth_email_recovery。
type EmailFlowCleanupConfig struct {
	// Enabled 是否开启定时清理；省略时默认启用。
	Enabled *bool `json:",optional"`
	// IntervalSeconds 清理周期（秒）；未配置或非正值时默认 3600 秒（1 小时）。
	IntervalSeconds int64 `json:",optional"`
	// BatchSize 单批最大物理删除条数；未配置或非正值时默认 500，上限 5000。
	BatchSize int `json:",optional"`
	// MaxBatchesPerRun 单轮清理的最大批次数上限；未配置或非正值时默认 20。
	MaxBatchesPerRun int `json:",optional"`
	// GracePeriodSeconds 到期后的额外安全缓冲保留时长（秒）；省略时默认 3600 秒（1 小时），负值按 0 处理。
	GracePeriodSeconds *int64 `json:",optional"`
}

// IsEnabled 返回是否启用过期邮箱认证流水定时清理（缺省为 true）。
func (c EmailFlowCleanupConfig) IsEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// Interval 返回生效的邮箱认证流水清理周期（默认 1 小时）。
func (c EmailFlowCleanupConfig) Interval() time.Duration {
	if c.IntervalSeconds <= 0 {
		return time.Hour
	}
	return time.Duration(c.IntervalSeconds) * time.Second
}

// EffectiveBatchSize 返回生效的单批物理删除条数上限（默认 500，硬性上限 5000）。
func (c EmailFlowCleanupConfig) EffectiveBatchSize() int {
	if c.BatchSize <= 0 {
		return 500
	}
	if c.BatchSize > maxBrowserSessionCleanupBatchSize {
		return maxBrowserSessionCleanupBatchSize
	}
	return c.BatchSize
}

// EffectiveMaxBatches 返回生效的单轮最大批次数上限（默认 20）。
func (c EmailFlowCleanupConfig) EffectiveMaxBatches() int {
	if c.MaxBatchesPerRun <= 0 {
		return 20
	}
	return c.MaxBatchesPerRun
}

// GracePeriod 返回邮箱认证流水到期后的安全缓冲保留时长（默认 1 小时），永不为负。
func (c EmailFlowCleanupConfig) GracePeriod() time.Duration {
	return resolveCleanupGracePeriod(c.GracePeriodSeconds)
}

func resolveCleanupEnabled(enabled *bool) bool {
	return enabled == nil || *enabled
}

func resolveCleanupInterval(seconds int64) time.Duration {
	if seconds <= 0 {
		return time.Hour
	}
	return time.Duration(seconds) * time.Second
}

func resolveCleanupBatchSize(size int) int {
	if size <= 0 {
		return 500
	}
	if size > maxBrowserSessionCleanupBatchSize {
		return maxBrowserSessionCleanupBatchSize
	}
	return size
}

func resolveCleanupMaxBatches(maxBatches int) int {
	if maxBatches <= 0 {
		return 20
	}
	return maxBatches
}

func resolveCleanupGracePeriod(graceSeconds *int64) time.Duration {
	if graceSeconds == nil {
		return time.Hour
	}
	if *graceSeconds <= 0 {
		return 0
	}
	return time.Duration(*graceSeconds) * time.Second
}

// EmailCodeCleanupConfig 定义过期单次邮箱验证码（blade_auth_email_code）的定时清理参数。
type EmailCodeCleanupConfig struct {
	// Enabled 是否开启定时清理；省略时默认启用。
	Enabled *bool `json:",optional"`
	// IntervalSeconds 清理周期（秒）；未配置或非正值时默认 3600 秒（1 小时）。
	IntervalSeconds int64 `json:",optional"`
	// BatchSize 单批最大物理删除条数；未配置或非正值时默认 500，上限 5000。
	BatchSize int `json:",optional"`
	// MaxBatchesPerRun 单轮清理的最大批次数上限；未配置或非正值时默认 20。
	MaxBatchesPerRun int `json:",optional"`
	// GracePeriodSeconds 到期后的额外安全缓冲保留时长（秒）；省略时默认 3600 秒（1 小时），负值按 0 处理。
	GracePeriodSeconds *int64 `json:",optional"`
}

// IsEnabled 返回是否启用过期邮箱验证码定时清理（缺省为 true）。
func (c EmailCodeCleanupConfig) IsEnabled() bool { return resolveCleanupEnabled(c.Enabled) }

// Interval 返回生效的邮箱验证码清理周期（默认 1 小时）。
func (c EmailCodeCleanupConfig) Interval() time.Duration {
	return resolveCleanupInterval(c.IntervalSeconds)
}

// EffectiveBatchSize 返回生效的单批物理删除条数上限（默认 500，上限 5000）。
func (c EmailCodeCleanupConfig) EffectiveBatchSize() int {
	return resolveCleanupBatchSize(c.BatchSize)
}

// EffectiveMaxBatches 返回生效的单轮最大批次数上限（默认 20）。
func (c EmailCodeCleanupConfig) EffectiveMaxBatches() int {
	return resolveCleanupMaxBatches(c.MaxBatchesPerRun)
}

// GracePeriod 返回邮箱验证码到期后的安全缓冲保留时长（默认 1 小时），永不为负。
func (c EmailCodeCleanupConfig) GracePeriod() time.Duration {
	return resolveCleanupGracePeriod(c.GracePeriodSeconds)
}

// EmailRateCleanupConfig 定义过期邮箱发送频控窗口（blade_auth_email_rate）的定时清理参数。
type EmailRateCleanupConfig struct {
	// Enabled 是否开启定时清理；省略时默认启用。
	Enabled *bool `json:",optional"`
	// IntervalSeconds 清理周期（秒）；未配置或非正值时默认 3600 秒（1 小时）。
	IntervalSeconds int64 `json:",optional"`
	// BatchSize 单批最大物理删除条数；未配置或非正值时默认 500，上限 5000。
	BatchSize int `json:",optional"`
	// MaxBatchesPerRun 单轮清理的最大批次数上限；未配置或非正值时默认 20。
	MaxBatchesPerRun int `json:",optional"`
	// GracePeriodSeconds 到期后的额外安全缓冲保留时长（秒）；省略时默认 3600 秒（1 小时），负值按 0 处理。
	GracePeriodSeconds *int64 `json:",optional"`
}

// IsEnabled 返回是否启用过期邮箱频控窗口定时清理（缺省为 true）。
func (c EmailRateCleanupConfig) IsEnabled() bool { return resolveCleanupEnabled(c.Enabled) }

// Interval 返回生效的邮箱频控窗口清理周期（默认 1 小时）。
func (c EmailRateCleanupConfig) Interval() time.Duration {
	return resolveCleanupInterval(c.IntervalSeconds)
}

// EffectiveBatchSize 返回生效的单批物理删除条数上限（默认 500，上限 5000）。
func (c EmailRateCleanupConfig) EffectiveBatchSize() int {
	return resolveCleanupBatchSize(c.BatchSize)
}

// EffectiveMaxBatches 返回生效的单轮最大批次数上限（默认 20）。
func (c EmailRateCleanupConfig) EffectiveMaxBatches() int {
	return resolveCleanupMaxBatches(c.MaxBatchesPerRun)
}

// GracePeriod 返回邮箱频控窗口到期后的安全缓冲保留时长（默认 1 小时），永不为负。
func (c EmailRateCleanupConfig) GracePeriod() time.Duration {
	return resolveCleanupGracePeriod(c.GracePeriodSeconds)
}

// ConfigureNacosUpstreams 使用逻辑服务名配置 System 访问。
func (c *Config) ConfigureNacosUpstreams() {
	c.Upstreams.System = c.Upstreams.System.ForService("system")
}
