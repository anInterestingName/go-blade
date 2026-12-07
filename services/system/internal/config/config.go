// Package config 定义系统微服务的配置模型。
package config

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	pkgmail "github.com/go-blade/pkg/mail"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
)

var configLogger = logger.Component("system.config")

const (
	// MaxRuntimeSettingCacheTTL 限定受管设置常规读取缓存的硬性上限（30 秒）。
	MaxRuntimeSettingCacheTTL = 30 * time.Second
	// MaxMailCacheTTL 限定邮件通道、策略、品牌与模板缓存的硬性上限（30 秒）。
	MaxMailCacheTTL = 30 * time.Second
	// DefaultMailTestRateLimitPerMinute 限定单租户每分钟诊断试发邮件的默认上限。
	DefaultMailTestRateLimitPerMinute = 3
	// EnvMailKeyringFile 指定邮件凭据加密密钥环文件的部署环境变量。
	EnvMailKeyringFile = "BLADE_MAIL_KEYRING_FILE"
	// DefaultLogRetentionCronSpec 定义审计/邮件/异常日志留存清理的默认低峰执行计划（每日 03:30）。
	DefaultLogRetentionCronSpec = "0 30 3 * * *"
	// DefaultAPILogRetentionDays 定义操作审计日志（blade_log_api）的默认保留天数。
	DefaultAPILogRetentionDays = 30
	// DefaultMailDeliveryLogRetentionDays 定义邮件投递日志（blade_mail_delivery_log）的默认保留天数。
	DefaultMailDeliveryLogRetentionDays = 30
	// DefaultErrorLogRetentionDays 定义系统异常日志（blade_log_error）的默认保留天数。
	DefaultErrorLogRetentionDays = 90
	// DefaultUsualLogRetentionDays 定义通用业务与前端运行日志（blade_log_usual）的默认保留天数。
	DefaultUsualLogRetentionDays = 30
	// DefaultLogCleanupBatchSize 定义日志留存清理单批物理删除条数的默认值。
	DefaultLogCleanupBatchSize = 500
	// DefaultLogCleanupMaxBatches 定义单轮日志留存清理每张表的最大批次数上限。
	DefaultLogCleanupMaxBatches = 20
	// DefaultOutboxCleanupIntervalSeconds 定义发件箱已发记录清理与死信巡检的默认周期（3600 秒 / 1 小时）。
	DefaultOutboxCleanupIntervalSeconds = 3600
	// DefaultOutboxRetentionDays 定义已成功投递（status=1）发件箱记录的默认保留天数（7 天）。
	DefaultOutboxRetentionDays = 7
	// DefaultOutboxCleanupBatchSize 定义发件箱清理单批物理删除条数的默认值。
	DefaultOutboxCleanupBatchSize = 500
	// DefaultOutboxCleanupMaxBatches 定义单轮发件箱清理的最大批次数上限。
	DefaultOutboxCleanupMaxBatches = 20
	// DefaultOutboxAlertPendingAgeSeconds 定义待投递（status=0）记录超龄积压告警的默认阈值（600 秒 / 10 分钟）。
	DefaultOutboxAlertPendingAgeSeconds = 600
)

const maxLogCleanupBatchSize = 5000

// RiverConfig 定义系统服务 River 运行时的独立 PostgreSQL Schema、连接池与并发配置。
type RiverConfig struct {
	// Schema 指定 River 独立 PostgreSQL Schema，留空时默认使用 job.RiverSchemaSystem（"river_system"）。
	Schema string `json:",optional"`
	// MaxConns 指定独立 PGX 连接池最大连接数（<=0 时沿用 database.DefaultPGXPoolMaxConns）。
	MaxConns int32 `json:",optional"`
	// MinConns 指定独立 PGX 连接池最小保活连接数（<=0 时沿用 database.DefaultPGXPoolMinConns）。
	MinConns int32 `json:",optional"`
	// MaxWorkers 指定 River 默认队列最大并发 Worker 数（<=0 时沿用 job.DefaultRiverMaxWorkers）。
	MaxWorkers int `json:",optional"`
}

// EffectiveSchema 返回生效的 River PostgreSQL Schema 名称，未配置时默认回退至 river_system。
func (c RiverConfig) EffectiveSchema() string {
	if s := strings.TrimSpace(c.Schema); s != "" {
		return s
	}
	return job.RiverSchemaSystem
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

// OutboxCleanupConfig 定义系统服务本地事务发件箱（blade_mq_outbox）已发记录清理与死信巡检配置。
// 默认开启（Enabled 缺省 true），用于清理超过保留期的 status=1 记录并对 status=2 死信与超龄待投递记录上报指标与告警。
type OutboxCleanupConfig struct {
	// Enabled 是否开启发件箱清理与死信巡检；省略时默认启用（true）。
	Enabled *bool `json:",optional"`
	// IntervalSeconds 清理与巡检周期（秒）；未配置或非正值时默认 3600 秒（1 小时）。
	IntervalSeconds int64 `json:",optional"`
	// RetentionDays 已成功投递（status=1）记录保留天数；未配置或非正值时默认 7 天。
	RetentionDays int `json:",optional"`
	// BatchSize 单批最大物理删除条数；未配置或非正值时默认 500，上限 5000。
	BatchSize int `json:",optional"`
	// MaxBatchesPerRun 单轮清理的最大批次数上限；未配置或非正值时默认 20。
	MaxBatchesPerRun int `json:",optional"`
	// AlertPendingAgeSeconds 待投递（status=0）记录超龄积压告警阈值（秒）；未配置或非正值时默认 600 秒（10 分钟）。
	AlertPendingAgeSeconds int64 `json:",optional"`
}

// IsEnabled 返回是否启用发件箱清理与死信巡检（缺省为 true）。
func (c OutboxCleanupConfig) IsEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// Interval 返回生效的发件箱清理与死信巡检周期（默认 1 小时）。
func (c OutboxCleanupConfig) Interval() time.Duration {
	if c.IntervalSeconds <= 0 {
		return time.Duration(DefaultOutboxCleanupIntervalSeconds) * time.Second
	}
	return time.Duration(c.IntervalSeconds) * time.Second
}

// Retention 返回生效的已成功投递记录保留时长（默认 7 天）。
func (c OutboxCleanupConfig) Retention() time.Duration {
	days := c.RetentionDays
	if days <= 0 {
		days = DefaultOutboxRetentionDays
	}
	return time.Duration(days) * 24 * time.Hour
}

// EffectiveBatchSize 返回生效的单批物理删除条数上限（默认 500，硬性上限 5000）。
func (c OutboxCleanupConfig) EffectiveBatchSize() int {
	if c.BatchSize <= 0 {
		return DefaultOutboxCleanupBatchSize
	}
	if c.BatchSize > maxLogCleanupBatchSize {
		return maxLogCleanupBatchSize
	}
	return c.BatchSize
}

// EffectiveMaxBatches 返回生效的单轮最大批次数上限（默认 20）。
func (c OutboxCleanupConfig) EffectiveMaxBatches() int {
	if c.MaxBatchesPerRun <= 0 {
		return DefaultOutboxCleanupMaxBatches
	}
	return c.MaxBatchesPerRun
}

// AlertPendingAge 返回生效的超龄待投递告警阈值（默认 10 分钟）。
func (c OutboxCleanupConfig) AlertPendingAge() time.Duration {
	if c.AlertPendingAgeSeconds <= 0 {
		return time.Duration(DefaultOutboxAlertPendingAgeSeconds) * time.Second
	}
	return time.Duration(c.AlertPendingAgeSeconds) * time.Second
}

// ToMQConfig 将系统服务 OutboxCleanupConfig 转换为公共 pkg/mq.OutboxCleanupConfig。
func (c OutboxCleanupConfig) ToMQConfig(serviceName string) mq.OutboxCleanupConfig {
	enabled := c.IsEnabled()
	return mq.OutboxCleanupConfig{
		Enabled:         &enabled,
		Interval:        c.Interval(),
		Retention:       c.Retention(),
		BatchSize:       c.EffectiveBatchSize(),
		MaxBatches:      c.EffectiveMaxBatches(),
		AlertPendingAge: c.AlertPendingAge(),
		ServiceName:     serviceName,
	}
}

// LogRetentionCleanupConfig 定义系统审计日志、邮件投递日志、异常日志与通用运行日志的定时留存清理参数。
// 出于审计合规审慎原则，Enabled 缺省严格为 false，仅在显式开启后生效。
type LogRetentionCleanupConfig struct {
	// Enabled 是否开启日志留存定时清理；省略时严格缺省为 false。
	Enabled *bool `json:",optional"`
	// CronSpec 可选 5/6 段 Cron 表达式（支持 CRON_TZ=）；与 IntervalSeconds 均留空时默认使用每日 03:30。
	CronSpec string `json:",optional"`
	// IntervalSeconds 可选固定周期秒数（仅当 CronSpec 为空且 IntervalSeconds > 0 时按固定周期调度；缺省 86400 秒）。
	IntervalSeconds int64 `json:",optional"`
	// BatchSize 单批最大物理删除条数；未配置或非正值时默认 500，上限 5000。
	BatchSize int `json:",optional"`
	// MaxBatchesPerRun 单轮清理每张表的最大批次数上限；未配置或非正值时默认 20。
	MaxBatchesPerRun int `json:",optional"`
	// APILogRetentionDays 操作审计日志（blade_log_api）保留天数；省略默认 30，显式 <=0 跳过清理。
	APILogRetentionDays *int `json:",optional"`
	// MailDeliveryLogRetentionDays 邮件投递日志（blade_mail_delivery_log）保留天数；省略默认 30，显式 <=0 跳过清理。
	MailDeliveryLogRetentionDays *int `json:",optional"`
	// ErrorLogRetentionDays 异常日志（blade_log_error）保留天数；省略默认 90，显式 <=0 跳过清理。
	ErrorLogRetentionDays *int `json:",optional"`
	// UsualLogRetentionDays 通用运行日志（blade_log_usual）保留天数；省略默认 30，显式 <=0 跳过清理。
	UsualLogRetentionDays *int `json:",optional"`
}

// IsEnabled 返回是否显式启用日志留存清理（严格缺省 false）。
func (c LogRetentionCleanupConfig) IsEnabled() bool {
	return c.Enabled != nil && *c.Enabled
}

// UsesIntervalSchedule 返回当前配置是否应使用固定间隔调度（未显式提供 CronSpec 且配置了正数 IntervalSeconds）。
func (c LogRetentionCleanupConfig) UsesIntervalSchedule() bool {
	return strings.TrimSpace(c.CronSpec) == "" && c.IntervalSeconds > 0
}

// EffectiveCronSpec 返回生效的 Cron 表达式；未显式配置时返回 DefaultLogRetentionCronSpec。
func (c LogRetentionCleanupConfig) EffectiveCronSpec() string {
	if s := strings.TrimSpace(c.CronSpec); s != "" {
		return s
	}
	return DefaultLogRetentionCronSpec
}

// Interval 返回生效的固定清理间隔时长；未配置或非正值时默认 24 小时。
func (c LogRetentionCleanupConfig) Interval() time.Duration {
	if c.IntervalSeconds <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(c.IntervalSeconds) * time.Second
}

// EffectiveBatchSize 返回生效的单批物理删除条数上限（默认 500，硬性上限 5000）。
func (c LogRetentionCleanupConfig) EffectiveBatchSize() int {
	if c.BatchSize <= 0 {
		return DefaultLogCleanupBatchSize
	}
	if c.BatchSize > maxLogCleanupBatchSize {
		return maxLogCleanupBatchSize
	}
	return c.BatchSize
}

// EffectiveMaxBatches 返回生效的单轮每表最大批次数上限（默认 20）。
func (c LogRetentionCleanupConfig) EffectiveMaxBatches() int {
	if c.MaxBatchesPerRun <= 0 {
		return DefaultLogCleanupMaxBatches
	}
	return c.MaxBatchesPerRun
}

// EffectiveAPILogRetentionDays 返回 blade_log_api 生效保留天数；省略默认 30，显式 <=0 返回 0 表示跳过。
func (c LogRetentionCleanupConfig) EffectiveAPILogRetentionDays() int {
	return resolveRetentionDays(c.APILogRetentionDays, DefaultAPILogRetentionDays)
}

// EffectiveMailDeliveryLogRetentionDays 返回 blade_mail_delivery_log 生效保留天数；省略默认 30，显式 <=0 返回 0 表示跳过。
func (c LogRetentionCleanupConfig) EffectiveMailDeliveryLogRetentionDays() int {
	return resolveRetentionDays(c.MailDeliveryLogRetentionDays, DefaultMailDeliveryLogRetentionDays)
}

// EffectiveErrorLogRetentionDays 返回 blade_log_error 生效保留天数；省略默认 90，显式 <=0 返回 0 表示跳过。
func (c LogRetentionCleanupConfig) EffectiveErrorLogRetentionDays() int {
	return resolveRetentionDays(c.ErrorLogRetentionDays, DefaultErrorLogRetentionDays)
}

// EffectiveUsualLogRetentionDays 返回 blade_log_usual 生效保留天数；省略默认 30，显式 <=0 返回 0 表示跳过。
func (c LogRetentionCleanupConfig) EffectiveUsualLogRetentionDays() int {
	return resolveRetentionDays(c.UsualLogRetentionDays, DefaultUsualLogRetentionDays)
}

func resolveRetentionDays(val *int, defaultDays int) int {
	if val == nil {
		return defaultDays
	}
	if *val <= 0 {
		return 0
	}
	return *val
}

// MailKeyringConfig 定义内联提供的邮件凭据加密密钥环（与 KeyringFile 互斥）。
type MailKeyringConfig struct {
	// Active 表示加密新凭据使用的主密钥标识。
	Active string `json:"active"`
	// Keys 保存 key_id 到 Base64 编码 32 字节 AES-256 密钥的映射。
	Keys map[string]string `json:"keys"`
}

// MailEnvFallbackConfig 定义管理租户 000000 在无活跃数据库通道时的只读部署兜底 SMTP 参数。
// 对应字段亦可由环境变量 SMTP_HOST / SMTP_PORT / SMTP_SECURITY_MODE / SMTP_USERNAME / SMTP_PASSWORD / SMTP_FROM / SMTP_FROM_NAME / SMTP_REPLY_TO 覆盖。
type MailEnvFallbackConfig struct {
	Host         string `json:"host,optional"`
	Port         int    `json:"port,optional"`
	SecurityMode string `json:"securityMode,optional"`
	Username     string `json:"username,optional"`
	Password     string `json:"password,optional"`
	From         string `json:"from,optional"`
	FromName     string `json:"fromName,optional"`
	ReplyTo      string `json:"replyTo,optional"`
}

// MailConfig 定义系统服务邮件配置中心的密钥环、SSRF 本地调试开关、缓存有效期、试发频控与环境变量只读兜底参数。
type MailConfig struct {
	// KeyringFile 指向受保护的邮件凭据密钥环 YAML/JSON 文件（与 Keyring 互斥）。
	KeyringFile string `json:"keyringFile,optional"`
	// Keyring 内联密钥环配置（仅适用于本地开发或受管机密注入，与 KeyringFile 互斥）。
	Keyring *MailKeyringConfig `json:"keyring,optional"`
	// AllowLocalDebugHost 仅允许在 dev 环境显式开启，用于连接本机回环调试邮局；test/prod 或未声明环境强制拒绝。
	AllowLocalDebugHost bool `json:"allowLocalDebugHost,optional"`
	// CacheTTL 控制非敏感邮件配置读取缓存 TTL，默认 30 秒且硬性上限为 30 秒。
	CacheTTL time.Duration `json:"cacheTTL,optional"`
	// TestRateLimitPerMinute 控制每个租户每分钟允许的真实测试邮件发送次数，默认 3 次。
	TestRateLimitPerMinute int `json:"testRateLimitPerMinute,optional"`
	// EnvFallback 提供平台管理租户只读部署兜底配置。
	EnvFallback MailEnvFallbackConfig `json:"envFallback,optional"`
}

// EffectiveKeyringFile 返回生效的密钥环文件路径（优先显式配置，其次回落到环境变量 BLADE_MAIL_KEYRING_FILE）。
func (c MailConfig) EffectiveKeyringFile() string {
	if f := strings.TrimSpace(c.KeyringFile); f != "" {
		return f
	}
	if c.Keyring != nil {
		return ""
	}
	return strings.TrimSpace(os.Getenv(EnvMailKeyringFile))
}

// ResolveCacheTTL 返回经过 30 秒硬性上限收敛后的邮件配置缓存有效期。
func (c MailConfig) ResolveCacheTTL() time.Duration {
	ttl := c.CacheTTL
	if ttl <= 0 {
		return MaxMailCacheTTL
	}
	if ttl > MaxMailCacheTTL {
		configLogger.Warn(context.Background(), "mail cacheTTL exceeds ceiling, clamping",
			logger.Event("system.config.clamped"),
			logger.String("field", "mail.cacheTTL"),
			logger.Duration("configured", ttl),
			logger.Duration("ceiling", MaxMailCacheTTL),
		)
		return MaxMailCacheTTL
	}
	return ttl
}

// ResolveTestRateLimitPerMinute 返回生效的单租户每分钟测试发信上限。
func (c MailConfig) ResolveTestRateLimitPerMinute() int {
	if c.TestRateLimitPerMinute <= 0 {
		return DefaultMailTestRateLimitPerMinute
	}
	return c.TestRateLimitPerMinute
}

// ResolveEnvFallback 合并配置与部署环境变量 SMTP_*，当全部必填项有效时返回只读兜底通道配置。
func (c MailConfig) ResolveEnvFallback() (pkgmail.ChannelConfig, bool) {
	host := strings.TrimSpace(c.EnvFallback.Host)
	port := c.EnvFallback.Port
	securityMode := strings.TrimSpace(c.EnvFallback.SecurityMode)
	username := strings.TrimSpace(c.EnvFallback.Username)
	password := c.EnvFallback.Password
	fromAddr := strings.TrimSpace(c.EnvFallback.From)
	fromName := strings.TrimSpace(c.EnvFallback.FromName)
	replyTo := strings.TrimSpace(c.EnvFallback.ReplyTo)

	if v, ok := os.LookupEnv("SMTP_HOST"); ok && strings.TrimSpace(v) != "" {
		host = strings.TrimSpace(v)
	}
	if v, ok := os.LookupEnv("SMTP_PORT"); ok && strings.TrimSpace(v) != "" {
		parsed, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return pkgmail.ChannelConfig{}, false
		}
		port = parsed
	}
	if v, ok := os.LookupEnv("SMTP_SECURITY_MODE"); ok && strings.TrimSpace(v) != "" {
		securityMode = strings.TrimSpace(v)
	}
	if v, ok := os.LookupEnv("SMTP_USERNAME"); ok && strings.TrimSpace(v) != "" {
		username = strings.TrimSpace(v)
	}
	if v, ok := os.LookupEnv("SMTP_PASSWORD"); ok && v != "" {
		password = v
	}
	if v, ok := os.LookupEnv("SMTP_FROM"); ok && strings.TrimSpace(v) != "" {
		fromAddr = strings.TrimSpace(v)
	}
	if v, ok := os.LookupEnv("SMTP_FROM_NAME"); ok && strings.TrimSpace(v) != "" {
		fromName = strings.TrimSpace(v)
	}
	if v, ok := os.LookupEnv("SMTP_REPLY_TO"); ok && strings.TrimSpace(v) != "" {
		replyTo = strings.TrimSpace(v)
	}

	if host == "" || username == "" || password == "" || fromAddr == "" {
		return pkgmail.ChannelConfig{}, false
	}

	if securityMode == "" {
		if port == 465 || port == 2465 {
			securityMode = pkgmail.SecurityImplicitTLS
		} else {
			securityMode = pkgmail.SecuritySTARTTLS
		}
	}
	if port == 0 {
		if securityMode == pkgmail.SecurityImplicitTLS {
			port = 465
		} else {
			port = 587
		}
	}

	cfg := pkgmail.ChannelConfig{
		Provider:     pkgmail.ProviderSMTP,
		Preset:       "env_fallback",
		Host:         host,
		Port:         port,
		SecurityMode: securityMode,
		Username:     username,
		Secret:       password,
		FromAddress:  fromAddr,
		FromName:     fromName,
		ReplyTo:      replyTo,
	}
	if err := pkgmail.ValidateChannelConfig(cfg, true); err != nil {
		return pkgmail.ChannelConfig{}, false
	}
	return cfg, true
}

// RuntimeSettingCallerConfig 定义允许读取特定命名空间运行期配置的服务调用方声明策略（调用方身份统一由机器 JWT 认证）。
type RuntimeSettingCallerConfig struct {
	// Caller 调用方服务名称（如 "service-vpn"）。
	Caller string `json:"caller"`
	// Namespaces 允许该调用方读取的配置命名空间列表。
	Namespaces []string `json:"namespaces"`
	// TenantIDs 限制调用方读取的租户。为空时由机器令牌签名租户 scope 决定。
	TenantIDs []string `json:"tenantIds,optional"`
}

// RuntimeSettingsConfig 定义 System 运行时配置服务的缓存有效期与服务调用方授权策略。
type RuntimeSettingsConfig struct {
	// CacheTTL 常规读取共享 Redis 缓存有效期，最大 30 秒，默认 30 秒。
	CacheTTL time.Duration `json:"cacheTTL,optional"`
	// Callers 允许调用运行期读取接口的受信内网服务列表。
	Callers []RuntimeSettingCallerConfig `json:"callers,optional"`
}

// Config 包含 system 微服务运行所需的全部配置。
type Config struct {
	pkgconfig.BaseServiceConfig
	serviceboot.RPCServiceConfig
	// LegacyUserIdentity 临时允许迁移前的独立账号与资料邮箱写入。
	LegacyUserIdentity bool `json:",optional"`

	RuntimeSettings     RuntimeSettingsConfig     `json:"runtimeSettings,optional"`
	Mail                MailConfig                `json:"mail,optional"`
	River               RiverConfig               `json:",optional"`
	OutboxCleanup       OutboxCleanupConfig       `json:",optional"`
	LogRetentionCleanup LogRetentionCleanupConfig `json:",optional"`
}

// Validate 在服务装配外部依赖前执行 Fail-Closed 配置校验。
func (c Config) Validate() error {
	if strings.TrimSpace(c.Mail.KeyringFile) != "" && c.Mail.Keyring != nil {
		return errors.New("system mail keyringFile cannot be combined with inline mail keyring")
	}
	if c.Mail.CacheTTL < 0 {
		return errors.New("system mail cacheTTL cannot be negative")
	}
	if c.Mail.TestRateLimitPerMinute < 0 {
		return errors.New("system mail testRateLimitPerMinute cannot be negative")
	}
	if c.Mail.AllowLocalDebugHost {
		profile, err := c.effectiveProfile()
		if err != nil {
			return fmt.Errorf("system mail allowLocalDebugHost validation failed: %w", err)
		}
		if profile != pkgconfig.ProfileDev {
			return fmt.Errorf("system mail allowLocalDebugHost is forbidden in %q profile (only allowed in dev)", profile)
		}
	}
	if err := job.ValidateRiverSchema(c.River.EffectiveSchema()); err != nil {
		return fmt.Errorf("invalid system river schema: %w", err)
	}
	if c.LogRetentionCleanup.IsEnabled() && !c.LogRetentionCleanup.UsesIntervalSchedule() {
		if _, err := job.ParseCron(c.LogRetentionCleanup.EffectiveCronSpec()); err != nil {
			return fmt.Errorf("invalid system logRetentionCleanup cronSpec: %w", err)
		}
	}
	return nil
}

// effectiveProfile 按 APP_ENV > Nacos.Profile > 本地 RestConf.Mode > 默认 prod 的 Fail-Closed 顺序解析运行环境等级。
func (c Config) effectiveProfile() (string, error) {
	if rawEnv, ok := os.LookupEnv(pkgconfig.EnvAppEnv); ok && strings.TrimSpace(rawEnv) != "" {
		return pkgconfig.ParseProfile(rawEnv)
	}
	if rawNacos := strings.TrimSpace(c.Nacos.Profile); rawNacos != "" {
		return pkgconfig.ParseProfile(rawNacos)
	}
	switch strings.ToLower(strings.TrimSpace(c.Mode)) {
	case pkgconfig.ProfileDev:
		return pkgconfig.ProfileDev, nil
	case pkgconfig.ProfileTest:
		return pkgconfig.ProfileTest, nil
	case "", "pro", "rt", "pre", pkgconfig.ProfileProd:
		return pkgconfig.ProfileProd, nil
	default:
		return pkgconfig.ProfileProd, nil
	}
}

// ResolveRuntimeSettings 解析并校验运行时配置缓存上限与服务调用方策略。
func (c Config) ResolveRuntimeSettings() (time.Duration, map[string]pkgrpc.ServiceCallerPolicy, error) {
	ttl := c.RuntimeSettings.CacheTTL
	if ttl <= 0 {
		ttl = MaxRuntimeSettingCacheTTL
	} else if ttl > MaxRuntimeSettingCacheTTL {
		configLogger.Warn(context.Background(), "runtimeSettings cacheTTL exceeds ceiling, clamping",
			logger.Event("system.config.clamped"),
			logger.String("field", "runtimeSettings.cacheTTL"),
			logger.Duration("configured", ttl),
			logger.Duration("ceiling", MaxRuntimeSettingCacheTTL),
		)
		ttl = MaxRuntimeSettingCacheTTL
	}

	policies := make(map[string]pkgrpc.ServiceCallerPolicy, len(c.RuntimeSettings.Callers))
	for _, entry := range c.RuntimeSettings.Callers {
		caller := strings.TrimSpace(entry.Caller)
		if caller == "" {
			return 0, nil, errors.New("runtimeSettings.callers caller cannot be empty")
		}
		if _, dup := policies[caller]; dup {
			return 0, nil, errors.New("runtimeSettings.callers contains duplicate caller: " + caller)
		}
		if len(entry.Namespaces) == 0 {
			return 0, nil, errors.New("runtimeSettings.callers namespaces cannot be empty for " + caller)
		}
		nsSet := make(map[string]struct{}, len(entry.Namespaces))
		for _, ns := range entry.Namespaces {
			trimmed := strings.TrimSpace(ns)
			if trimmed == "" {
				return 0, nil, errors.New("runtimeSettings.callers contains empty namespace for " + caller)
			}
			nsSet[trimmed] = struct{}{}
		}
		var tenantSet map[string]struct{}
		if len(entry.TenantIDs) > 0 {
			tenantSet = make(map[string]struct{}, len(entry.TenantIDs))
			for _, tid := range entry.TenantIDs {
				trimmed := strings.TrimSpace(tid)
				if trimmed == "" {
					return 0, nil, errors.New("runtimeSettings.callers contains empty tenantId for " + caller)
				}
				tenantSet[trimmed] = struct{}{}
			}
		}
		policies[caller] = pkgrpc.ServiceCallerPolicy{
			Caller:            caller,
			AllowedNamespaces: nsSet,
			AllowedTenants:    tenantSet,
		}
	}
	return ttl, policies, nil
}
