// Package config 定义积分商城的运行配置与启动校验。
package config

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/zeromicro/go-zero/core/conf"
)

// Config 定义商城的必需依赖及显式可选组件。
type Config struct {
	pkgconfig.BaseServiceConfig
	serviceboot.RPCServiceConfig
	// OperatingTenantID 是唯一经营租户，无缺省值。
	OperatingTenantID string `json:"operatingTenantID,optional"`
	// System 是实时身份与权限服务的地址。
	System rpc.ClientConfig `json:"system,optional"`
	// Resource 是可选私有资料服务，Nacos 模式下默认按逻辑服务名 resource 发现，可通过 Enabled: false 显式关闭。
	Resource *rpc.ClientConfig `json:"resource,optional"`
	// Desk 是可选工作台通知服务，Nacos 模式下默认按逻辑服务名 desk 发现。
	Desk *rpc.ClientConfig `json:"desk,optional"`
	// UseUnifiedNotification 控制是否切换至统一通知中台 DispatchEvent 路径（缺省为 true；置为 false 可灰度回退旧 SendTargetedNotification）。
	UseUnifiedNotification *bool `json:"useUnifiedNotification,optional"`
	// Settings 配置商城调用 System 运行时设置所需的凭证。
	Settings *RuntimeSettingsConfig `json:"settings,optional"`
	// AccountRoster 配置读取经营租户用户目录和自动开户的服务凭证。
	AccountRoster *RuntimeSettingsConfig `json:"accountRoster,optional"`
	// FulfillmentProviders 是可信交付方注册表，键为成交后仍可解析的稳定标识。
	FulfillmentProviders map[string]FulfillmentProvider `json:"fulfillmentProviders,optional"`
	// CardActiveKeyVersion 指定当前写入加密密钥版本。
	CardActiveKeyVersion string `json:"cardActiveKeyVersion,optional"`
	// CardKeys 保存Base64编码的独立持久32字节密钥环，只从安全配置注入。
	CardKeys map[string]string `json:"cardKeys,optional"`
	// CardHashKey 是独立持久盲索引密钥，不随加密密钥轮换。
	CardHashKey string `json:"cardHashKey,optional"`
	// CardKeyringFile 供使用受保护部署文件的环境提供卡密密钥。
	CardKeyringFile string `json:"cardKeyringFile,optional"`
	// PaymentKeyringFile 指向受保护的支付专用密钥环文件，缺省关闭买家充值。
	PaymentKeyringFile string `json:"paymentKeyringFile,optional"`
	// PaymentKeyring 保存配置中心内联提供的支付专用密钥环，与 PaymentKeyringFile 互斥。
	PaymentKeyring *PaymentKeyringConfig `json:"paymentKeyring,optional"`
	// PaymentNotifyOrigin 是未保存支付地址时读取的 Gateway 公网 HTTPS 源站。
	PaymentNotifyOrigin string `json:"paymentNotifyOrigin,optional"`
	// PaymentReturnURL 是未保存支付地址时读取的 Saber 充值结果页。
	PaymentReturnURL string `json:"paymentReturnURL,optional"`
	// BackgroundJobs 定义商城后台周期任务的开关、周期及独立 River Schema / PGX 连接池配置。
	BackgroundJobs BackgroundJobsConfig `json:"backgroundJobs,optional"`
	// OutboxCleanup 定义商城事务发件箱（blade_mq_outbox）按需清理与死信巡检参数（缺省关闭，独立库部署时可显式开启）。
	OutboxCleanup OutboxCleanupConfig `json:"outboxCleanup,optional"`
}

const (
	// DefaultOutboxCleanupIntervalSeconds 定义商城发件箱清理与死信巡检的默认周期（3600 秒 / 1 小时）。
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

const maxOutboxCleanupBatchSize = 5000

// OutboxCleanupConfig 定义商城事务发件箱（blade_mq_outbox）清理与死信巡检配置。
// 为避免与 system 同库部署时重复扫描，Enabled 缺省严格为 false；独立库部署时可显式开启。
type OutboxCleanupConfig struct {
	// Enabled 是否开启发件箱清理与死信巡检；省略时缺省为 false。
	Enabled *bool `json:"enabled,optional"`
	// IntervalSeconds 清理与巡检周期（秒）；未配置或非正值时默认 3600 秒（1 小时）。
	IntervalSeconds int64 `json:"intervalSeconds,optional"`
	// RetentionDays 已成功投递（status=1）记录保留天数；未配置或非正值时默认 7 天。
	RetentionDays int `json:"retentionDays,optional"`
	// BatchSize 单批最大物理删除条数；未配置或非正值时默认 500，上限 5000。
	BatchSize int `json:"batchSize,optional"`
	// MaxBatchesPerRun 单轮清理的最大批次数上限；未配置或非正值时默认 20。
	MaxBatchesPerRun int `json:"maxBatchesPerRun,optional"`
	// AlertPendingAgeSeconds 待投递（status=0）记录超龄积压告警阈值（秒）；未配置或非正值时默认 600 秒（10 分钟）。
	AlertPendingAgeSeconds int64 `json:"alertPendingAgeSeconds,optional"`
}

// IsEnabled 返回是否显式启用商城发件箱清理与死信巡检（缺省为 false）。
func (c OutboxCleanupConfig) IsEnabled() bool {
	return c.Enabled != nil && *c.Enabled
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
	if c.BatchSize > maxOutboxCleanupBatchSize {
		return maxOutboxCleanupBatchSize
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

// ToMQConfig 将商城 OutboxCleanupConfig 转换为公共 pkg/mq.OutboxCleanupConfig。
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

// BackgroundJobsConfig 定义商城后台周期任务的开关、周期与独立 River Schema / PGX 连接池参数。
// 零配置时全部采用向下兼容默认值：用户账户同步 60s、支付对账 3600s、退款通知补偿 120s、Schema 为 river_commerce。
type BackgroundJobsConfig struct {
	// UserAccountSyncEnabled 是否启用经营租户积分账户周期同步（省略时默认启用，实际触发仍需配置 AccountRoster 与机器认证）。
	UserAccountSyncEnabled *bool `json:"userAccountSyncEnabled,optional"`
	// UserAccountSyncIntervalSeconds 经营租户积分账户同步周期（秒）；未配置或非正值时默认 60 秒。
	UserAccountSyncIntervalSeconds int64 `json:"userAccountSyncIntervalSeconds,optional"`
	// ReconciliationEnabled 是否启用支付对账周期任务（省略时默认启用，实际触发仍需配置支付密钥环）。
	ReconciliationEnabled *bool `json:"reconciliationEnabled,optional"`
	// ReconciliationIntervalSeconds 支付对账周期（秒）；未配置或非正值时默认 3600 秒（1 小时）。
	ReconciliationIntervalSeconds int64 `json:"reconciliationIntervalSeconds,optional"`
	// RefundNotifyCompensateEnabled 是否启用待审核退款通知 24 小时补偿扫描（省略时默认启用，实际触发仍需配置 Desk 上游）。
	RefundNotifyCompensateEnabled *bool `json:"refundNotifyCompensateEnabled,optional"`
	// RefundNotifyCompensateIntervalSeconds 退款待审核通知补偿周期（秒）；未配置或非正值时默认 120 秒（2 分钟）。
	RefundNotifyCompensateIntervalSeconds int64 `json:"refundNotifyCompensateIntervalSeconds,optional"`
	// RiverSchema 指定商城 River 专属 PostgreSQL Schema；留空时默认使用 job.RiverSchemaCommerce（"river_commerce"）。
	RiverSchema string `json:"riverSchema,optional"`
	// RiverMaxConns 指定独立 PGX 连接池最大连接数（<=0 时沿用 database.DefaultPGXPoolMaxConns）。
	RiverMaxConns int32 `json:"riverMaxConns,optional"`
	// RiverMinConns 指定独立 PGX 连接池最小保活连接数（<=0 时沿用 database.DefaultPGXPoolMinConns）。
	RiverMinConns int32 `json:"riverMinConns,optional"`
	// RiverMaxWorkers 指定 River 默认队列最大并发 Worker 数（<=0 时沿用 job.DefaultRiverMaxWorkers）。
	RiverMaxWorkers int `json:"riverMaxWorkers,optional"`
}

// IsUserAccountSyncEnabled 返回是否允许运行经营租户积分账户周期同步（缺省为 true）。
func (c BackgroundJobsConfig) IsUserAccountSyncEnabled() bool {
	return c.UserAccountSyncEnabled == nil || *c.UserAccountSyncEnabled
}

// UserAccountSyncInterval 返回生效的经营租户积分账户同步周期（默认 60 秒）。
func (c BackgroundJobsConfig) UserAccountSyncInterval() time.Duration {
	if c.UserAccountSyncIntervalSeconds <= 0 {
		return 60 * time.Second
	}
	return time.Duration(c.UserAccountSyncIntervalSeconds) * time.Second
}

// IsReconciliationEnabled 返回是否允许运行支付对账周期任务（缺省为 true）。
func (c BackgroundJobsConfig) IsReconciliationEnabled() bool {
	return c.ReconciliationEnabled == nil || *c.ReconciliationEnabled
}

// ReconciliationInterval 返回生效的支付对账周期（默认 3600 秒 / 1 小时）。
func (c BackgroundJobsConfig) ReconciliationInterval() time.Duration {
	if c.ReconciliationIntervalSeconds <= 0 {
		return time.Hour
	}
	return time.Duration(c.ReconciliationIntervalSeconds) * time.Second
}

// IsUseUnifiedNotification 返回是否启用统一通知中台 DispatchEvent 路径（缺省为 true）。
func (c Config) IsUseUnifiedNotification() bool {
	return c.UseUnifiedNotification == nil || *c.UseUnifiedNotification
}

// IsRefundNotifyCompensateEnabled 返回是否允许运行退款待审核通知 24 小时补偿任务（缺省为 true）。
func (c BackgroundJobsConfig) IsRefundNotifyCompensateEnabled() bool {
	return c.RefundNotifyCompensateEnabled == nil || *c.RefundNotifyCompensateEnabled
}

// IsRefundNotifyCompensateExplicitlyEnabled 返回是否显式配置了开启退款待审核通知 24 小时补偿任务。
func (c BackgroundJobsConfig) IsRefundNotifyCompensateExplicitlyEnabled() bool {
	return c.RefundNotifyCompensateEnabled != nil && *c.RefundNotifyCompensateEnabled
}

// RefundNotifyCompensateInterval 返回生效的退款待审核通知补偿周期（默认 120 秒 / 2 分钟）。
func (c BackgroundJobsConfig) RefundNotifyCompensateInterval() time.Duration {
	if c.RefundNotifyCompensateIntervalSeconds <= 0 {
		return 2 * time.Minute
	}
	return time.Duration(c.RefundNotifyCompensateIntervalSeconds) * time.Second
}

// EffectiveRiverSchema 返回生效的商城 River PostgreSQL Schema 名称，未配置时默认回退至 river_commerce。
func (c BackgroundJobsConfig) EffectiveRiverSchema() string {
	if s := strings.TrimSpace(c.RiverSchema); s != "" {
		return s
	}
	return job.RiverSchemaCommerce
}

// PGXPoolOptions 将后台任务的独立有界 PGX 连接池参数转换为 database.PGXPoolOption 列表。
func (c BackgroundJobsConfig) PGXPoolOptions() []database.PGXPoolOption {
	var opts []database.PGXPoolOption
	if c.RiverMaxConns > 0 {
		opts = append(opts, database.WithPGXMaxConns(c.RiverMaxConns))
	}
	if c.RiverMinConns > 0 {
		opts = append(opts, database.WithPGXMinConns(c.RiverMinConns))
	}
	return opts
}

// EffectiveRiverMaxWorkers 返回生效的商城 River 默认队列最大并发 Worker 数。
func (c BackgroundJobsConfig) EffectiveRiverMaxWorkers() int {
	if c.RiverMaxWorkers > 0 {
		return c.RiverMaxWorkers
	}
	return job.DefaultRiverMaxWorkers
}

// VPNProviderCode 是 VPN 履约交付方的固定注册标识。
const VPNProviderCode = "vpn"

// PaymentKeyringConfig 定义配置中心内联提供的支付凭据专用密钥环。
type PaymentKeyringConfig struct {
	// Active 是用于加密新凭据的密钥标识。
	Active string `json:"active,optional"`
	// Keys 为密钥标识到标准 Base64 编码 32 字节密钥的映射。
	Keys map[string]string `json:"keys,optional"`
}

// RuntimeSettingsConfig 定义读取商城运行时设置的开关配置（调用方身份统一由公共 RPC 机器 JWT 透传）。
type RuntimeSettingsConfig = settings.RuntimeSettingsConfig

// FulfillmentProvider 描述一个交付方的内网地址、租户授权及销售开关。
type FulfillmentProvider struct {
	// Name 是运营选择交付方时看到的名称。
	Name string
	// RPC 是统一履约服务地址。
	RPC rpc.ClientConfig
	// TenantIDs 是允许访问该交付方的租户。
	TenantIDs []string
	// SalesEnabled 控制其他交付方的新销售，对 VPN 保留旧版本 YAML 回退兼容。
	SalesEnabled bool `json:"salesEnabled,optional"`
}

var (
	providerPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
)

// ConfigureNacosUpstreams 按服务名配置系统、资料和已登记的 VPN 履约连接。
func (c *Config) ConfigureNacosUpstreams() {
	c.System = c.System.ForService("system")
	if c.Resource != nil {
		if c.Resource.Enabled != nil && !*c.Resource.Enabled {
			c.Resource = nil
		} else {
			resource := c.Resource.ForService("resource")
			c.Resource = &resource
		}
	} else {
		resource := (rpc.ClientConfig{}).ForService("resource")
		c.Resource = &resource
	}
	if c.Desk != nil {
		if c.Desk.Enabled != nil && !*c.Desk.Enabled {
			c.Desk = nil
		} else {
			desk := c.Desk.ForService("desk")
			c.Desk = &desk
		}
	} else {
		desk := (rpc.ClientConfig{}).ForService("desk")
		c.Desk = &desk
	}
	if provider, ok := c.FulfillmentProviders[VPNProviderCode]; ok {
		provider.RPC = provider.RPC.ForService("vpn")
		c.FulfillmentProviders[VPNProviderCode] = provider
	}
}

// Validate 在连接任何外部依赖前检查必需配置，不生成临时密钥。
func (c Config) Validate() error {
	if err := recharge.ValidateURLs(c.PaymentNotifyOrigin, c.PaymentReturnURL); err != nil {
		return err
	}
	if c.PaymentKeyringFile != "" && c.PaymentKeyring != nil {
		return errors.New("commerce payment keyring file cannot be combined with inline payment keyring")
	}
	if !tenant.IsValidTenantID(c.OperatingTenantID) {
		return errors.New("commerce requires an explicit operating tenant")
	}
	if err := c.RPCServiceConfig.Validate(); err != nil {
		return fmt.Errorf("commerce business database: %w", err)
	}
	if err := job.ValidateRiverSchema(c.BackgroundJobs.EffectiveRiverSchema()); err != nil {
		return fmt.Errorf("commerce background jobs river schema: %w", err)
	}
	if c.RpcServer.ListenOn == "" || c.System.Target == "" {
		return errors.New("commerce requires RPC listener and System upstream")
	}
	if c.MQ.Enabled != nil && *c.MQ.Enabled {
		if c.MQ.Driver != mq.DriverRedis {
			return errors.New("commerce MQ requires an explicit durable driver")
		}
		if c.Redis.Enabled == nil || !*c.Redis.Enabled {
			return errors.New("commerce Redis MQ requires explicitly enabled Redis")
		}
	}
	if c.Resource != nil && c.Resource.Target == "" {
		return errors.New("commerce Resource requires an upstream target")
	}
	if c.Desk != nil && c.Desk.Target == "" {
		return errors.New("commerce Desk requires an upstream target")
	}
	if _, registered := c.FulfillmentProviders[VPNProviderCode]; registered && c.Settings == nil {
		return errors.New("commerce VPN provider requires runtime settings")
	}
	for code, provider := range c.FulfillmentProviders {
		if !providerPattern.MatchString(code) || provider.Name == "" || provider.RPC.Target == "" || len(provider.TenantIDs) == 0 {
			return errors.New("commerce fulfillment provider configuration is incomplete")
		}
		for _, tid := range provider.TenantIDs {
			if !tenant.IsValidTenantID(tid) {
				return errors.New("commerce fulfillment provider tenant is invalid")
			}
		}
	}
	return nil
}

// LoadCardKeyring 读取独立密钥文件，拒绝与内联密钥混用且不在错误中输出文件内容。
func (c *Config) LoadCardKeyring() error {
	if c.CardKeyringFile == "" {
		return nil
	}
	if c.CardActiveKeyVersion != "" || len(c.CardKeys) != 0 || c.CardHashKey != "" {
		return errors.New("commerce keyring file cannot be combined with inline card keys")
	}
	var keyring struct {
		CardActiveKeyVersion string
		CardKeys             map[string]string
		CardHashKey          string
	}
	if err := conf.Load(c.CardKeyringFile, &keyring); err != nil || keyring.CardActiveKeyVersion == "" || len(keyring.CardKeys) == 0 || keyring.CardHashKey == "" {
		return errors.New("commerce card keyring file is unavailable or incomplete")
	}
	c.CardActiveKeyVersion, c.CardKeys, c.CardHashKey = keyring.CardActiveKeyVersion, keyring.CardKeys, keyring.CardHashKey
	return nil
}
