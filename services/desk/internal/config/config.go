// Package config 定义协同工作台微服务的配置模型。
package config

import (
	"fmt"
	"strings"
	"time"

	pkgconfig "github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/mq"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/serviceboot"
	"github.com/go-blade/services/desk/internal/report"
)

const (
	// DefaultOutboxCleanupIntervalSeconds 定义工作台发件箱清理与死信巡检的默认周期（3600 秒 / 1 小时）。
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

// RiverConfig 定义协同工作台服务 River 运行时的独立 PostgreSQL Schema、连接池与并发配置。
type RiverConfig struct {
	// Schema 指定 River 独立 PostgreSQL Schema，留空时默认使用 job.RiverSchemaDesk（"river_desk"）。
	Schema string `json:",optional"`
	// MaxConns 指定独立 PGX 连接池最大连接数（<=0 时沿用 database.DefaultPGXPoolMaxConns）。
	MaxConns int32 `json:",optional"`
	// MinConns 指定独立 PGX 连接池最小保活连接数（<=0 时沿用 database.DefaultPGXPoolMinConns）。
	MinConns int32 `json:",optional"`
	// MaxWorkers 指定 River 默认队列最大并发 Worker 数（<=0 时沿用 job.DefaultRiverMaxWorkers）。
	MaxWorkers int `json:",optional"`
}

// EffectiveSchema 返回生效的 River PostgreSQL Schema 名称，未配置时默认回退至 river_desk。
func (c RiverConfig) EffectiveSchema() string {
	if s := strings.TrimSpace(c.Schema); s != "" {
		return s
	}
	return job.RiverSchemaDesk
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

// OutboxCleanupConfig 定义协同工作台服务事务发件箱（blade_mq_outbox）清理与死信巡检配置。
// 为避免与 system 同库部署时重复扫描，Enabled 缺省严格为 false；独立库部署时可显式开启。
type OutboxCleanupConfig struct {
	// Enabled 是否开启发件箱清理与死信巡检；省略时缺省为 false。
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

// IsEnabled 返回是否显式启用工作台发件箱清理与死信巡检（缺省为 false）。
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

// ToMQConfig 将工作台 OutboxCleanupConfig 转换为公共 pkg/mq.OutboxCleanupConfig。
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

// Config 包含 desk 微服务运行所需的全部配置。
type Config struct {
	pkgconfig.BaseServiceConfig
	serviceboot.RPCServiceConfig
	// Report 配置默认关闭的独立报表模块。
	Report report.Config `json:"report,optional"`
	// River 定义协同工作台按需启用 River 周期任务时使用的独立 Schema 与 PGX 连接池配置。
	River RiverConfig `json:",optional"`
	// OutboxCleanup 定义按需开关的发件箱清理与死信巡检参数（缺省关闭，独立库部署时可显式开启）。
	OutboxCleanup OutboxCleanupConfig `json:",optional"`
	// Upstreams 定义System实时身份、权限和受控数据集服务。
	Upstreams struct {
		System pkgrpc.ClientConfig `json:"system,optional"`
	} `json:"upstreams,optional"`
}

// Validate 校验 desk 服务的关键配置合法性（如 River Schema 名称白名单）。
func (c Config) Validate() error {
	if err := job.ValidateRiverSchema(c.River.EffectiveSchema()); err != nil {
		return fmt.Errorf("invalid desk river schema: %w", err)
	}
	return nil
}

// ConfigureNacosUpstreams 使用逻辑服务名配置 System 访问。
func (c *Config) ConfigureNacosUpstreams() {
	c.Upstreams.System = c.Upstreams.System.ForService("system")
}
