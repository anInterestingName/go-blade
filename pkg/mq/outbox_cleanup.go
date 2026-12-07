// Package mq 提供基于 GORM 的事务发件箱（blade_mq_outbox）已投递记录有界留存清理与死信/积压巡检能力。
// 本文件严禁导入 pkg/job，以保持底层依赖图单向无环。
package mq

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/tenant"
	"gorm.io/gorm"
)

const (
	// DefaultOutboxCleanupInterval 是发件箱已投递记录清理与死信巡检的默认周期（1 小时）。
	DefaultOutboxCleanupInterval = time.Hour
	// DefaultOutboxRetention 是已成功投递（status=1）发件箱记录的默认保留时长（7 天）。
	DefaultOutboxRetention = 7 * 24 * time.Hour
	// DefaultOutboxCleanupBatchSize 是单批物理删除已投递发件箱记录的默认条数上限。
	DefaultOutboxCleanupBatchSize = 500
	// MaxOutboxCleanupBatchSize 是单批物理删除条数的硬性保护上限，防止长事务锁表或超过参数上限。
	MaxOutboxCleanupBatchSize = 5000
	// DefaultOutboxCleanupMaxBatches 是单轮清理的最大批次数上限。
	DefaultOutboxCleanupMaxBatches = 20
	// DefaultOutboxAlertPendingAge 是判定待投递（status=0）记录发生超龄积压的默认阈值（10 分钟）。
	DefaultOutboxAlertPendingAge = 10 * time.Minute

	// OutboxBacklogQueueLabel 是 blade_job_backlog_items 指标中发件箱队列的低基数标签值。
	OutboxBacklogQueueLabel = "outbox"
	// OutboxBacklogStateDeadLetter 是 blade_job_backlog_items 指标中失败死信（status=2）的状态标签值。
	OutboxBacklogStateDeadLetter = "dead_letter"
	// OutboxBacklogStatePendingAged 是 blade_job_backlog_items 指标中超龄待投递（status=0）的状态标签值。
	OutboxBacklogStatePendingAged = "pending_aged"
)

// OutboxCleanupConfig 定义本地事务发件箱（blade_mq_outbox）已发记录留存清理与死信/积压巡检参数。
type OutboxCleanupConfig struct {
	// Enabled 是否开启发件箱清理与死信巡检；省略（nil）时默认启用（true）。
	Enabled *bool `json:"enabled,optional"`
	// Interval 清理与巡检执行周期；<=0 时默认 1 小时。
	Interval time.Duration `json:"interval,optional"`
	// Retention 已成功投递（status=1）记录的保留时长；<=0 时默认 7 天。
	Retention time.Duration `json:"retention,optional"`
	// BatchSize 单批最大物理删除条数；<=0 时默认 500，超过 5000 自动钳位至 5000。
	BatchSize int `json:"batchSize,optional"`
	// MaxBatches 单轮清理的最大批次数上限；<=0 时默认 20。
	MaxBatches int `json:"maxBatches,optional"`
	// AlertPendingAge 判定待投递（status=0）记录发生超龄积压的时间阈值；<=0 时默认 10 分钟。
	AlertPendingAge time.Duration `json:"alertPendingAge,optional"`
	// ServiceName 所属微服务低基数逻辑名（如 "system"、"desk"、"commerce"），用于指标与告警日志标识。
	ServiceName string `json:"serviceName,optional"`
}

// IsEnabled 返回是否启用发件箱清理与死信巡检（缺省为 true）。
func (c OutboxCleanupConfig) IsEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// EffectiveInterval 返回生效的清理与巡检周期（默认 1 小时）。
func (c OutboxCleanupConfig) EffectiveInterval() time.Duration {
	if c.Interval <= 0 {
		return DefaultOutboxCleanupInterval
	}
	return c.Interval
}

// EffectiveRetention 返回生效的已成功投递记录保留时长（默认 7 天）。
func (c OutboxCleanupConfig) EffectiveRetention() time.Duration {
	if c.Retention <= 0 {
		return DefaultOutboxRetention
	}
	return c.Retention
}

// EffectiveBatchSize 返回生效的单批物理删除条数上限（默认 500，硬性上限 5000）。
func (c OutboxCleanupConfig) EffectiveBatchSize() int {
	if c.BatchSize <= 0 {
		return DefaultOutboxCleanupBatchSize
	}
	if c.BatchSize > MaxOutboxCleanupBatchSize {
		return MaxOutboxCleanupBatchSize
	}
	return c.BatchSize
}

// EffectiveMaxBatches 返回生效的单轮最大批次数上限（默认 20）。
func (c OutboxCleanupConfig) EffectiveMaxBatches() int {
	if c.MaxBatches <= 0 {
		return DefaultOutboxCleanupMaxBatches
	}
	return c.MaxBatches
}

// EffectiveAlertPendingAge 返回生效的超龄待投递告警阈值（默认 10 分钟）。
func (c OutboxCleanupConfig) EffectiveAlertPendingAge() time.Duration {
	if c.AlertPendingAge <= 0 {
		return DefaultOutboxAlertPendingAge
	}
	return c.AlertPendingAge
}

// EffectiveServiceName 返回生效的低基数服务名标签，留空时回退为 "mq"。
func (c OutboxCleanupConfig) EffectiveServiceName() string {
	if s := strings.TrimSpace(c.ServiceName); s != "" {
		return s
	}
	return "mq"
}

// OutboxCleanupResult 记录单轮发件箱已发记录清理与死信/积压巡检的执行结果。
type OutboxCleanupResult struct {
	// DeletedSent 本轮物理删除的已超保留期（status=1）记录条数。
	DeletedSent int64
	// Batches 本轮执行的物理删除批次数。
	Batches int
	// Truncated 表示是否触及 MaxBatches 上限且仍存在剩余超期已发记录待下周期继续清理。
	Truncated bool
	// DeadLetterCount 当前表内处于失败死信态（status=2）的记录总数（绝不自动删除）。
	DeadLetterCount int64
	// PendingAgedCount 当前表内处于待投递态（status=0）且已超 AlertPendingAge 的积压记录总数（绝不自动删除）。
	PendingAgedCount int64
	// Skipped 表示因未初始化 DB、开关关闭或 blade_mq_outbox 表尚未迁移而跳过本轮执行。
	Skipped bool
}

// OutboxCleanerOption 定义 OutboxCleaner 构造时的可选依赖注入项（主要用于测试时钟与独立指标收集器）。
type OutboxCleanerOption func(*OutboxCleaner)

// WithOutboxCleanerClock 为 OutboxCleaner 注入自定义时钟函数（主要用于单元测试精确边界断言）。
func WithOutboxCleanerClock(fn func() time.Time) OutboxCleanerOption {
	return func(c *OutboxCleaner) {
		c.clock = fn
	}
}

// WithOutboxCleanerMetrics 为 OutboxCleaner 注入自定义 Prometheus 指标收集器（未设置时默认使用 metrics.DefaultCollector()）。
func WithOutboxCleanerMetrics(collector *metrics.Collector) OutboxCleanerOption {
	return func(c *OutboxCleaner) {
		c.collector = collector
	}
}

// OutboxCleaner 是面向 blade_mq_outbox 的无状态有界分批清理与死信/积压巡检执行器。
// 安全不变式：仅物理删除超过保留期的 status=1 已投递记录，绝不自动删除 status=0 待投递与 status=2 死信记录；
// 每轮巡检均将死信与超龄待投递条数上报至 blade_job_backlog_items，并在存在死信或积压时输出脱敏告警日志。
type OutboxCleaner struct {
	db        *gorm.DB
	cfg       OutboxCleanupConfig
	collector *metrics.Collector
	clock     func() time.Time
}

// NewOutboxCleaner 创建无状态发件箱已发记录清理与死信巡检执行器。
func NewOutboxCleaner(db *gorm.DB, cfg OutboxCleanupConfig, opts ...OutboxCleanerOption) *OutboxCleaner {
	cleaner := &OutboxCleaner{
		db:  db,
		cfg: cfg,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cleaner)
		}
	}
	return cleaner
}

func (c *OutboxCleaner) now() time.Time {
	if c != nil && c.clock != nil {
		return c.clock().UTC()
	}
	return time.Now().UTC()
}

func (c *OutboxCleaner) metricsCollector() *metrics.Collector {
	if c != nil && c.collector != nil {
		return c.collector
	}
	return metrics.DefaultCollector()
}

// RunOnce 执行一轮有界小批量已发记录清理以及死信（status=2）/超龄待投递（status=0）巡检上报。
func (c *OutboxCleaner) RunOnce(ctx context.Context) (OutboxCleanupResult, error) {
	var result OutboxCleanupResult
	if c == nil || c.db == nil || !c.cfg.IsEnabled() {
		result.Skipped = true
		return result, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}

	crossCtx := tenant.WithCrossTenant(ctx)
	table := (OutboxRecord{}).TableName()
	if !c.db.WithContext(crossCtx).Migrator().HasTable(table) {
		result.Skipped = true
		return result, nil
	}

	now := c.now()
	cutoff := now.Add(-c.cfg.EffectiveRetention())
	batchSize := c.cfg.EffectiveBatchSize()
	maxBatches := c.cfg.EffectiveMaxBatches()
	alertPendingAge := c.cfg.EffectiveAlertPendingAge()
	agedCutoff := now.Add(-alertPendingAge)
	serviceName := c.cfg.EffectiveServiceName()

	// 1. 按 (updated_at, id) 部分索引有界小批量物理删除已超保留期的 status=1 已投递记录。
	// 使用 Table(...) + Delete(&struct{}{}) 显式跨租户清理，避免 TenantPlugin 过滤掉其他租户记录。
	for result.Batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		var ids []int64
		if err := c.db.WithContext(crossCtx).
			Table(table).
			Where("status = ? AND updated_at <= ?", OutboxStatusSent, cutoff).
			Order("updated_at ASC, id ASC").
			Limit(batchSize).
			Pluck("id", &ids).Error; err != nil {
			return result, fmt.Errorf("查询已超期已投递发件箱批次失败: %w", err)
		}
		if len(ids) == 0 {
			break
		}

		delTx := c.db.WithContext(crossCtx).
			Table(table).
			Where("id IN ? AND status = ? AND updated_at <= ?", ids, OutboxStatusSent, cutoff).
			Delete(&struct{}{})
		if delTx.Error != nil {
			return result, fmt.Errorf("删除已超期已投递发件箱批次失败: %w", delTx.Error)
		}
		result.DeletedSent += delTx.RowsAffected
		result.Batches++

		if len(ids) < batchSize {
			break
		}
		if result.Batches == maxBatches {
			var probe []int64
			if err := c.db.WithContext(crossCtx).
				Table(table).
				Where("status = ? AND updated_at <= ?", OutboxStatusSent, cutoff).
				Order("updated_at ASC, id ASC").
				Limit(1).
				Pluck("id", &probe).Error; err != nil {
				return result, fmt.Errorf("探测剩余超期已投递发件箱记录失败: %w", err)
			}
			if len(probe) > 0 {
				result.Truncated = true
			}
		}
	}

	// 2. 巡检死信（status=2）与超龄待投递（status=0）记录，绝不自动删除，排除尚未到首次投递时间的未来延迟消息。
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := c.db.WithContext(crossCtx).
		Table(table).
		Where("status = ?", OutboxStatusFailed).
		Count(&result.DeadLetterCount).Error; err != nil {
		return result, fmt.Errorf("统计发件箱死信条数失败: %w", err)
	}
	if err := c.db.WithContext(crossCtx).
		Table(table).
		Where("status = ? AND created_at <= ? AND (retry_count > 0 OR next_retry_at <= ?)", OutboxStatusPending, agedCutoff, now).
		Count(&result.PendingAgedCount).Error; err != nil {
		return result, fmt.Errorf("统计发件箱超龄待投递积压条数失败: %w", err)
	}

	collector := c.metricsCollector()
	collector.SetJobBacklog(serviceName, OutboxBacklogQueueLabel, OutboxBacklogStateDeadLetter, float64(result.DeadLetterCount))
	collector.SetJobBacklog(serviceName, OutboxBacklogQueueLabel, OutboxBacklogStatePendingAged, float64(result.PendingAgedCount))

	if result.DeadLetterCount > 0 || result.PendingAgedCount > 0 {
		logger.Component("mq.outbox_cleanup").Error(ctx, "dead-letter or aged pending outbox backlog detected",
			logger.Event("mq.outbox_cleanup.backlog_alert"),
			logger.Bool("alert", true),
			logger.String("outbox_service", serviceName),
			logger.Int64("dead_letter_count", result.DeadLetterCount),
			logger.Int64("pending_aged_count", result.PendingAgedCount),
			logger.Int64("alert_pending_age_seconds", int64(alertPendingAge.Seconds())),
		)
	}
	if result.DeletedSent > 0 {
		logger.Component("mq.outbox_cleanup").Info(ctx, "outbox cleanup completed",
			logger.Event("mq.outbox_cleanup.completed"),
			logger.String("outbox_service", serviceName),
			logger.Int64("deleted_sent", result.DeletedSent),
			logger.Int("batches", result.Batches),
			logger.Bool("truncated", result.Truncated),
			logger.Int64("dead_letter_count", result.DeadLetterCount),
			logger.Int64("pending_aged_count", result.PendingAgedCount),
		)
	}
	return result, nil
}
