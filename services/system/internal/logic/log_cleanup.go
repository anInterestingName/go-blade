// Package logic 实现系统微服务的后台清理与领域辅助逻辑。
package logic

import (
	"context"
	"fmt"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/config"
	"github.com/riverqueue/river"
	"gorm.io/gorm"
)

const (
	// LogRetentionCleanupRiverKind 是系统日志留存清理任务在 River（river_system）中的唯一作业 Kind。
	LogRetentionCleanupRiverKind = "system_log_retention_cleanup"

	tableLogAPI          = "blade_log_api"
	tableMailDeliveryLog = "blade_mail_delivery_log"
	tableLogError        = "blade_log_error"
	tableLogUsual        = "blade_log_usual"
)

var logCleanupLogger = logger.Component("system.log_cleanup")

// LogRetentionCleanupArgs 定义系统日志留存清理周期作业的 River 参数载荷。
type LogRetentionCleanupArgs struct{}

// Kind 返回系统日志留存清理作业在 River 中的唯一 Kind 标识。
func (LogRetentionCleanupArgs) Kind() string {
	return LogRetentionCleanupRiverKind
}

// TableCleanupStats 记录单张日志表在本轮有界小批量清理中的执行统计。
type TableCleanupStats struct {
	// Deleted 本轮物理删除的过期日志条数。
	Deleted int64
	// Batches 本轮执行的批次数量。
	Batches int
	// Truncated 表示是否触及 MaxBatchesPerRun 上限且仍有剩余过期记录待下周期继续清理。
	Truncated bool
	// Skipped 表示该表因保留天数 <=0 或数据表尚未迁移而安全跳过。
	Skipped bool
}

// LogRetentionCleanupResult 汇总四张系统日志表的单轮留存清理统计。
type LogRetentionCleanupResult struct {
	// APILog 对应 blade_log_api 的清理统计。
	APILog TableCleanupStats
	// MailDeliveryLog 对应 blade_mail_delivery_log 的清理统计。
	MailDeliveryLog TableCleanupStats
	// ErrorLog 对应 blade_log_error 的清理统计。
	ErrorLog TableCleanupStats
	// UsualLog 对应 blade_log_usual 的清理统计。
	UsualLog TableCleanupStats
}

// LogRetentionCleaner 是面向系统审计、邮件投递、异常与通用运行日志表的无状态有界分批留存清理器。
// 遵循合规审慎原则：仅在 cfg.IsEnabled() 为 true 时执行；清理每张表前先通过 Migrator().HasTable 校验，
// 并按时间索引小批量按主键分批物理删除，绝不执行无界全表 DELETE。
type LogRetentionCleaner struct {
	db    *gorm.DB
	cfg   config.LogRetentionCleanupConfig
	clock func() time.Time
}

// NewLogRetentionCleaner 创建无状态日志留存清理器；可选注入时钟函数用于单元测试边界断言。
func NewLogRetentionCleaner(db *gorm.DB, cfg config.LogRetentionCleanupConfig, clock ...func() time.Time) *LogRetentionCleaner {
	var fn func() time.Time
	if len(clock) > 0 {
		fn = clock[0]
	}
	return &LogRetentionCleaner{
		db:    db,
		cfg:   cfg,
		clock: fn,
	}
}

func (c *LogRetentionCleaner) now() time.Time {
	if c != nil && c.clock != nil {
		return c.clock().UTC()
	}
	return time.Now().UTC()
}

// RunOnce 执行一轮四张日志表的有界小批量留存清理。
// 当未初始化 DB 或配置未显式开启（默认 Enabled=false）时安全返回零统计与 nil 错误。
func (c *LogRetentionCleaner) RunOnce(ctx context.Context) (LogRetentionCleanupResult, error) {
	var result LogRetentionCleanupResult
	if c == nil || c.db == nil || !c.cfg.IsEnabled() {
		return result, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}

	now := c.now()
	batchSize := c.cfg.EffectiveBatchSize()
	maxBatches := c.cfg.EffectiveMaxBatches()
	crossCtx := tenant.WithCrossTenant(ctx)

	var err error
	if result.APILog, err = c.cleanupTable(crossCtx, tableLogAPI, "created_at", c.cfg.EffectiveAPILogRetentionDays(), now, batchSize, maxBatches); err != nil {
		return result, err
	}
	if result.MailDeliveryLog, err = c.cleanupTable(crossCtx, tableMailDeliveryLog, "create_time", c.cfg.EffectiveMailDeliveryLogRetentionDays(), now, batchSize, maxBatches); err != nil {
		return result, err
	}
	if result.ErrorLog, err = c.cleanupTable(crossCtx, tableLogError, "created_at", c.cfg.EffectiveErrorLogRetentionDays(), now, batchSize, maxBatches); err != nil {
		return result, err
	}
	if result.UsualLog, err = c.cleanupTable(crossCtx, tableLogUsual, "create_time", c.cfg.EffectiveUsualLogRetentionDays(), now, batchSize, maxBatches); err != nil {
		return result, err
	}

	if result.APILog.Deleted > 0 || result.MailDeliveryLog.Deleted > 0 || result.ErrorLog.Deleted > 0 || result.UsualLog.Deleted > 0 {
		logCleanupLogger.Info(ctx, "log retention cleanup completed",
			logger.Event("system.log_cleanup.completed"),
			logger.Int64("api_deleted", result.APILog.Deleted),
			logger.Int("api_batches", result.APILog.Batches),
			logger.Bool("api_truncated", result.APILog.Truncated),
			logger.Int64("mail_deleted", result.MailDeliveryLog.Deleted),
			logger.Int("mail_batches", result.MailDeliveryLog.Batches),
			logger.Bool("mail_truncated", result.MailDeliveryLog.Truncated),
			logger.Int64("error_deleted", result.ErrorLog.Deleted),
			logger.Int("error_batches", result.ErrorLog.Batches),
			logger.Bool("error_truncated", result.ErrorLog.Truncated),
			logger.Int64("usual_deleted", result.UsualLog.Deleted),
			logger.Int("usual_batches", result.UsualLog.Batches),
			logger.Bool("usual_truncated", result.UsualLog.Truncated),
		)
	}
	return result, nil
}

func (c *LogRetentionCleaner) cleanupTable(
	ctx context.Context,
	table string,
	timeCol string,
	retentionDays int,
	now time.Time,
	batchSize int,
	maxBatches int,
) (TableCleanupStats, error) {
	var stats TableCleanupStats
	if retentionDays <= 0 {
		stats.Skipped = true
		return stats, nil
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if !c.db.WithContext(ctx).Migrator().HasTable(table) {
		stats.Skipped = true
		return stats, nil
	}

	cutoff := now.Add(-time.Duration(retentionDays) * 24 * time.Hour)
	whereTime := timeCol + " <= ?"
	orderBy := timeCol + " ASC, id ASC"

	for stats.Batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		var ids []int64
		if err := c.db.WithContext(ctx).
			Table(table).
			Where(whereTime, cutoff).
			Order(orderBy).
			Limit(batchSize).
			Pluck("id", &ids).Error; err != nil {
			return stats, fmt.Errorf("查询过期日志批次失败(%s): %w", table, err)
		}
		if len(ids) == 0 {
			break
		}

		delTx := c.db.WithContext(ctx).
			Table(table).
			Where("id IN ? AND "+whereTime, ids, cutoff).
			Delete(&struct{}{})
		if delTx.Error != nil {
			return stats, fmt.Errorf("删除过期日志批次失败(%s): %w", table, delTx.Error)
		}
		stats.Deleted += delTx.RowsAffected
		stats.Batches++

		if len(ids) < batchSize {
			break
		}
		if stats.Batches == maxBatches {
			var probe []int64
			if err := c.db.WithContext(ctx).
				Table(table).
				Where(whereTime, cutoff).
				Order(orderBy).
				Limit(1).
				Pluck("id", &probe).Error; err != nil {
				return stats, fmt.Errorf("探测剩余过期日志失败(%s): %w", table, err)
			}
			if len(probe) > 0 {
				stats.Truncated = true
			}
		}
	}
	return stats, nil
}

// RegisterLogRetentionCleanupWorker 将日志留存清理器注册为 RiverRuntime（river_system）周期 Worker。
// 当配置未显式开启（Enabled 默认为 false）或 rt/db 为 nil 时安全跳过并返回 (false, nil)。
func RegisterLogRetentionCleanupWorker(
	rt *job.RiverRuntime,
	db *gorm.DB,
	cfg config.LogRetentionCleanupConfig,
	clock ...func() time.Time,
) (bool, error) {
	if rt == nil || db == nil || !cfg.IsEnabled() {
		return false, nil
	}

	cleaner := NewLogRetentionCleaner(db, cfg, clock...)
	timeout := 10 * time.Minute
	if cfg.UsesIntervalSchedule() {
		if interval := cfg.Interval(); interval < timeout {
			timeout = interval
		}
	}

	if err := job.AddRiverTask[LogRetentionCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	uniquePeriod := time.Hour
	if cfg.UsesIntervalSchedule() {
		if interval := cfg.Interval(); interval < uniquePeriod {
			uniquePeriod = interval
		}
	}
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}

	ctor := func() (river.JobArgs, *river.InsertOpts) {
		return LogRetentionCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}
	opts := &job.PeriodicJobOptions{
		ID:         LogRetentionCleanupRiverKind,
		RunOnStart: false,
	}

	if cfg.UsesIntervalSchedule() {
		if err := rt.AddPeriodicInterval(cfg.Interval(), ctor, opts); err != nil {
			return false, err
		}
		return true, nil
	}
	if err := rt.AddPeriodicCron(cfg.EffectiveCronSpec(), ctor, opts); err != nil {
		return false, err
	}
	return true, nil
}
