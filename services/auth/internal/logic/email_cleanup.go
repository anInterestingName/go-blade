package logic

import (
	"context"
	"fmt"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/riverqueue/river"
)

const (
	// EmailCodeCleanupTaskName 是单次邮箱验证码过期清理任务在轻量内存调度器中的唯一任务名。
	EmailCodeCleanupTaskName = "auth-email-code-cleanup"
	// EmailCodeCleanupRiverKind 是单次邮箱验证码过期清理任务在 River（river_auth）中的唯一作业 Kind。
	EmailCodeCleanupRiverKind = "auth_email_code_cleanup"

	// EmailRateCleanupTaskName 是邮箱发送频控过期清理任务在轻量内存调度器中的唯一任务名。
	EmailRateCleanupTaskName = "auth-email-rate-cleanup"
	// EmailRateCleanupRiverKind 是邮箱发送频控过期清理任务在 River（river_auth）中的唯一作业 Kind。
	EmailRateCleanupRiverKind = "auth_email_rate_cleanup"
)

// EmailCodeCleanupArgs 定义单次邮箱验证码过期清理周期作业的 River 参数载荷。
type EmailCodeCleanupArgs struct{}

// Kind 返回单次邮箱验证码过期清理作业在 River 中的唯一 Kind 标识。
func (EmailCodeCleanupArgs) Kind() string {
	return EmailCodeCleanupRiverKind
}

// EmailRateCleanupArgs 定义邮箱发送频控过期清理周期作业的 River 参数载荷。
type EmailRateCleanupArgs struct{}

// Kind 返回邮箱发送频控过期清理作业在 River 中的唯一 Kind 标识。
func (EmailRateCleanupArgs) Kind() string {
	return EmailRateCleanupRiverKind
}

// EmailTableCleanupResult 记录单轮邮箱临时表有界小批量清理统计。
type EmailTableCleanupResult struct {
	// Deleted 本轮物理删除的过期记录条数。
	Deleted int64
	// Batches 本轮执行的批次数量。
	Batches int
	// Truncated 表示是否触及单轮最大批次数上限（剩余过期记录留待下周期继续清理）。
	Truncated bool
	// Skipped 表示因开关关闭、缺少依赖或数据表尚未迁移而安全跳过。
	Skipped bool
}

// EmailCodeCleaner 负责有界分批物理清理过期的单次邮箱验证码记录（blade_auth_email_code）。
type EmailCodeCleaner struct {
	svcCtx *svc.ServiceContext
}

// NewEmailCodeCleaner 创建单次邮箱验证码过期清理执行器。
func NewEmailCodeCleaner(svcCtx *svc.ServiceContext) *EmailCodeCleaner {
	return &EmailCodeCleaner{svcCtx: svcCtx}
}

// RunOnce 执行一轮有界小批量过期单次邮箱验证码物理清理。
func (c *EmailCodeCleaner) RunOnce(ctx context.Context) (EmailTableCleanupResult, error) {
	var result EmailTableCleanupResult
	if c == nil || c.svcCtx == nil || c.svcCtx.DB == nil || !c.svcCtx.Config.Auth.EmailCodeCleanup.IsEnabled() {
		result.Skipped = true
		return result, nil
	}
	cfg := c.svcCtx.Config.Auth.EmailCodeCleanup
	var cutoff int64
	result, cutoff, err := cleanupExpiredKeyTable(
		ctx,
		c.svcCtx,
		(model.EmailCode{}).TableName(),
		cfg.GracePeriod(),
		cfg.EffectiveBatchSize(),
		cfg.EffectiveMaxBatches(),
	)
	if err != nil {
		return result, err
	}
	if result.Deleted > 0 {
		logger.Component("auth.email_code_cleanup").Info(ctx, "auth email code cleanup completed",
			logger.Event("auth.email_code_cleanup.completed"),
			logger.Int64("cutoff", cutoff),
			logger.Int64("deleted", result.Deleted),
			logger.Int("batches", result.Batches),
			logger.Bool("truncated", result.Truncated),
		)
	}
	return result, nil
}

// EmailRateCleaner 负责有界分批物理清理过期的邮箱频控窗口记录（blade_auth_email_rate）。
type EmailRateCleaner struct {
	svcCtx *svc.ServiceContext
}

// NewEmailRateCleaner 创建邮箱频控窗口过期清理执行器。
func NewEmailRateCleaner(svcCtx *svc.ServiceContext) *EmailRateCleaner {
	return &EmailRateCleaner{svcCtx: svcCtx}
}

// RunOnce 执行一轮有界小批量过期邮箱频控窗口物理清理。
func (c *EmailRateCleaner) RunOnce(ctx context.Context) (EmailTableCleanupResult, error) {
	var result EmailTableCleanupResult
	if c == nil || c.svcCtx == nil || c.svcCtx.DB == nil || !c.svcCtx.Config.Auth.EmailRateCleanup.IsEnabled() {
		result.Skipped = true
		return result, nil
	}
	cfg := c.svcCtx.Config.Auth.EmailRateCleanup
	var cutoff int64
	result, cutoff, err := cleanupExpiredKeyTable(
		ctx,
		c.svcCtx,
		(model.EmailRate{}).TableName(),
		cfg.GracePeriod(),
		cfg.EffectiveBatchSize(),
		cfg.EffectiveMaxBatches(),
	)
	if err != nil {
		return result, err
	}
	if result.Deleted > 0 {
		logger.Component("auth.email_rate_cleanup").Info(ctx, "auth email rate cleanup completed",
			logger.Event("auth.email_rate_cleanup.completed"),
			logger.Int64("cutoff", cutoff),
			logger.Int64("deleted", result.Deleted),
			logger.Int("batches", result.Batches),
			logger.Bool("truncated", result.Truncated),
		)
	}
	return result, nil
}

func cleanupExpiredKeyTable(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	table string,
	grace time.Duration,
	batchSize int,
	maxBatches int,
) (EmailTableCleanupResult, int64, error) {
	var result EmailTableCleanupResult
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, 0, err
	}

	now := time.Now().Truncate(time.Second)
	if svcCtx.SessionClock != nil {
		now = svcCtx.SessionClock().Truncate(time.Second)
	}
	graceSeconds := int64(grace.Seconds())
	if graceSeconds < 0 {
		graceSeconds = 0
	}
	cutoff := now.Unix() - graceSeconds
	crossCtx := tenant.WithCrossTenant(ctx)

	if !svcCtx.DB.WithContext(crossCtx).Migrator().HasTable(table) {
		result.Skipped = true
		return result, cutoff, nil
	}

	for result.Batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return result, cutoff, err
		}
		var keys []string
		if err := svcCtx.DB.WithContext(crossCtx).
			Table(table).
			Where("expires_at <= ?", cutoff).
			Order("expires_at ASC, key ASC").
			Limit(batchSize).
			Pluck("key", &keys).Error; err != nil {
			return result, cutoff, fmt.Errorf("查询过期记录批次失败(%s): %w", table, err)
		}
		if len(keys) == 0 {
			break
		}

		delTx := svcCtx.DB.WithContext(crossCtx).
			Table(table).
			Where("key IN ? AND expires_at <= ?", keys, cutoff).
			Delete(&struct{}{})
		if delTx.Error != nil {
			return result, cutoff, fmt.Errorf("删除过期记录批次失败(%s): %w", table, delTx.Error)
		}
		result.Deleted += delTx.RowsAffected
		result.Batches++

		if len(keys) < batchSize {
			break
		}
		if result.Batches == maxBatches {
			var probe []int64
			if err := svcCtx.DB.WithContext(crossCtx).
				Table(table).
				Where("expires_at <= ?", cutoff).
				Order("expires_at ASC").
				Limit(1).
				Pluck("expires_at", &probe).Error; err != nil {
				return result, cutoff, fmt.Errorf("探测剩余过期记录失败(%s): %w", table, err)
			}
			if len(probe) > 0 {
				result.Truncated = true
			}
		}
	}

	return result, cutoff, nil
}

func authPeriodicTimings(interval time.Duration) (timeout, uniquePeriod time.Duration) {
	timeout = 5 * time.Minute
	if interval < timeout {
		timeout = interval
	}
	uniquePeriod = interval
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}
	return timeout, uniquePeriod
}

// RegisterEmailCodeCleanupWorker 将 EmailCodeCleaner.RunOnce 注册为共享 auth RiverRuntime（river_auth）周期 Worker。
func RegisterEmailCodeCleanupWorker(rt *job.RiverRuntime, svcCtx *svc.ServiceContext) (bool, error) {
	if rt == nil || svcCtx == nil || svcCtx.DB == nil {
		return false, nil
	}
	cfg := svcCtx.Config.Auth.EmailCodeCleanup
	if !cfg.IsEnabled() {
		return false, nil
	}
	cleaner := NewEmailCodeCleaner(svcCtx)
	interval := cfg.Interval()
	timeout, uniquePeriod := authPeriodicTimings(interval)

	if err := job.AddRiverTask[EmailCodeCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return EmailCodeCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         EmailCodeCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// RegisterEmailRateCleanupWorker 将 EmailRateCleaner.RunOnce 注册为共享 auth RiverRuntime（river_auth）周期 Worker。
func RegisterEmailRateCleanupWorker(rt *job.RiverRuntime, svcCtx *svc.ServiceContext) (bool, error) {
	if rt == nil || svcCtx == nil || svcCtx.DB == nil {
		return false, nil
	}
	cfg := svcCtx.Config.Auth.EmailRateCleanup
	if !cfg.IsEnabled() {
		return false, nil
	}
	cleaner := NewEmailRateCleaner(svcCtx)
	interval := cfg.Interval()
	timeout, uniquePeriod := authPeriodicTimings(interval)

	if err := job.AddRiverTask[EmailRateCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return EmailRateCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         EmailRateCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}
