package logic

import (
	"context"
	"fmt"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/riverqueue/river"
)

const (
	// EmailFlowCleanupTaskName 是邮箱认证流水过期清理任务在轻量内存调度器中的唯一任务名。
	EmailFlowCleanupTaskName = "auth-email-flow-cleanup"
	// EmailFlowCleanupRiverKind 是邮箱认证流水过期清理任务在 River（river_auth）中的唯一作业 Kind。
	EmailFlowCleanupRiverKind = "auth_email_flow_cleanup"
)

// EmailFlowCleanupArgs 定义邮箱认证流水过期清理周期作业的 River 参数载荷。
type EmailFlowCleanupArgs struct{}

// Kind 返回邮箱认证流水过期清理作业在 River 中的唯一 Kind 标识。
func (EmailFlowCleanupArgs) Kind() string {
	return EmailFlowCleanupRiverKind
}

// EmailFlowCleanupResult 记录单轮邮箱认证流水有界小批量清理统计。
type EmailFlowCleanupResult struct {
	// Deleted 本轮物理删除的已过期邮箱认证事务条数。
	Deleted int64
	// Batches 本轮执行的批次数量。
	Batches int
	// Truncated 表示是否触及单轮最大批次数上限（剩余过期记录留待下周期继续清理）。
	Truncated bool
}

// EmailFlowCleaner 负责按 idx_email_flow_expiry 索引有界小批量物理清理过期邮箱认证流水（blade_auth_email_flow）。
// 安全不变式：绝不删除未过期或宽限期内记录；严禁触碰不可变审计表 blade_auth_email_recovery。
type EmailFlowCleaner struct {
	svcCtx *svc.ServiceContext
}

// NewEmailFlowCleaner 创建邮箱认证流水过期清理执行器。
func NewEmailFlowCleaner(svcCtx *svc.ServiceContext) *EmailFlowCleaner {
	return &EmailFlowCleaner{svcCtx: svcCtx}
}

func (c *EmailFlowCleaner) now() time.Time {
	if c != nil && c.svcCtx != nil && c.svcCtx.SessionClock != nil {
		return c.svcCtx.SessionClock().Truncate(time.Second)
	}
	return time.Now().Truncate(time.Second)
}

// RunOnce 执行一轮有界小批量过期邮箱认证流水物理清理。
// 仅扫描并删除 blade_auth_email_flow 中 expires_at <= now - grace 的记录，严禁触碰 blade_auth_email_recovery。
func (c *EmailFlowCleaner) RunOnce(ctx context.Context) (EmailFlowCleanupResult, error) {
	var result EmailFlowCleanupResult
	if c == nil || c.svcCtx == nil || c.svcCtx.DB == nil {
		return result, nil
	}
	cfg := c.svcCtx.Config.Auth.EmailFlowCleanup
	if !cfg.IsEnabled() {
		return result, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}

	nowUnix := c.now().Unix()
	graceSeconds := int64(cfg.GracePeriod().Seconds())
	if graceSeconds < 0 {
		graceSeconds = 0
	}
	cutoff := nowUnix - graceSeconds
	batchSize := cfg.EffectiveBatchSize()
	maxBatches := cfg.EffectiveMaxBatches()
	crossCtx := tenant.WithCrossTenant(ctx)

	table := (model.EmailFlow{}).TableName()
	if !c.svcCtx.DB.WithContext(crossCtx).Migrator().HasTable(table) {
		return result, nil
	}

	// 通过显式 Table 跨租户扫描与删除技术临时表，避免 TenantPlugin 按单租户过滤遗漏其他租户的过期流水。
	for result.Batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		var keys []string
		if err := c.svcCtx.DB.WithContext(crossCtx).
			Table(table).
			Where("expires_at <= ?", cutoff).
			Order("expires_at ASC, key ASC").
			Limit(batchSize).
			Pluck("key", &keys).Error; err != nil {
			return result, fmt.Errorf("查询过期邮箱认证流水批次失败: %w", err)
		}
		if len(keys) == 0 {
			break
		}
		delTx := c.svcCtx.DB.WithContext(crossCtx).
			Table(table).
			Where("key IN ? AND expires_at <= ?", keys, cutoff).
			Delete(&struct{}{})
		if delTx.Error != nil {
			return result, fmt.Errorf("删除过期邮箱认证流水批次失败: %w", delTx.Error)
		}
		result.Deleted += delTx.RowsAffected
		result.Batches++

		if len(keys) < batchSize {
			break
		}
		if result.Batches == maxBatches {
			var probe []int64
			if err := c.svcCtx.DB.WithContext(crossCtx).
				Table(table).
				Where("expires_at <= ?", cutoff).
				Order("expires_at ASC").
				Limit(1).
				Pluck("expires_at", &probe).Error; err != nil {
				return result, fmt.Errorf("探测剩余过期邮箱认证流水失败: %w", err)
			}
			if len(probe) > 0 {
				result.Truncated = true
			}
		}
	}

	if result.Deleted > 0 {
		logger.Component("auth.email_flow_cleanup").Info(ctx, "auth email flow cleanup completed",
			logger.Event("auth.email_flow_cleanup.completed"),
			logger.Int64("cutoff", cutoff),
			logger.Int64("deleted", result.Deleted),
			logger.Int("batches", result.Batches),
			logger.Bool("truncated", result.Truncated),
		)
	}
	return result, nil
}

func emailFlowCleanupTimings(cfg config.EmailFlowCleanupConfig) (interval, timeout, uniquePeriod time.Duration) {
	interval = cfg.Interval()
	timeout = 5 * time.Minute
	if interval < timeout {
		timeout = interval
	}
	uniquePeriod = interval
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}
	return interval, timeout, uniquePeriod
}

// RegisterEmailFlowCleanupWorker 将无状态 EmailFlowCleaner.RunOnce 注册为共享 auth RiverRuntime（river_auth）的周期 Worker。
// 支持 RunOnStart=true、UniqueOpts 防重与任务超时控制；若数据库未初始化或清理开关关闭则返回 (false, nil)。
func RegisterEmailFlowCleanupWorker(rt *job.RiverRuntime, svcCtx *svc.ServiceContext) (bool, error) {
	if rt == nil || svcCtx == nil || svcCtx.DB == nil {
		return false, nil
	}
	cfg := svcCtx.Config.Auth.EmailFlowCleanup
	if !cfg.IsEnabled() {
		return false, nil
	}
	cleaner := NewEmailFlowCleaner(svcCtx)
	interval, timeout, uniquePeriod := emailFlowCleanupTimings(cfg)

	if err := job.AddRiverTask[EmailFlowCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return EmailFlowCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         EmailFlowCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}
