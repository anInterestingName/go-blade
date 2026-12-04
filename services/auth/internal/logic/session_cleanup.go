// Package logic 实现认证微服务的业务逻辑。
package logic

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

// BrowserSessionCleanupTaskName 是浏览器会话过期记录清理任务在 pkg/job 中的唯一任务名。
// 对应分布式互斥锁键为 blade:job:lock:auth-browser-session-cleanup。
const BrowserSessionCleanupTaskName = "auth-browser-session-cleanup"

// BrowserSessionCleanupResult 记录单轮清理删除的过期记录数量与是否触发批次上限截断。
type BrowserSessionCleanupResult struct {
	// DeletedSessions 本轮物理删除的已过期会话族条数。
	DeletedSessions int64
	// DeletedConsumed 本轮物理删除的已过期消费摘要条数。
	DeletedConsumed int64
	// SessionBatches 本轮清理会话表执行的批次数。
	SessionBatches int
	// ConsumedBatches 本轮清理已消费摘要表执行的批次数。
	ConsumedBatches int
	// Truncated 表示是否触及单轮最大批次数上限（剩余过期记录将在下个周期继续清理）。
	Truncated bool
}

// BrowserSessionCleaner 负责按绝对过期索引小批量物理清理过期浏览器会话与已消费摘要。
type BrowserSessionCleaner struct {
	svcCtx *svc.ServiceContext
}

// NewBrowserSessionCleaner 创建浏览器会话过期清理执行器。
func NewBrowserSessionCleaner(svcCtx *svc.ServiceContext) *BrowserSessionCleaner {
	return &BrowserSessionCleaner{svcCtx: svcCtx}
}

func (c *BrowserSessionCleaner) now() time.Time {
	if c.svcCtx != nil && c.svcCtx.SessionClock != nil {
		return c.svcCtx.SessionClock().Truncate(time.Second)
	}
	return time.Now().Truncate(time.Second)
}

// RunOnce 执行一轮有界小批量过期清理。
// 安全不变式：绝不删除未到期的正常会话、未到期的已撤销会话（revoked_at > 0 但 absolute_expires_at > now）
// 以及未到期的已消费摘要（expires_at > now）。无数据库或关闭清理开关时安全跳过。
func (c *BrowserSessionCleaner) RunOnce(ctx context.Context) (BrowserSessionCleanupResult, error) {
	var result BrowserSessionCleanupResult
	if c == nil || c.svcCtx == nil || c.svcCtx.DB == nil {
		return result, nil
	}
	cfg := c.svcCtx.Config.Auth.BrowserSessionCleanup
	if !cfg.IsEnabled() {
		return result, nil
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

	consumedDeleted, consumedBatches, consumedTruncated, err := c.cleanupConsumed(ctx, cutoff, batchSize, maxBatches)
	result.DeletedConsumed = consumedDeleted
	result.ConsumedBatches = consumedBatches
	result.Truncated = consumedTruncated
	if err != nil {
		if result.DeletedConsumed > 0 {
			logx.WithContext(ctx).Errorf(
				"[browser-session-cleanup] partial cleanup before error: cutoff=%d deleted_sessions=%d(%d batches) deleted_consumed=%d(%d batches) truncated=%t err=%v",
				cutoff, result.DeletedSessions, result.SessionBatches, result.DeletedConsumed, result.ConsumedBatches, result.Truncated, err,
			)
		}
		return result, err
	}

	sessionsDeleted, sessionBatches, sessionsTruncated, err := c.cleanupSessions(ctx, cutoff, batchSize, maxBatches)
	result.DeletedSessions = sessionsDeleted
	result.SessionBatches = sessionBatches
	result.Truncated = result.Truncated || sessionsTruncated
	if err != nil {
		if result.DeletedSessions > 0 || result.DeletedConsumed > 0 {
			logx.WithContext(ctx).Errorf(
				"[browser-session-cleanup] partial cleanup before error: cutoff=%d deleted_sessions=%d(%d batches) deleted_consumed=%d(%d batches) truncated=%t err=%v",
				cutoff, result.DeletedSessions, result.SessionBatches, result.DeletedConsumed, result.ConsumedBatches, result.Truncated, err,
			)
		}
		return result, err
	}

	if result.DeletedSessions > 0 || result.DeletedConsumed > 0 {
		logx.WithContext(ctx).Infof(
			"[browser-session-cleanup] cutoff=%d deleted_sessions=%d(%d batches) deleted_consumed=%d(%d batches) truncated=%t",
			cutoff, result.DeletedSessions, result.SessionBatches, result.DeletedConsumed, result.ConsumedBatches, result.Truncated,
		)
	}
	return result, nil
}

func (c *BrowserSessionCleaner) cleanupSessions(ctx context.Context, cutoff int64, batchSize, maxBatches int) (int64, int, bool, error) {
	var totalDeleted int64
	batches := 0
	truncated := false

	for batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return totalDeleted, batches, truncated, err
		}
		var ids []string
		if err := c.svcCtx.DB.WithContext(ctx).
			Model(&model.BrowserSession{}).
			Where("absolute_expires_at <= ?", cutoff).
			Order("absolute_expires_at ASC").
			Limit(batchSize).
			Pluck("id", &ids).Error; err != nil {
			return totalDeleted, batches, truncated, fmt.Errorf("查询过期浏览器会话批次失败: %w", err)
		}
		if len(ids) == 0 {
			break
		}
		tx := c.svcCtx.DB.WithContext(ctx).
			Where("id IN ? AND absolute_expires_at <= ?", ids, cutoff).
			Delete(&model.BrowserSession{})
		if tx.Error != nil {
			return totalDeleted, batches, truncated, fmt.Errorf("删除过期浏览器会话批次失败: %w", tx.Error)
		}
		totalDeleted += tx.RowsAffected
		batches++
		if len(ids) < batchSize {
			break
		}
		if batches == maxBatches {
			var probe []int64
			if err := c.svcCtx.DB.WithContext(ctx).
				Model(&model.BrowserSession{}).
				Where("absolute_expires_at <= ?", cutoff).
				Order("absolute_expires_at ASC").
				Limit(1).
				Pluck("absolute_expires_at", &probe).Error; err != nil {
				return totalDeleted, batches, truncated, fmt.Errorf("探测剩余过期浏览器会话失败: %w", err)
			}
			if len(probe) > 0 {
				truncated = true
			}
		}
	}
	return totalDeleted, batches, truncated, nil
}

type consumedKey struct {
	SessionID string
	Digest    string
}

func (c *BrowserSessionCleaner) cleanupConsumed(ctx context.Context, cutoff int64, batchSize, maxBatches int) (int64, int, bool, error) {
	var totalDeleted int64
	batches := 0
	truncated := false
	table := (model.ConsumedSessionCredential{}).TableName()

	for batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return totalDeleted, batches, truncated, err
		}
		var keys []consumedKey
		if err := c.svcCtx.DB.WithContext(ctx).
			Model(&model.ConsumedSessionCredential{}).
			Select("session_id", "digest").
			Where("expires_at <= ?", cutoff).
			Order("expires_at ASC").
			Limit(batchSize).
			Find(&keys).Error; err != nil {
			return totalDeleted, batches, truncated, fmt.Errorf("查询过期已消费会话摘要批次失败: %w", err)
		}
		if len(keys) == 0 {
			break
		}

		placeholders := make([]string, len(keys))
		args := make([]any, 0, 1+len(keys)*2)
		args = append(args, cutoff)
		for i, k := range keys {
			placeholders[i] = "(?, ?)"
			args = append(args, k.SessionID, k.Digest)
		}
		sqlStmt := fmt.Sprintf("DELETE FROM %s WHERE expires_at <= ? AND (session_id, digest) IN (%s)", table, strings.Join(placeholders, ", "))
		tx := c.svcCtx.DB.WithContext(ctx).Exec(sqlStmt, args...)
		if tx.Error != nil {
			return totalDeleted, batches, truncated, fmt.Errorf("删除过期已消费会话摘要批次失败: %w", tx.Error)
		}
		totalDeleted += tx.RowsAffected
		batches++
		if len(keys) < batchSize {
			break
		}
		if batches == maxBatches {
			var probe []int64
			if err := c.svcCtx.DB.WithContext(ctx).
				Model(&model.ConsumedSessionCredential{}).
				Where("expires_at <= ?", cutoff).
				Order("expires_at ASC").
				Limit(1).
				Pluck("expires_at", &probe).Error; err != nil {
				return totalDeleted, batches, truncated, fmt.Errorf("探测剩余过期已消费会话摘要失败: %w", err)
			}
			if len(probe) > 0 {
				truncated = true
			}
		}
	}
	return totalDeleted, batches, truncated, nil
}

// StartBrowserSessionCleanupScheduler 启动分布式浏览器会话过期清理调度器并接入优雅停机生命周期。
// 当数据库未初始化或配置显式关闭清理时安全跳过，返回 (nil, nil)。
func StartBrowserSessionCleanupScheduler(ctx context.Context, svcCtx *svc.ServiceContext, lc *lifecycle.Manager) (*job.Scheduler, error) {
	if svcCtx == nil || svcCtx.DB == nil {
		return nil, nil
	}
	cfg := svcCtx.Config.Auth.BrowserSessionCleanup
	if !cfg.IsEnabled() {
		return nil, nil
	}
	cleaner := NewBrowserSessionCleaner(svcCtx)
	interval := cfg.Interval()
	lockTTL := interval
	if lockTTL > 10*time.Minute {
		lockTTL = 10 * time.Minute
	}
	timeout := 5 * time.Minute
	if interval < timeout {
		timeout = interval
	}

	scheduler := job.NewScheduler()
	if err := scheduler.RegisterInterval(
		BrowserSessionCleanupTaskName,
		interval,
		func(taskCtx context.Context) error {
			_, err := cleaner.RunOnce(taskCtx)
			return err
		},
		job.WithDistributedLock(true, lockTTL),
		job.WithTimeout(timeout),
	); err != nil {
		return nil, err
	}
	scheduler.Start(ctx)
	if lc != nil {
		lc.Register("browser-session-cleanup-stop", lifecycle.PhaseBackgroundWorker, func(context.Context) error {
			scheduler.Stop()
			return nil
		})
	}
	return scheduler, nil
}
