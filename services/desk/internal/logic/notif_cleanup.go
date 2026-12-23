package logic

import (
	"context"
	"fmt"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/model"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/riverqueue/river"
	"gorm.io/gorm"
)

const (
	// NotifRetentionCleanupRiverKind 通知投递审计与终态事件记录留存清理作业 Kind。
	NotifRetentionCleanupRiverKind = "desk_notif_retention_cleanup"
	// NotifRetentionCleanupTaskName 非 PostgreSQL 回退调度器中的任务名。
	NotifRetentionCleanupTaskName = "desk-notif-retention-cleanup"
)

// NotifRetentionCleanupArgs 定义通知投递审计与事件记录留存清理作业参数。
type NotifRetentionCleanupArgs struct{}

// Kind 返回作业在 River 中的唯一 Kind。
func (NotifRetentionCleanupArgs) Kind() string {
	return NotifRetentionCleanupRiverKind
}

// NotifRetentionCleaner 有界分批清理过期的通知投递审计与终态事件记录。
// 保留策略：SENT/SUPPRESSED 默认 30 天，FAILED/DEAD_LETTER 默认 90 天，终态事件记录默认 30 天。
type NotifRetentionCleaner struct {
	db    *gorm.DB
	cfg   config.NotifRetentionCleanupConfig
	clock func() time.Time
}

// NewNotifRetentionCleaner 创建通知留存清理执行器。
func NewNotifRetentionCleaner(db *gorm.DB, cfg config.NotifRetentionCleanupConfig, clock ...func() time.Time) *NotifRetentionCleaner {
	var fn func() time.Time
	if len(clock) > 0 {
		fn = clock[0]
	}
	return &NotifRetentionCleaner{db: db, cfg: cfg, clock: fn}
}

func (c *NotifRetentionCleaner) now() time.Time {
	if c != nil && c.clock != nil {
		return c.clock().UTC()
	}
	return time.Now().UTC()
}

// RunOnce 执行一轮有界小批量清理。
func (c *NotifRetentionCleaner) RunOnce(ctx context.Context) (TableCleanupResult, error) {
	var result TableCleanupResult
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
	now := c.now()
	batchSize := c.cfg.EffectiveBatchSize()
	maxBatches := c.cfg.EffectiveMaxBatches()
	ranAny := false

	// 1. 清理 blade_notif_delivery（SENT/SUPPRESSED 默认 30d；FAILED/DEAD_LETTER 默认 90d）
	deliveryTable := (model.NotifDelivery{}).TableName()
	if c.db.WithContext(crossCtx).Migrator().HasTable(deliveryTable) {
		ranAny = true
		sentCutoff := now.Add(-c.cfg.SentRetention())
		delSent, batchesSent, truncSent, err := c.deleteBatchByQuery(
			crossCtx, deliveryTable,
			"is_deleted = 0 AND delivery_status IN ? AND create_time <= ?",
			[]any{[]string{model.NotifDeliverySent, model.NotifDeliverySuppressed}, sentCutoff},
			batchSize, maxBatches-result.Batches,
		)
		if err != nil {
			return result, fmt.Errorf("清理过期已送达/已抑制投递审计失败: %w", err)
		}
		result.Deleted += delSent
		result.Batches += batchesSent
		result.Truncated = result.Truncated || truncSent

		if result.Batches < maxBatches {
			dlCutoff := now.Add(-c.cfg.DeadLetterRetention())
			delDL, batchesDL, truncDL, err := c.deleteBatchByQuery(
				crossCtx, deliveryTable,
				"is_deleted = 0 AND delivery_status IN ? AND create_time <= ?",
				[]any{[]string{model.NotifDeliveryFailed, model.NotifDeliveryDeadLetter}, dlCutoff},
				batchSize, maxBatches-result.Batches,
			)
			if err != nil {
				return result, fmt.Errorf("清理过期失败/死信投递审计失败: %w", err)
			}
			result.Deleted += delDL
			result.Batches += batchesDL
			result.Truncated = result.Truncated || truncDL
		}
	}

	// 2. 清理 blade_notif_event_record（终态记录默认 30d）
	eventTable := (model.NotifEventRecord{}).TableName()
	if result.Batches < maxBatches && c.db.WithContext(crossCtx).Migrator().HasTable(eventTable) {
		ranAny = true
		eventCutoff := now.Add(-c.cfg.EventRetention())
		delEv, batchesEv, truncEv, err := c.deleteBatchByQuery(
			crossCtx, eventTable,
			"is_deleted = 0 AND dispatch_state IN ? AND create_time <= ?",
			[]any{[]string{model.NotifDispatchDispatched, model.NotifDispatchPartialFailed, model.NotifDispatchFailed}, eventCutoff},
			batchSize, maxBatches-result.Batches,
		)
		if err != nil {
			return result, fmt.Errorf("清理过期终态通知事件记录失败: %w", err)
		}
		result.Deleted += delEv
		result.Batches += batchesEv
		result.Truncated = result.Truncated || truncEv
	}

	// 3. 清理 blade_notif_digest_bucket（过期终态 SENT/FAILED 摘要桶默认 30d）
	digestTable := (model.NotifDigestBucket{}).TableName()
	if result.Batches < maxBatches && c.db.WithContext(crossCtx).Migrator().HasTable(digestTable) {
		ranAny = true
		digestCutoff := now.Add(-c.cfg.EventRetention())
		delDig, batchesDig, truncDig, err := c.deleteBatchByQuery(
			crossCtx, digestTable,
			"is_deleted = 0 AND bucket_state IN ? AND create_time <= ?",
			[]any{[]string{model.DigestStateSent, model.DigestStateFailed}, digestCutoff},
			batchSize, maxBatches-result.Batches,
		)
		if err != nil {
			return result, fmt.Errorf("清理过期终态通知摘要桶失败: %w", err)
		}
		result.Deleted += delDig
		result.Batches += batchesDig
		result.Truncated = result.Truncated || truncDig
	}

	if !ranAny {
		result.Skipped = true
		return result, nil
	}
	if result.Deleted > 0 {
		logger.Component("desk.notif_retention_cleanup").Info(ctx, "notification retention cleanup completed",
			logger.Event("desk.notif_retention_cleanup.completed"),
			logger.Int64("deleted", result.Deleted),
			logger.Int("batches", result.Batches),
			logger.Bool("truncated", result.Truncated),
		)
	}
	return result, nil
}

func (c *NotifRetentionCleaner) deleteBatchByQuery(
	ctx context.Context,
	table string,
	whereSQL string,
	args []any,
	batchSize int,
	remainingBatches int,
) (deleted int64, batches int, truncated bool, err error) {
	if remainingBatches <= 0 {
		return 0, 0, false, nil
	}
	for batches < remainingBatches {
		if err = ctx.Err(); err != nil {
			return deleted, batches, truncated, err
		}
		var ids []int64
		if err = c.db.WithContext(ctx).
			Table(table).
			Where(whereSQL, args...).
			Order("create_time ASC, id ASC").
			Limit(batchSize).
			Pluck("id", &ids).Error; err != nil {
			return deleted, batches, truncated, err
		}
		if len(ids) == 0 {
			break
		}
		delArgs := append([]any{ids}, args...)
		delTx := c.db.WithContext(ctx).
			Table(table).
			Where("id IN ? AND "+whereSQL, delArgs...).
			Delete(&struct{}{})
		if delTx.Error != nil {
			return deleted, batches, truncated, delTx.Error
		}
		deleted += delTx.RowsAffected
		batches++
		if len(ids) < batchSize {
			break
		}
		if batches == remainingBatches {
			var probe []int64
			if err = c.db.WithContext(ctx).
				Table(table).
				Where(whereSQL, args...).
				Limit(1).
				Pluck("id", &probe).Error; err != nil {
				return deleted, batches, truncated, err
			}
			if len(probe) > 0 {
				truncated = true
			}
		}
	}
	return deleted, batches, truncated, nil
}

// RegisterNotifRetentionCleanupWorker 将 NotifRetentionCleaner 注册到 river_desk default 队列。
func RegisterNotifRetentionCleanupWorker(
	rt *job.RiverRuntime,
	svcCtx *svc.ServiceContext,
	clock ...func() time.Time,
) (bool, error) {
	if rt == nil || svcCtx == nil || svcCtx.DB == nil || !svcCtx.Config.NotifRetentionCleanup.IsEnabled() {
		return false, nil
	}
	cfg := svcCtx.Config.NotifRetentionCleanup
	cleaner := NewNotifRetentionCleaner(svcCtx.DB, cfg, clock...)
	interval := cfg.Interval()
	timeout, uniquePeriod := deskPeriodicTimings(interval)

	if err := job.AddRiverTask[NotifRetentionCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}
	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return NotifRetentionCleanupArgs{}, &river.InsertOpts{
			Queue:       river.QueueDefault,
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         NotifRetentionCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}
