// Package server 实现过期直传上传会话的周期性后台清理与孤立对象回收。
package server

import (
	"context"
	"errors"
	"time"

	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/resource/internal/model"
	"github.com/go-blade/services/resource/internal/svc"
	"gorm.io/gorm"
)

const (
	// UploadSessionCleanupTaskName 直传过期会话清理任务名称。
	UploadSessionCleanupTaskName = "resource-upload-session-cleanup"

	defaultUploadSessionCleanupInterval  = 5 * time.Minute
	defaultUploadSessionCleanupTimeout   = 2 * time.Minute
	defaultUploadSessionCleanupBatchSize = 50
	defaultUploadSessionCleanupGrace     = 30 * time.Second
)

// UploadSessionCleaner 周期扫描超过宽限期的过期 pending 上传会话，先原子 CAS 置为 expired(4)，再在事务外尽力清理远端对象。
type UploadSessionCleaner struct {
	svcCtx      *svc.ServiceContext
	batchSize   int
	gracePeriod time.Duration
	nowFunc     func() time.Time
}

// NewUploadSessionCleaner 构造过期上传会话清理器。
func NewUploadSessionCleaner(svcCtx *svc.ServiceContext) *UploadSessionCleaner {
	return &UploadSessionCleaner{
		svcCtx:      svcCtx,
		batchSize:   defaultUploadSessionCleanupBatchSize,
		gracePeriod: defaultUploadSessionCleanupGrace,
		nowFunc: func() time.Time {
			return time.Now().UTC()
		},
	}
}

// RunOnce 执行单批次过期会话清理，单次最多处理 batchSize（默认 50）条。
func (c *UploadSessionCleaner) RunOnce(ctx context.Context) (int64, error) {
	if c == nil || c.svcCtx == nil || c.svcCtx.DB == nil {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	limit := c.batchSize
	if limit <= 0 {
		limit = defaultUploadSessionCleanupBatchSize
	}
	grace := c.gracePeriod
	if grace < 0 {
		grace = defaultUploadSessionCleanupGrace
	}
	now := c.nowFunc().UTC()
	cutoff := now.Add(-grace)

	// 后台清理需跨租户扫描已过安全宽限期的 pending 会话，先原子 CAS 标记 expired(4) 再清理对象。
	scanCtx := tenant.WithCrossTenant(ctx)
	var expired []model.AttachUploadSession
	if err := c.svcCtx.DB.WithContext(scanCtx).
		Where("status = ? AND is_deleted = 0 AND expires_at < ?", uploadSessionStatusPending, cutoff).
		Order("expires_at asc, id asc").
		Limit(limit).
		Find(&expired).Error; err != nil {
		return 0, err
	}
	if len(expired) == 0 {
		return 0, nil
	}

	helper := NewResourceServer(c.svcCtx)
	var cleaned int64
	for _, sess := range expired {
		if err := ctx.Err(); err != nil {
			return cleaned, err
		}

		tCtx := tenant.WithTenant(ctx, sess.TenantID)
		markTime := c.nowFunc().UTC().Truncate(time.Millisecond)
		res := c.svcCtx.DB.WithContext(tCtx).Model(&model.AttachUploadSession{}).
			Where("id = ? AND tenant_id = ? AND status = ? AND is_deleted = 0 AND expires_at < ?", sess.ID, sess.TenantID, uploadSessionStatusPending, cutoff).
			Updates(map[string]any{
				"status":      uploadSessionStatusExpired,
				"update_time": markTime,
			})
		if res.Error != nil && !errors.Is(res.Error, gorm.ErrRecordNotFound) {
			logger.Component("resource.upload_cleaner").Error(tCtx, "mark upload session expired failed",
				logger.Event("resource.upload_cleaner.mark_expired.failed"),
				logger.Int64("upload_id", sess.ID.Int64()),
				logger.Err(res.Error),
			)
			continue
		}
		if res.RowsAffected != 1 {
			continue
		}
		cleaned++

		provider, _, resolveErr := helper.resolveSessionProviderDB(tCtx, c.svcCtx.DB, sess.StorageConfigID, sess.StorageFingerprint)
		if resolveErr != nil {
			logger.Component("resource.upload_cleaner").Warn(tCtx, "expired session storage unavailable, relying on bucket lifecycle",
				logger.Event("resource.upload_cleaner.resolve_provider.warn"),
				logger.Int64("upload_id", sess.ID.Int64()),
				logger.Err(resolveErr),
			)
			continue
		}
		if provider != nil {
			delCtx, cancel := context.WithTimeout(tCtx, 10*time.Second)
			delErr := provider.DeleteObject(delCtx, sess.ObjectKey)
			cancel()
			if delErr != nil && !isOSSNotFoundError(delErr) {
				logger.Component("resource.upload_cleaner").Warn(tCtx, "delete expired direct upload object failed, relying on bucket lifecycle",
					logger.Event("resource.upload_cleaner.delete_object.warn"),
					logger.Int64("upload_id", sess.ID.Int64()),
					logger.String("object_key", sess.ObjectKey),
					logger.Err(delErr),
				)
			}
		}
	}
	return cleaned, nil
}

// StartUploadSessionCleanup 启动由 lifecycle.Manager 托管的过期直传会话后台清理调度器。
func StartUploadSessionCleanup(ctx context.Context, svcCtx *svc.ServiceContext, lc *lifecycle.Manager) (*job.Scheduler, error) {
	if svcCtx == nil || svcCtx.DB == nil {
		return nil, nil
	}

	cleaner := NewUploadSessionCleaner(svcCtx)
	scheduler := job.NewScheduler()
	scheduler.SetServiceName("resource")
	if err := scheduler.RegisterInterval(
		UploadSessionCleanupTaskName,
		defaultUploadSessionCleanupInterval,
		func(taskCtx context.Context) error {
			_, err := cleaner.RunOnce(taskCtx)
			return err
		},
		job.WithDistributedLock(true, defaultUploadSessionCleanupInterval),
		job.WithTimeout(defaultUploadSessionCleanupTimeout),
	); err != nil {
		return nil, err
	}

	scheduler.Start(ctx)
	if lc != nil {
		lc.Register("resource-upload-session-cleanup-stop", lifecycle.PhaseBackgroundWorker, func(stopCtx context.Context) error {
			return scheduler.StopWithContext(stopCtx)
		})
	}
	return scheduler, nil
}
