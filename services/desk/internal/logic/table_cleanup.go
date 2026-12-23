// Package logic 实现协同工作台过期报表设计会话与已读闭环收件箱的有界分批清理任务。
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
	"github.com/go-blade/services/desk/internal/report"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/riverqueue/river"
	"gorm.io/gorm"
)

const (
	// ReportSessionCleanupRiverKind 是报表设计会话过期清理任务在 River（river_desk）中的唯一作业 Kind。
	ReportSessionCleanupRiverKind = "desk_report_design_session_cleanup"
	// ReportSessionCleanupTaskName 是报表设计会话过期清理任务在非 PostgreSQL 回退调度器中的任务名。
	ReportSessionCleanupTaskName = "desk-report-design-session-cleanup"

	// InboxCleanupRiverKind 是个人定向收件箱清理任务在 River（river_desk）中的唯一作业 Kind。
	InboxCleanupRiverKind = "desk_inbox_cleanup"
	// InboxCleanupTaskName 是个人定向收件箱清理任务在非 PostgreSQL 回退调度器中的任务名。
	InboxCleanupTaskName = "desk-inbox-cleanup"
)

// ReportSessionCleanupArgs 定义报表设计会话过期清理周期作业的 River 参数载荷。
type ReportSessionCleanupArgs struct{}

// Kind 返回报表设计会话过期清理作业在 River 中的唯一 Kind 标识。
func (ReportSessionCleanupArgs) Kind() string {
	return ReportSessionCleanupRiverKind
}

// InboxCleanupArgs 定义个人定向收件箱已读闭环条目清理周期作业的 River 参数载荷。
type InboxCleanupArgs struct{}

// Kind 返回个人定向收件箱清理作业在 River 中的唯一 Kind 标识。
func (InboxCleanupArgs) Kind() string {
	return InboxCleanupRiverKind
}

// TableCleanupResult 记录单轮有界分批物理清理的执行统计。
type TableCleanupResult struct {
	// Deleted 本轮物理删除的记录条数。
	Deleted int64
	// Batches 本轮执行的批次数量。
	Batches int
	// Truncated 表示是否触及单轮最大批次数上限且仍有剩余待清理记录。
	Truncated bool
	// Skipped 表示因开关关闭、缺少依赖或数据表尚未迁移而安全跳过。
	Skipped bool
}

// ReportSessionCleaner 负责按到期索引有界分批物理清理过期报表设计会话（blade_report_design_session）。
type ReportSessionCleaner struct {
	db    *gorm.DB
	cfg   config.ReportSessionCleanupConfig
	clock func() time.Time
}

// NewReportSessionCleaner 创建报表设计会话过期清理执行器；可选注入时钟函数用于单元测试边界断言。
func NewReportSessionCleaner(db *gorm.DB, cfg config.ReportSessionCleanupConfig, clock ...func() time.Time) *ReportSessionCleaner {
	var fn func() time.Time
	if len(clock) > 0 {
		fn = clock[0]
	}
	return &ReportSessionCleaner{
		db:    db,
		cfg:   cfg,
		clock: fn,
	}
}

func (c *ReportSessionCleaner) now() time.Time {
	if c != nil && c.clock != nil {
		return c.clock().UTC()
	}
	return time.Now().UTC()
}

// RunOnce 执行一轮有界小批量过期报表设计会话清理。
// 仅删除 expires_at <= now - grace 的已过期记录，绝不触碰未到期或宽限期内会话。
func (c *ReportSessionCleaner) RunOnce(ctx context.Context) (TableCleanupResult, error) {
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
	table := (report.Session{}).TableName()
	if !c.db.WithContext(crossCtx).Migrator().HasTable(table) {
		result.Skipped = true
		return result, nil
	}

	nowUnix := c.now().Truncate(time.Second).Unix()
	graceSeconds := int64(c.cfg.GracePeriod().Seconds())
	if graceSeconds < 0 {
		graceSeconds = 0
	}
	cutoff := nowUnix - graceSeconds
	batchSize := c.cfg.EffectiveBatchSize()
	maxBatches := c.cfg.EffectiveMaxBatches()

	for result.Batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		var digests []string
		if err := c.db.WithContext(crossCtx).
			Table(table).
			Where("expires_at <= ?", cutoff).
			Order("expires_at ASC, digest ASC").
			Limit(batchSize).
			Pluck("digest", &digests).Error; err != nil {
			return result, fmt.Errorf("查询过期报表设计会话批次失败: %w", err)
		}
		if len(digests) == 0 {
			break
		}

		delTx := c.db.WithContext(crossCtx).
			Table(table).
			Where("digest IN ? AND expires_at <= ?", digests, cutoff).
			Delete(&struct{}{})
		if delTx.Error != nil {
			return result, fmt.Errorf("删除过期报表设计会话批次失败: %w", delTx.Error)
		}
		result.Deleted += delTx.RowsAffected
		result.Batches++

		if len(digests) < batchSize {
			break
		}
		if result.Batches == maxBatches {
			var probe []int64
			if err := c.db.WithContext(crossCtx).
				Table(table).
				Where("expires_at <= ?", cutoff).
				Order("expires_at ASC").
				Limit(1).
				Pluck("expires_at", &probe).Error; err != nil {
				return result, fmt.Errorf("探测剩余过期报表设计会话失败: %w", err)
			}
			if len(probe) > 0 {
				result.Truncated = true
			}
		}
	}

	if result.Deleted > 0 {
		logger.Component("desk.report_session_cleanup").Info(ctx, "report design session cleanup completed",
			logger.Event("desk.report_session_cleanup.completed"),
			logger.Int64("cutoff", cutoff),
			logger.Int64("deleted", result.Deleted),
			logger.Int("batches", result.Batches),
			logger.Bool("truncated", result.Truncated),
		)
	}
	return result, nil
}

// InboxCleaner 负责有界分批清理过期的已读且非 OPEN 收件箱条目（blade_desk_inbox）。
// 安全不变式：严格保留全部未读（is_read = false）与待办（action_status = 'OPEN'）条目。
type InboxCleaner struct {
	db    *gorm.DB
	cfg   config.InboxCleanupConfig
	clock func() time.Time
}

// NewInboxCleaner 创建工作台收件箱历史清理执行器；可选注入时钟函数用于单元测试边界断言。
func NewInboxCleaner(db *gorm.DB, cfg config.InboxCleanupConfig, clock ...func() time.Time) *InboxCleaner {
	var fn func() time.Time
	if len(clock) > 0 {
		fn = clock[0]
	}
	return &InboxCleaner{
		db:    db,
		cfg:   cfg,
		clock: fn,
	}
}

func (c *InboxCleaner) now() time.Time {
	if c != nil && c.clock != nil {
		return c.clock().UTC()
	}
	return time.Now().UTC()
}

// RunOnce 执行一轮有界小批量收件箱历史清理。
// 仅删除 create_time <= cutoff AND is_read = true AND action_status <> 'OPEN' 的旧条目。
func (c *InboxCleaner) RunOnce(ctx context.Context) (TableCleanupResult, error) {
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
	table := (model.InboxItem{}).TableName()
	if !c.db.WithContext(crossCtx).Migrator().HasTable(table) {
		result.Skipped = true
		return result, nil
	}

	cutoff := c.now().Add(-c.cfg.Retention())
	batchSize := c.cfg.EffectiveBatchSize()
	maxBatches := c.cfg.EffectiveMaxBatches()
	const cond = "is_deleted = 0 AND is_read = true AND action_status <> 'OPEN' AND create_time <= ?"

	for result.Batches < maxBatches {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		var ids []int64
		if err := c.db.WithContext(crossCtx).
			Table(table).
			Where(cond, cutoff).
			Order("create_time ASC, id ASC").
			Limit(batchSize).
			Pluck("id", &ids).Error; err != nil {
			return result, fmt.Errorf("查询过期已读收件箱批次失败: %w", err)
		}
		if len(ids) == 0 {
			break
		}

		type tenantMaxSeq struct {
			TenantID string `gorm:"column:tenant_id"`
			MaxSeq   int64  `gorm:"column:max_seq"`
		}
		var tenantSeqs []tenantMaxSeq
		if c.db.WithContext(crossCtx).Migrator().HasColumn(&model.InboxItem{}, "sync_seq") {
			if err := c.db.WithContext(crossCtx).
				Table(table).
				Select("tenant_id, COALESCE(MAX(sync_seq), 0) AS max_seq").
				Where("id IN ? AND "+cond, ids, cutoff).
				Group("tenant_id").
				Scan(&tenantSeqs).Error; err != nil {
				return result, fmt.Errorf("查询待清理收件箱按租户最大 sync_seq 失败: %w", err)
			}
		}

		delTx := c.db.WithContext(crossCtx).
			Table(table).
			Where("id IN ? AND "+cond, ids, cutoff).
			Delete(&struct{}{})
		if delTx.Error != nil {
			return result, fmt.Errorf("删除过期已读收件箱批次失败: %w", delTx.Error)
		}
		if delTx.RowsAffected > 0 {
			for _, ts := range tenantSeqs {
				if ts.TenantID != "" && ts.MaxSeq > 0 {
					model.RecordInboxCleanupWatermark(ctx, ts.TenantID, ts.MaxSeq)
				}
			}
		}
		result.Deleted += delTx.RowsAffected
		result.Batches++

		if len(ids) < batchSize {
			break
		}
		if result.Batches == maxBatches {
			var probe []int64
			if err := c.db.WithContext(crossCtx).
				Table(table).
				Where(cond, cutoff).
				Order("create_time ASC, id ASC").
				Limit(1).
				Pluck("id", &probe).Error; err != nil {
				return result, fmt.Errorf("探测剩余过期已读收件箱失败: %w", err)
			}
			if len(probe) > 0 {
				result.Truncated = true
			}
		}
	}

	if result.Deleted > 0 {
		logger.Component("desk.inbox_cleanup").Info(ctx, "desk inbox cleanup completed",
			logger.Event("desk.inbox_cleanup.completed"),
			logger.Int64("deleted", result.Deleted),
			logger.Int("batches", result.Batches),
			logger.Bool("truncated", result.Truncated),
		)
	}
	return result, nil
}

func deskPeriodicTimings(interval time.Duration) (timeout, uniquePeriod time.Duration) {
	timeout = 5 * time.Minute
	if interval < timeout && interval >= 5*time.Second {
		timeout = interval
	}
	uniquePeriod = interval
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}
	return timeout, uniquePeriod
}

// RegisterReportSessionCleanupWorker 将 ReportSessionCleaner.RunOnce 注册为 RiverRuntime（river_desk）周期 Worker。
func RegisterReportSessionCleanupWorker(
	rt *job.RiverRuntime,
	svcCtx *svc.ServiceContext,
	clock ...func() time.Time,
) (bool, error) {
	if rt == nil || svcCtx == nil || svcCtx.DB == nil || !svcCtx.Config.ReportSessionCleanup.IsEnabled() {
		return false, nil
	}
	cfg := svcCtx.Config.ReportSessionCleanup
	cleaner := NewReportSessionCleaner(svcCtx.DB, cfg, clock...)
	interval := cfg.Interval()
	timeout, uniquePeriod := deskPeriodicTimings(interval)

	if err := job.AddRiverTask[ReportSessionCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return ReportSessionCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         ReportSessionCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// RegisterInboxCleanupWorker 将 InboxCleaner.RunOnce 注册为 RiverRuntime（river_desk）周期 Worker。
func RegisterInboxCleanupWorker(
	rt *job.RiverRuntime,
	svcCtx *svc.ServiceContext,
	clock ...func() time.Time,
) (bool, error) {
	if rt == nil || svcCtx == nil || svcCtx.DB == nil || !svcCtx.Config.InboxCleanup.IsEnabled() {
		return false, nil
	}
	cfg := svcCtx.Config.InboxCleanup
	cleaner := NewInboxCleaner(svcCtx.DB, cfg, clock...)
	interval := cfg.Interval()
	timeout, uniquePeriod := deskPeriodicTimings(interval)

	if err := job.AddRiverTask[InboxCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return InboxCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         InboxCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}
