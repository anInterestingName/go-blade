// Package logic 实现认证微服务的业务逻辑。
package logic

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/services/auth/internal/config"
	"github.com/go-blade/services/auth/internal/model"
	"github.com/go-blade/services/auth/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
)

const (
	// BrowserSessionCleanupTaskName 是浏览器会话过期记录清理任务在轻量内存调度器中的唯一任务名。
	// 对应分布式互斥锁键为 blade:job:lock:auth-browser-session-cleanup。
	BrowserSessionCleanupTaskName = "auth-browser-session-cleanup"
	// BrowserSessionCleanupRiverKind 是浏览器会话过期清理任务在 River（river_auth）中的唯一作业 Kind。
	BrowserSessionCleanupRiverKind = "auth_browser_session_cleanup"
)

// BrowserSessionCleanupArgs 定义浏览器会话过期清理周期作业的 River 参数载荷。
type BrowserSessionCleanupArgs struct{}

// Kind 返回浏览器会话过期清理作业在 River 中的唯一 Kind 标识。
func (BrowserSessionCleanupArgs) Kind() string {
	return BrowserSessionCleanupRiverKind
}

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
			logger.Component("auth.session_cleanup").Error(ctx, "browser session cleanup partial failure",
				logger.Event("auth.session_cleanup.partial_failed"),
				logger.Int64("cutoff", cutoff),
				logger.Int64("deleted_sessions", result.DeletedSessions),
				logger.Int("session_batches", result.SessionBatches),
				logger.Int64("deleted_consumed", result.DeletedConsumed),
				logger.Int("consumed_batches", result.ConsumedBatches),
				logger.Bool("truncated", result.Truncated),
				logger.Err(err),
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
			logger.Component("auth.session_cleanup").Error(ctx, "browser session cleanup partial failure",
				logger.Event("auth.session_cleanup.partial_failed"),
				logger.Int64("cutoff", cutoff),
				logger.Int64("deleted_sessions", result.DeletedSessions),
				logger.Int("session_batches", result.SessionBatches),
				logger.Int64("deleted_consumed", result.DeletedConsumed),
				logger.Int("consumed_batches", result.ConsumedBatches),
				logger.Bool("truncated", result.Truncated),
				logger.Err(err),
			)
		}
		return result, err
	}

	if result.DeletedSessions > 0 || result.DeletedConsumed > 0 {
		logger.Component("auth.session_cleanup").Info(ctx, "browser session cleanup completed",
			logger.Event("auth.session_cleanup.completed"),
			logger.Int64("cutoff", cutoff),
			logger.Int64("deleted_sessions", result.DeletedSessions),
			logger.Int("session_batches", result.SessionBatches),
			logger.Int64("deleted_consumed", result.DeletedConsumed),
			logger.Int("consumed_batches", result.ConsumedBatches),
			logger.Bool("truncated", result.Truncated),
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

func browserSessionCleanupTimings(cfg config.BrowserSessionCleanupConfig) (interval, timeout, uniquePeriod time.Duration) {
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

// HasEnabledAuthBackgroundJobs 返回当前 auth 配置是否启用了至少一项需要 River 周期调度的后台任务。
func HasEnabledAuthBackgroundJobs(cfg config.Config) bool {
	return cfg.Auth.BrowserSessionCleanup.IsEnabled() ||
		cfg.Auth.EmailFlowCleanup.IsEnabled() ||
		cfg.Auth.EmailCodeCleanup.IsEnabled() ||
		cfg.Auth.EmailRateCleanup.IsEnabled()
}

// RegisterBrowserSessionCleanupWorker 将无状态 BrowserSessionCleaner.RunOnce 注册为 RiverRuntime 周期 Worker。
// 支持 RunOnStart=true、UniqueOpts 防重与任务超时控制；若数据库未初始化或清理开关关闭则返回 (false, nil)。
func RegisterBrowserSessionCleanupWorker(rt *job.RiverRuntime, svcCtx *svc.ServiceContext) (bool, error) {
	if rt == nil || svcCtx == nil || svcCtx.DB == nil {
		return false, nil
	}
	cfg := svcCtx.Config.Auth.BrowserSessionCleanup
	if !cfg.IsEnabled() {
		return false, nil
	}
	cleaner := NewBrowserSessionCleaner(svcCtx)
	interval, timeout, uniquePeriod := browserSessionCleanupTimings(cfg)

	if err := job.AddRiverTask[BrowserSessionCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return BrowserSessionCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         BrowserSessionCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// AuthRiverRegistrar 定义向 auth 服务共享 RiverRuntime 注册周期 Worker 的扩展回调。
// 后续新增 auth 周期清理器（如邮箱认证流水清理）可通过该契约挂接到同一 RiverRuntime。
type AuthRiverRegistrar func(rt *job.RiverRuntime, svcCtx *svc.ServiceContext) (bool, error)

// AuthBackgroundJobs 持有 auth 服务后台周期任务运行时句柄。
// PostgreSQL 生产路径由共享 RiverRuntime 驱动；离线夹具或 SQLite 单测安全回退至轻量内存 Scheduler。
type AuthBackgroundJobs struct {
	// River 为 PostgreSQL 路径启动的共享 RiverRuntime（回退模式下为 nil）。
	River *job.RiverRuntime
	// Fallback 为非 PostgreSQL 或未提供独立 PGX 池时的轻量兼容调度器（River 模式下为 nil）。
	Fallback *job.Scheduler
}

// StopAndCancel 停止已启动的后台周期任务运行时并在 ctx 预算内主动取消在途任务。
func (b *AuthBackgroundJobs) StopAndCancel(ctx context.Context) error {
	if b == nil {
		return nil
	}
	if b.River != nil {
		return b.River.StopAndCancel(ctx)
	}
	if b.Fallback != nil {
		return b.Fallback.StopWithContext(ctx)
	}
	return nil
}

type authBackgroundOptions struct {
	extraRegistrars   []AuthRiverRegistrar
	testOnly          bool
	metricsCollector  *metrics.Collector
	logger            *slog.Logger
	fetchCooldown     time.Duration
	fetchPollInterval time.Duration
}

// AuthBackgroundOption 定义 StartAuthBackgroundJobs 的可选配置函数。
type AuthBackgroundOption func(*authBackgroundOptions)

// WithAuthRiverRegistrars 追加需要注册到同一 auth RiverRuntime 的额外周期 Worker 注册器。
func WithAuthRiverRegistrars(registrars ...AuthRiverRegistrar) AuthBackgroundOption {
	return func(o *authBackgroundOptions) {
		for _, reg := range registrars {
			if reg != nil {
				o.extraRegistrars = append(o.extraRegistrars, reg)
			}
		}
	}
}

// WithAuthRiverTestOnly 启用 River 测试模式（关闭维护服务随机启动抖动），仅限测试使用。
func WithAuthRiverTestOnly(testOnly bool) AuthBackgroundOption {
	return func(o *authBackgroundOptions) {
		o.testOnly = testOnly
	}
}

// WithAuthRiverMetrics 为 auth RiverRuntime 注入自定义 Prometheus Collector（主要用于测试隔离）。
func WithAuthRiverMetrics(collector *metrics.Collector) AuthBackgroundOption {
	return func(o *authBackgroundOptions) {
		o.metricsCollector = collector
	}
}

// WithAuthRiverLogger 为 auth RiverRuntime 注入自定义 slog 日志记录器。
func WithAuthRiverLogger(l *slog.Logger) AuthBackgroundOption {
	return func(o *authBackgroundOptions) {
		o.logger = l
	}
}

// WithAuthRiverFetchTimings 为 auth RiverRuntime 覆写队列拉取冷却与轮询兜底间隔（主要用于集成测试加速）。
func WithAuthRiverFetchTimings(cooldown, pollInterval time.Duration) AuthBackgroundOption {
	return func(o *authBackgroundOptions) {
		o.fetchCooldown = cooldown
		o.fetchPollInterval = pollInterval
	}
}

// StartAuthBackgroundJobs 统一启动 auth 服务的后台周期任务运行时并接入优雅停机生命周期。
// 当使用 PostgreSQL 且提供了独立 PGX 连接池时，使用共享 RiverRuntime（默认 Schema `river_auth`）并在
// lifecycle.PhaseBackgroundWorker 注册 StopAndCancel；当使用非 PostgreSQL（如 SQLite 单测）或未传入 PGX 池时，
// 安全回退到轻量内存 pkg/job.Scheduler（使用 StopWithContext 取消在途任务）。
func StartAuthBackgroundJobs(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	pool *pgxpool.Pool,
	lc *lifecycle.Manager,
	opts ...AuthBackgroundOption,
) (*AuthBackgroundJobs, error) {
	if svcCtx == nil || svcCtx.DB == nil {
		return &AuthBackgroundJobs{}, nil
	}

	var resolved authBackgroundOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}

	isPostgres := svcCtx.DB.Dialector != nil && svcCtx.DB.Dialector.Name() == database.DriverPostgres
	if !isPostgres || pool == nil {
		sched, err := startAuthFallbackScheduler(ctx, svcCtx, lc)
		if err != nil {
			return nil, err
		}
		return &AuthBackgroundJobs{Fallback: sched}, nil
	}

	rt, err := job.NewRiverRuntime(pool, job.RiverRuntimeConfig{
		Schema:            svcCtx.Config.River.EffectiveSchema(),
		ServiceName:       "auth",
		Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: svcCtx.Config.River.EffectiveMaxWorkers()}},
		FetchCooldown:     resolved.fetchCooldown,
		FetchPollInterval: resolved.fetchPollInterval,
		Metrics:           resolved.metricsCollector,
		Logger:            resolved.logger,
		TestOnly:          resolved.testOnly,
	})
	if err != nil {
		return nil, err
	}

	registrars := make([]AuthRiverRegistrar, 0, 4+len(resolved.extraRegistrars))
	registrars = append(registrars,
		RegisterBrowserSessionCleanupWorker,
		RegisterEmailFlowCleanupWorker,
		RegisterEmailCodeCleanupWorker,
		RegisterEmailRateCleanupWorker,
	)
	registrars = append(registrars, resolved.extraRegistrars...)

	registeredCount := 0
	for _, reg := range registrars {
		ok, regErr := reg(rt, svcCtx)
		if regErr != nil {
			return nil, regErr
		}
		if ok {
			registeredCount++
		}
	}
	if registeredCount == 0 {
		return &AuthBackgroundJobs{}, nil
	}

	if err := rt.Start(ctx); err != nil {
		return nil, err
	}
	if lc != nil {
		lc.Register("auth-river-runtime-stop", lifecycle.PhaseBackgroundWorker, func(shutdownCtx context.Context) error {
			return rt.StopAndCancel(shutdownCtx)
		})
	}
	return &AuthBackgroundJobs{River: rt}, nil
}

// StartBrowserSessionCleanupScheduler 启动轻量兼容浏览器会话过期清理调度器并接入优雅停机生命周期。
// 保留用于非 PostgreSQL（如 SQLite 单测）或未配置独立 PGX 池的回退路径；数据库未初始化或开关关闭时返回 (nil, nil)。
func StartBrowserSessionCleanupScheduler(ctx context.Context, svcCtx *svc.ServiceContext, lc *lifecycle.Manager) (*job.Scheduler, error) {
	if svcCtx == nil || svcCtx.DB == nil {
		return nil, nil
	}
	cfg := svcCtx.Config.Auth.BrowserSessionCleanup
	if !cfg.IsEnabled() {
		return nil, nil
	}
	cleaner := NewBrowserSessionCleaner(svcCtx)
	interval, timeout, _ := browserSessionCleanupTimings(cfg)
	lockTTL := interval
	if lockTTL > 10*time.Minute {
		lockTTL = 10 * time.Minute
	}

	scheduler := job.NewScheduler()
	scheduler.SetServiceName("auth")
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
		lc.Register("browser-session-cleanup-stop", lifecycle.PhaseBackgroundWorker, func(stopCtx context.Context) error {
			return scheduler.StopWithContext(stopCtx)
		})
	}
	return scheduler, nil
}

// startAuthFallbackScheduler 在非 PostgreSQL（如 SQLite 单测）或未提供 PGX 池时，
// 按配置在同一轻量兼容 Scheduler 中挂载已开启的浏览器会话与邮箱认证流水清理任务。
func startAuthFallbackScheduler(ctx context.Context, svcCtx *svc.ServiceContext, lc *lifecycle.Manager) (*job.Scheduler, error) {
	if svcCtx == nil || svcCtx.DB == nil {
		return nil, nil
	}
	sessionEnabled := svcCtx.Config.Auth.BrowserSessionCleanup.IsEnabled()
	emailEnabled := svcCtx.Config.Auth.EmailFlowCleanup.IsEnabled()
	emailCodeEnabled := svcCtx.Config.Auth.EmailCodeCleanup.IsEnabled()
	emailRateEnabled := svcCtx.Config.Auth.EmailRateCleanup.IsEnabled()
	if !sessionEnabled && !emailEnabled && !emailCodeEnabled && !emailRateEnabled {
		return nil, nil
	}

	scheduler := job.NewScheduler()
	scheduler.SetServiceName("auth")

	if sessionEnabled {
		cleaner := NewBrowserSessionCleaner(svcCtx)
		interval, timeout, _ := browserSessionCleanupTimings(svcCtx.Config.Auth.BrowserSessionCleanup)
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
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
	}

	if emailEnabled {
		emailCleaner := NewEmailFlowCleaner(svcCtx)
		interval, timeout, _ := emailFlowCleanupTimings(svcCtx.Config.Auth.EmailFlowCleanup)
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
		if err := scheduler.RegisterInterval(
			EmailFlowCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := emailCleaner.RunOnce(taskCtx)
				return err
			},
			job.WithDistributedLock(true, lockTTL),
			job.WithTimeout(timeout),
		); err != nil {
			return nil, err
		}
	}

	if emailCodeEnabled {
		codeCleaner := NewEmailCodeCleaner(svcCtx)
		interval := svcCtx.Config.Auth.EmailCodeCleanup.Interval()
		timeout, _ := authPeriodicTimings(interval)
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
		if err := scheduler.RegisterInterval(
			EmailCodeCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := codeCleaner.RunOnce(taskCtx)
				return err
			},
			job.WithDistributedLock(true, lockTTL),
			job.WithTimeout(timeout),
		); err != nil {
			return nil, err
		}
	}

	if emailRateEnabled {
		rateCleaner := NewEmailRateCleaner(svcCtx)
		interval := svcCtx.Config.Auth.EmailRateCleanup.Interval()
		timeout, _ := authPeriodicTimings(interval)
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
		if err := scheduler.RegisterInterval(
			EmailRateCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := rateCleaner.RunOnce(taskCtx)
				return err
			},
			job.WithDistributedLock(true, lockTTL),
			job.WithTimeout(timeout),
		); err != nil {
			return nil, err
		}
	}

	scheduler.Start(ctx)
	if lc != nil {
		lc.Register("auth-fallback-cleanup-stop", lifecycle.PhaseBackgroundWorker, func(stopCtx context.Context) error {
			return scheduler.StopWithContext(stopCtx)
		})
	}
	return scheduler, nil
}
