// Package logic 实现协同工作台微服务的按需后台周期任务装配（river_desk 与非 PostgreSQL 回退调度器）。
package logic

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/services/desk/internal/config"
	"github.com/go-blade/services/desk/internal/notification"
	"github.com/go-blade/services/desk/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"gorm.io/gorm"
)

const (
	// OutboxCleanupRiverKind 是协同工作台发件箱清理与死信巡检任务在 River（river_desk）中的唯一作业 Kind。
	OutboxCleanupRiverKind = "desk_outbox_cleanup"
	// OutboxCleanupTaskName 是协同工作台发件箱清理任务在非 PostgreSQL 回退调度器中的任务名。
	OutboxCleanupTaskName = "desk-outbox-cleanup"
)

// OutboxCleanupArgs 定义协同工作台发件箱清理与死信巡检周期作业的 River 参数载荷。
type OutboxCleanupArgs struct{}

// Kind 返回协同工作台发件箱清理作业在 River 中的唯一 Kind 标识。
func (OutboxCleanupArgs) Kind() string {
	return OutboxCleanupRiverKind
}

// HasEnabledDeskBackgroundJobs 返回当前 desk 配置是否启用了至少一项后台周期任务。
// 报表设计会话与已读闭环收件箱清理默认启用，OutboxCleanup 默认关闭并在独立库部署时按需开启。
func HasEnabledDeskBackgroundJobs(cfg config.Config) bool {
	return cfg.OutboxCleanup.IsEnabled() ||
		cfg.ReportSessionCleanup.IsEnabled() ||
		cfg.InboxCleanup.IsEnabled() ||
		cfg.NotifRetentionCleanup.IsEnabled()
}

// RegisterOutboxCleanupWorker 将公共无状态 mq.OutboxCleaner 注册为 RiverRuntime（river_desk）周期 Worker。
// 当开关关闭（缺省）或依赖为空时返回 (false, nil)。
func RegisterOutboxCleanupWorker(
	rt *job.RiverRuntime,
	db *gorm.DB,
	cfg config.OutboxCleanupConfig,
	opts ...mq.OutboxCleanerOption,
) (bool, error) {
	if rt == nil || db == nil || !cfg.IsEnabled() {
		return false, nil
	}

	cleaner := mq.NewOutboxCleaner(db, cfg.ToMQConfig("desk"), opts...)
	interval := cfg.Interval()
	timeout := 5 * time.Minute
	if interval < timeout && interval >= 5*time.Second {
		timeout = interval
	}
	uniquePeriod := interval
	if uniquePeriod < time.Second {
		uniquePeriod = time.Second
	}

	if err := job.AddRiverTask[OutboxCleanupArgs](rt, func(taskCtx context.Context) error {
		_, err := cleaner.RunOnce(taskCtx)
		return err
	}, timeout); err != nil {
		return false, err
	}

	if err := rt.AddPeriodicInterval(interval, func() (river.JobArgs, *river.InsertOpts) {
		return OutboxCleanupArgs{}, &river.InsertOpts{
			MaxAttempts: 3,
			UniqueOpts: river.UniqueOpts{
				ByPeriod: uniquePeriod,
				ByQueue:  true,
			},
		}
	}, &job.PeriodicJobOptions{
		ID:         OutboxCleanupRiverKind,
		RunOnStart: true,
	}); err != nil {
		return false, err
	}
	return true, nil
}

// DeskRiverRegistrar 定义向 desk 服务共享 RiverRuntime 注册周期 Worker 的扩展回调。
type DeskRiverRegistrar func(rt *job.RiverRuntime, svcCtx *svc.ServiceContext) (string, bool, error)

// DeskBackgroundJobs 持有协同工作台后台周期任务运行时句柄。
// PostgreSQL 独立库部署且显式开启时由 RiverRuntime（river_desk）驱动；
// 非 PostgreSQL（如 SQLite 单测）或未提供 PGX 池时安全回退至轻量内存 Scheduler。
type DeskBackgroundJobs struct {
	// River 为 PostgreSQL 路径启动的共享 RiverRuntime（关闭或回退模式下为 nil）。
	River *job.RiverRuntime
	// Fallback 为非 PostgreSQL 或未提供独立 PGX 池时的轻量兼容调度器（关闭或 River 模式下为 nil）。
	Fallback *job.Scheduler
	// Registered 记录本次实际注册并启动的周期任务 Kind / 任务名列表。
	Registered []string
}

// StopAndCancel 停止已启动的后台周期任务运行时并在 ctx 预算内主动取消在途任务。
func (b *DeskBackgroundJobs) StopAndCancel(ctx context.Context) error {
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

type deskBackgroundOptions struct {
	extraRegistrars   []DeskRiverRegistrar
	testOnly          bool
	metricsCollector  *metrics.Collector
	logger            *slog.Logger
	fetchCooldown     time.Duration
	fetchPollInterval time.Duration
	clock             func() time.Time
}

// DeskBackgroundOption 定义 StartDeskBackgroundJobs 的可选配置函数。
type DeskBackgroundOption func(*deskBackgroundOptions)

// WithDeskRiverRegistrars 追加需要注册到同一 desk RiverRuntime 的额外周期 Worker 注册器。
func WithDeskRiverRegistrars(registrars ...DeskRiverRegistrar) DeskBackgroundOption {
	return func(o *deskBackgroundOptions) {
		for _, reg := range registrars {
			if reg != nil {
				o.extraRegistrars = append(o.extraRegistrars, reg)
			}
		}
	}
}

// WithDeskRiverTestOnly 启用 River 测试模式（关闭维护服务随机启动抖动），仅限测试使用。
func WithDeskRiverTestOnly(testOnly bool) DeskBackgroundOption {
	return func(o *deskBackgroundOptions) {
		o.testOnly = testOnly
	}
}

// WithDeskRiverMetrics 为 desk RiverRuntime 与 OutboxCleaner 注入自定义 Prometheus Collector（主要用于测试隔离）。
func WithDeskRiverMetrics(collector *metrics.Collector) DeskBackgroundOption {
	return func(o *deskBackgroundOptions) {
		o.metricsCollector = collector
	}
}

// WithDeskRiverLogger 为 desk RiverRuntime 注入自定义 slog 日志记录器。
func WithDeskRiverLogger(logger *slog.Logger) DeskBackgroundOption {
	return func(o *deskBackgroundOptions) {
		o.logger = logger
	}
}

// WithDeskRiverFetchTimings 为 desk RiverRuntime 覆写队列拉取冷却与轮询兜底间隔（主要用于集成测试加速）。
func WithDeskRiverFetchTimings(cooldown, pollInterval time.Duration) DeskBackgroundOption {
	return func(o *deskBackgroundOptions) {
		o.fetchCooldown = cooldown
		o.fetchPollInterval = pollInterval
	}
}

// WithDeskCleanerClock 为 desk 发件箱清理器注入自定义时钟函数（主要用于测试边界断言）。
func WithDeskCleanerClock(fn func() time.Time) DeskBackgroundOption {
	return func(o *deskBackgroundOptions) {
		o.clock = fn
	}
}

// DeskRiverQueues 返回 river_desk 的 4 条优先级隔离队列配置（notif_realtime=8、notif_email=4、notif_webhook=4、default=配置并发或2）。
func DeskRiverQueues(cfg config.RiverConfig) map[string]river.QueueConfig {
	defaultWorkers := cfg.MaxWorkers
	if defaultWorkers <= 0 {
		defaultWorkers = 2
	}
	return map[string]river.QueueConfig{
		notification.RiverQueueRealtime: {MaxWorkers: 8},
		notification.RiverQueueEmail:    {MaxWorkers: 4},
		notification.RiverQueueWebhook:  {MaxWorkers: 4},
		river.QueueDefault:              {MaxWorkers: defaultWorkers},
	}
}

// StartDeskBackgroundJobs 按需启动 desk 服务的后台周期任务运行时并接入优雅停机生命周期。
// 默认 OutboxCleanup.Enabled=false 时直接返回空句柄且不启动任何协程；
// 显式开启后在 PostgreSQL + PGX 池路径下使用 RiverRuntime（river_desk），非 PostgreSQL / nil 池路径下回退至轻量 Scheduler。
func StartDeskBackgroundJobs(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	pool *pgxpool.Pool,
	lc *lifecycle.Manager,
	opts ...DeskBackgroundOption,
) (*DeskBackgroundJobs, error) {
	if svcCtx == nil || svcCtx.DB == nil {
		return &DeskBackgroundJobs{}, nil
	}

	var resolved deskBackgroundOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}

	isPostgres := svcCtx.DB.Dialector != nil && svcCtx.DB.Dialector.Name() == database.DriverPostgres
	if !isPostgres || pool == nil {
		sched, registered, err := startDeskFallbackScheduler(ctx, svcCtx, lc, resolved)
		if err != nil {
			return nil, err
		}
		return &DeskBackgroundJobs{
			Fallback:   sched,
			Registered: registered,
		}, nil
	}

	rt, err := job.NewRiverRuntime(pool, job.RiverRuntimeConfig{
		Schema:            svcCtx.Config.River.EffectiveSchema(),
		ServiceName:       "desk",
		Queues:            DeskRiverQueues(svcCtx.Config.River),
		FetchCooldown:     resolved.fetchCooldown,
		FetchPollInterval: resolved.fetchPollInterval,
		Metrics:           resolved.metricsCollector,
		Logger:            resolved.logger,
		TestOnly:          resolved.testOnly,
	})
	if err != nil {
		return nil, err
	}

	var outboxOpts []mq.OutboxCleanerOption
	if resolved.clock != nil {
		outboxOpts = append(outboxOpts, mq.WithOutboxCleanerClock(resolved.clock))
	}
	if resolved.metricsCollector != nil {
		outboxOpts = append(outboxOpts, mq.WithOutboxCleanerMetrics(resolved.metricsCollector))
	}

	var clockOpts []func() time.Time
	if resolved.clock != nil {
		clockOpts = append(clockOpts, resolved.clock)
	}

	registrars := make([]DeskRiverRegistrar, 0, 4+len(resolved.extraRegistrars))
	registrars = append(registrars,
		func(r *job.RiverRuntime, s *svc.ServiceContext) (string, bool, error) {
			ok, regErr := RegisterOutboxCleanupWorker(r, s.DB, s.Config.OutboxCleanup, outboxOpts...)
			return OutboxCleanupRiverKind, ok, regErr
		},
		func(r *job.RiverRuntime, s *svc.ServiceContext) (string, bool, error) {
			ok, regErr := RegisterReportSessionCleanupWorker(r, s, clockOpts...)
			return ReportSessionCleanupRiverKind, ok, regErr
		},
		func(r *job.RiverRuntime, s *svc.ServiceContext) (string, bool, error) {
			ok, regErr := RegisterInboxCleanupWorker(r, s, clockOpts...)
			return InboxCleanupRiverKind, ok, regErr
		},
		func(r *job.RiverRuntime, s *svc.ServiceContext) (string, bool, error) {
			ok, regErr := RegisterNotifRetentionCleanupWorker(r, s, clockOpts...)
			return NotifRetentionCleanupRiverKind, ok, regErr
		},
	)
	registrars = append(registrars, resolved.extraRegistrars...)

	var registered []string
	for _, reg := range registrars {
		kind, ok, regErr := reg(rt, svcCtx)
		if regErr != nil {
			return nil, regErr
		}
		if ok {
			registered = append(registered, kind)
		}
	}
	if len(registered) == 0 {
		return &DeskBackgroundJobs{}, nil
	}

	if err := rt.Start(ctx); err != nil {
		return nil, err
	}
	if lc != nil {
		lc.Register("desk-river-runtime-stop", lifecycle.PhaseBackgroundWorker, func(shutdownCtx context.Context) error {
			return rt.StopAndCancel(shutdownCtx)
		})
	}
	return &DeskBackgroundJobs{
		River:      rt,
		Registered: registered,
	}, nil
}

func startDeskFallbackScheduler(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	lc *lifecycle.Manager,
	resolved deskBackgroundOptions,
) (*job.Scheduler, []string, error) {
	outboxEnabled := svcCtx.Config.OutboxCleanup.IsEnabled()
	reportSessionEnabled := svcCtx.Config.ReportSessionCleanup.IsEnabled()
	inboxEnabled := svcCtx.Config.InboxCleanup.IsEnabled()
	notifRetentionEnabled := svcCtx.Config.NotifRetentionCleanup.IsEnabled()
	if !outboxEnabled && !reportSessionEnabled && !inboxEnabled && !notifRetentionEnabled {
		return nil, nil, nil
	}

	var clockOpts []func() time.Time
	if resolved.clock != nil {
		clockOpts = append(clockOpts, resolved.clock)
	}

	scheduler := job.NewScheduler()
	scheduler.SetServiceName("desk")
	registered := make([]string, 0, 4)

	if outboxEnabled {
		var outboxOpts []mq.OutboxCleanerOption
		if resolved.clock != nil {
			outboxOpts = append(outboxOpts, mq.WithOutboxCleanerClock(resolved.clock))
		}
		if resolved.metricsCollector != nil {
			outboxOpts = append(outboxOpts, mq.WithOutboxCleanerMetrics(resolved.metricsCollector))
		}
		cleaner := mq.NewOutboxCleaner(svcCtx.DB, svcCtx.Config.OutboxCleanup.ToMQConfig("desk"), outboxOpts...)
		interval := svcCtx.Config.OutboxCleanup.Interval()
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
		if err := scheduler.RegisterInterval(
			OutboxCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := cleaner.RunOnce(taskCtx)
				return err
			},
			job.WithDistributedLock(true, lockTTL),
			job.WithTimeout(5*time.Minute),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, OutboxCleanupTaskName)
	}

	if reportSessionEnabled {
		cleaner := NewReportSessionCleaner(svcCtx.DB, svcCtx.Config.ReportSessionCleanup, clockOpts...)
		interval := svcCtx.Config.ReportSessionCleanup.Interval()
		timeout, _ := deskPeriodicTimings(interval)
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
		if err := scheduler.RegisterInterval(
			ReportSessionCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := cleaner.RunOnce(taskCtx)
				return err
			},
			job.WithDistributedLock(true, lockTTL),
			job.WithTimeout(timeout),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, ReportSessionCleanupTaskName)
	}

	if inboxEnabled {
		cleaner := NewInboxCleaner(svcCtx.DB, svcCtx.Config.InboxCleanup, clockOpts...)
		interval := svcCtx.Config.InboxCleanup.Interval()
		timeout, _ := deskPeriodicTimings(interval)
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
		if err := scheduler.RegisterInterval(
			InboxCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := cleaner.RunOnce(taskCtx)
				return err
			},
			job.WithDistributedLock(true, lockTTL),
			job.WithTimeout(timeout),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, InboxCleanupTaskName)
	}

	if notifRetentionEnabled {
		cleaner := NewNotifRetentionCleaner(svcCtx.DB, svcCtx.Config.NotifRetentionCleanup, clockOpts...)
		interval := svcCtx.Config.NotifRetentionCleanup.Interval()
		timeout, _ := deskPeriodicTimings(interval)
		lockTTL := interval
		if lockTTL > 10*time.Minute {
			lockTTL = 10 * time.Minute
		}
		if err := scheduler.RegisterInterval(
			NotifRetentionCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := cleaner.RunOnce(taskCtx)
				return err
			},
			job.WithDistributedLock(true, lockTTL),
			job.WithTimeout(timeout),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, NotifRetentionCleanupTaskName)
	}

	scheduler.Start(ctx)
	if lc != nil {
		lc.Register("desk-fallback-jobs-stop", lifecycle.PhaseBackgroundWorker, func(stopCtx context.Context) error {
			return scheduler.StopWithContext(stopCtx)
		})
	}
	return scheduler, registered, nil
}
