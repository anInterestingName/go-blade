// Package logic 统一装配系统微服务的后台周期任务运行时（river_system 与非 PostgreSQL 回退调度器）。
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
	"github.com/go-blade/services/system/internal/config"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"gorm.io/gorm"
)

const (
	// OutboxCleanupRiverKind 是系统服务发件箱清理与死信巡检任务在 River（river_system）中的唯一作业 Kind。
	OutboxCleanupRiverKind = "system_outbox_cleanup"
	// OutboxCleanupTaskName 是系统服务发件箱清理任务在非 PostgreSQL 回退调度器中的任务名。
	OutboxCleanupTaskName = "system-outbox-cleanup"
	// LogRetentionCleanupTaskName 是系统日志留存清理任务在非 PostgreSQL 回退调度器中的任务名。
	LogRetentionCleanupTaskName = "system-log-retention-cleanup"
)

// OutboxCleanupArgs 定义系统服务发件箱清理与死信巡检周期作业的 River 参数载荷。
type OutboxCleanupArgs struct{}

// Kind 返回系统服务发件箱清理作业在 River 中的唯一 Kind 标识。
func (OutboxCleanupArgs) Kind() string {
	return OutboxCleanupRiverKind
}

// HasEnabledSystemBackgroundJobs 返回当前 system 配置是否启用了至少一项需要 River 周期调度的后台任务。
func HasEnabledSystemBackgroundJobs(cfg config.Config) bool {
	return cfg.OutboxCleanup.IsEnabled() || cfg.LogRetentionCleanup.IsEnabled()
}

// RegisterOutboxCleanupWorker 将公共无状态 mq.OutboxCleaner 注册为 RiverRuntime（river_system）周期 Worker。
// 支持 RunOnStart=true、UniqueOpts 防重与任务超时控制；配置关闭或依赖为空时返回 (false, nil)。
func RegisterOutboxCleanupWorker(
	rt *job.RiverRuntime,
	db *gorm.DB,
	cfg config.OutboxCleanupConfig,
	opts ...mq.OutboxCleanerOption,
) (bool, error) {
	if rt == nil || db == nil || !cfg.IsEnabled() {
		return false, nil
	}

	cleaner := mq.NewOutboxCleaner(db, cfg.ToMQConfig("system"), opts...)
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

// SystemRiverRegistrar 定义向 system 服务共享 RiverRuntime 注册周期 Worker 的扩展回调。
type SystemRiverRegistrar func(rt *job.RiverRuntime, svcCtx *svc.ServiceContext) (string, bool, error)

// SystemBackgroundJobs 持有 system 服务后台周期任务运行时句柄。
// PostgreSQL 生产路径由共享 RiverRuntime（river_system）驱动；
// 非 PostgreSQL（如 SQLite 单测）或未提供独立 PGX 池时安全回退至轻量内存 Scheduler。
type SystemBackgroundJobs struct {
	// River 为 PostgreSQL 路径启动的共享 RiverRuntime（回退模式或无启用任务时为 nil）。
	River *job.RiverRuntime
	// Fallback 为非 PostgreSQL 或未提供独立 PGX 池时的轻量兼容调度器（River 模式或无启用任务时为 nil）。
	Fallback *job.Scheduler
	// Registered 记录本次实际注册并启动的周期任务 Kind / 任务名列表。
	Registered []string
}

// StopAndCancel 停止已启动的后台周期任务运行时并在 ctx 预算内主动取消在途任务。
func (b *SystemBackgroundJobs) StopAndCancel(ctx context.Context) error {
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

type systemBackgroundOptions struct {
	extraRegistrars   []SystemRiverRegistrar
	testOnly          bool
	metricsCollector  *metrics.Collector
	logger            *slog.Logger
	fetchCooldown     time.Duration
	fetchPollInterval time.Duration
	clock             func() time.Time
}

// SystemBackgroundOption 定义 StartSystemBackgroundJobs 的可选配置函数。
type SystemBackgroundOption func(*systemBackgroundOptions)

// WithSystemRiverRegistrars 追加需要注册到同一 system RiverRuntime 的额外周期 Worker 注册器。
func WithSystemRiverRegistrars(registrars ...SystemRiverRegistrar) SystemBackgroundOption {
	return func(o *systemBackgroundOptions) {
		for _, reg := range registrars {
			if reg != nil {
				o.extraRegistrars = append(o.extraRegistrars, reg)
			}
		}
	}
}

// WithSystemRiverTestOnly 启用 River 测试模式（关闭维护服务随机启动抖动），仅限测试使用。
func WithSystemRiverTestOnly(testOnly bool) SystemBackgroundOption {
	return func(o *systemBackgroundOptions) {
		o.testOnly = testOnly
	}
}

// WithSystemRiverMetrics 为 system RiverRuntime 与 OutboxCleaner 注入自定义 Prometheus Collector（主要用于测试隔离）。
func WithSystemRiverMetrics(collector *metrics.Collector) SystemBackgroundOption {
	return func(o *systemBackgroundOptions) {
		o.metricsCollector = collector
	}
}

// WithSystemRiverLogger 为 system RiverRuntime 注入自定义 slog 日志记录器。
func WithSystemRiverLogger(logger *slog.Logger) SystemBackgroundOption {
	return func(o *systemBackgroundOptions) {
		o.logger = logger
	}
}

// WithSystemRiverFetchTimings 为 system RiverRuntime 覆写队列拉取冷却与轮询兜底间隔（主要用于集成测试加速）。
func WithSystemRiverFetchTimings(cooldown, pollInterval time.Duration) SystemBackgroundOption {
	return func(o *systemBackgroundOptions) {
		o.fetchCooldown = cooldown
		o.fetchPollInterval = pollInterval
	}
}

// WithSystemCleanerClock 为 system 清理器注入自定义时钟函数（主要用于测试时间边界断言）。
func WithSystemCleanerClock(fn func() time.Time) SystemBackgroundOption {
	return func(o *systemBackgroundOptions) {
		o.clock = fn
	}
}

// StartSystemBackgroundJobs 统一启动 system 服务的后台周期任务运行时并接入优雅停机生命周期。
// 整合默认开启的 system_outbox_cleanup 与默认关闭可配的 system_log_retention_cleanup：
// PostgreSQL 且传入独立 PGX 池时由共享 RiverRuntime（river_system）调度并在 PhaseBackgroundWorker 注册 StopAndCancel；
// 非 PostgreSQL（如 SQLite 单测）或未传入 PGX 池时安全回退至轻量内存 Scheduler（StopWithContext）。
func StartSystemBackgroundJobs(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	pool *pgxpool.Pool,
	lc *lifecycle.Manager,
	opts ...SystemBackgroundOption,
) (*SystemBackgroundJobs, error) {
	if svcCtx == nil || svcCtx.DB == nil {
		return &SystemBackgroundJobs{}, nil
	}

	var resolved systemBackgroundOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}

	isPostgres := svcCtx.DB.Dialector != nil && svcCtx.DB.Dialector.Name() == database.DriverPostgres
	if !isPostgres || pool == nil {
		sched, registered, err := startSystemFallbackScheduler(ctx, svcCtx, lc, resolved)
		if err != nil {
			return nil, err
		}
		return &SystemBackgroundJobs{
			Fallback:   sched,
			Registered: registered,
		}, nil
	}

	rt, err := job.NewRiverRuntime(pool, job.RiverRuntimeConfig{
		Schema:            svcCtx.Config.River.EffectiveSchema(),
		ServiceName:       "system",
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

	var outboxOpts []mq.OutboxCleanerOption
	if resolved.clock != nil {
		outboxOpts = append(outboxOpts, mq.WithOutboxCleanerClock(resolved.clock))
	}
	if resolved.metricsCollector != nil {
		outboxOpts = append(outboxOpts, mq.WithOutboxCleanerMetrics(resolved.metricsCollector))
	}

	var logClock []func() time.Time
	if resolved.clock != nil {
		logClock = append(logClock, resolved.clock)
	}

	registrars := make([]SystemRiverRegistrar, 0, 2+len(resolved.extraRegistrars))
	registrars = append(registrars,
		func(r *job.RiverRuntime, s *svc.ServiceContext) (string, bool, error) {
			ok, regErr := RegisterOutboxCleanupWorker(r, s.DB, s.Config.OutboxCleanup, outboxOpts...)
			return OutboxCleanupRiverKind, ok, regErr
		},
		func(r *job.RiverRuntime, s *svc.ServiceContext) (string, bool, error) {
			ok, regErr := RegisterLogRetentionCleanupWorker(r, s.DB, s.Config.LogRetentionCleanup, logClock...)
			return LogRetentionCleanupRiverKind, ok, regErr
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
		return &SystemBackgroundJobs{}, nil
	}

	if err := rt.Start(ctx); err != nil {
		return nil, err
	}
	if lc != nil {
		lc.Register("system-river-runtime-stop", lifecycle.PhaseBackgroundWorker, func(shutdownCtx context.Context) error {
			return rt.StopAndCancel(shutdownCtx)
		})
	}
	return &SystemBackgroundJobs{
		River:      rt,
		Registered: registered,
	}, nil
}

func startSystemFallbackScheduler(
	ctx context.Context,
	svcCtx *svc.ServiceContext,
	lc *lifecycle.Manager,
	resolved systemBackgroundOptions,
) (*job.Scheduler, []string, error) {
	outboxEnabled := svcCtx.Config.OutboxCleanup.IsEnabled()
	logEnabled := svcCtx.Config.LogRetentionCleanup.IsEnabled()
	if !outboxEnabled && !logEnabled {
		return nil, nil, nil
	}

	scheduler := job.NewScheduler()
	scheduler.SetServiceName("system")
	var registered []string

	if outboxEnabled {
		var outboxOpts []mq.OutboxCleanerOption
		if resolved.clock != nil {
			outboxOpts = append(outboxOpts, mq.WithOutboxCleanerClock(resolved.clock))
		}
		if resolved.metricsCollector != nil {
			outboxOpts = append(outboxOpts, mq.WithOutboxCleanerMetrics(resolved.metricsCollector))
		}
		cleaner := mq.NewOutboxCleaner(svcCtx.DB, svcCtx.Config.OutboxCleanup.ToMQConfig("system"), outboxOpts...)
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

	if logEnabled {
		var logClock []func() time.Time
		if resolved.clock != nil {
			logClock = append(logClock, resolved.clock)
		}
		logCleaner := NewLogRetentionCleaner(svcCtx.DB, svcCtx.Config.LogRetentionCleanup, logClock...)
		taskFn := func(taskCtx context.Context) error {
			_, err := logCleaner.RunOnce(taskCtx)
			return err
		}
		if svcCtx.Config.LogRetentionCleanup.UsesIntervalSchedule() {
			interval := svcCtx.Config.LogRetentionCleanup.Interval()
			lockTTL := interval
			if lockTTL > 10*time.Minute {
				lockTTL = 10 * time.Minute
			}
			if err := scheduler.RegisterInterval(
				LogRetentionCleanupTaskName,
				interval,
				taskFn,
				job.WithDistributedLock(true, lockTTL),
				job.WithTimeout(10*time.Minute),
			); err != nil {
				return nil, nil, err
			}
		} else {
			if err := scheduler.RegisterCron(
				LogRetentionCleanupTaskName,
				svcCtx.Config.LogRetentionCleanup.EffectiveCronSpec(),
				taskFn,
				job.WithDistributedLock(true, 10*time.Minute),
				job.WithTimeout(10*time.Minute),
			); err != nil {
				return nil, nil, err
			}
		}
		registered = append(registered, LogRetentionCleanupTaskName)
	}

	scheduler.Start(ctx)
	if lc != nil {
		lc.Register("system-fallback-jobs-stop", lifecycle.PhaseBackgroundWorker, func(stopCtx context.Context) error {
			return scheduler.StopWithContext(stopCtx)
		})
	}
	return scheduler, registered, nil
}
