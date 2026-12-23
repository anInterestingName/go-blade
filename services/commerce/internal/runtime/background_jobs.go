// Package runtime 统一装配商城的后台周期任务运行时（RiverRuntime 与非 PostgreSQL 回退调度器）。
package runtime

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"gorm.io/gorm"
)

const (
	// OutboxCleanupRiverKind 是商城事务发件箱清理与死信巡检任务在 River（river_commerce）中的唯一作业 Kind。
	OutboxCleanupRiverKind = "commerce_outbox_cleanup"
	// OutboxCleanupTaskName 是商城事务发件箱清理任务在非 PostgreSQL 回退调度器中的任务名。
	OutboxCleanupTaskName = "commerce-outbox-cleanup"
)

// OutboxCleanupArgs 定义商城事务发件箱清理与死信巡检周期作业的 River 参数载荷。
type OutboxCleanupArgs struct{}

// Kind 返回商城事务发件箱清理作业在 River 中的唯一 Kind 标识。
func (OutboxCleanupArgs) Kind() string {
	return OutboxCleanupRiverKind
}

// RegisterCommerceOutboxCleanupWorker 将公共无状态 mq.OutboxCleaner 注册为商城 RiverRuntime（river_commerce）周期 Worker。
// 当开关关闭（缺省）或依赖为空时返回 (false, nil)。
func RegisterCommerceOutboxCleanupWorker(
	rt *job.RiverRuntime,
	db *gorm.DB,
	cfg config.OutboxCleanupConfig,
	opts ...mq.OutboxCleanerOption,
) (bool, error) {
	if rt == nil || db == nil || !cfg.IsEnabled() {
		return false, nil
	}

	cleaner := mq.NewOutboxCleaner(db, cfg.ToMQConfig(ServiceName), opts...)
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

// CommercePeriodicServices 聚合商城周期性后台任务所需的领域服务实例。
type CommercePeriodicServices struct {
	// Accounts 负责经营租户积分账户周期同步。
	Accounts asset.Service
	// Payments 负责支付对账与退款待审核通知 24 小时补偿。
	Payments recharge.Service
}

// CommerceRiverRegistrar 定义向商城共享 RiverRuntime 注册周期 Worker 的扩展回调。
// 后续新增商城周期清理器（如 commerce_outbox_cleanup）可通过该契约挂接到同一 RiverRuntime。
type CommerceRiverRegistrar func(rt *job.RiverRuntime, s *svc.ServiceContext, services CommercePeriodicServices) (string, bool, error)

// CommerceBackgroundJobs 持有商城后台周期任务运行时句柄。
// PostgreSQL 生产路径由共享 RiverRuntime（默认 Schema river_commerce）驱动；
// 非 PostgreSQL（如 SQLite 单测）或未提供独立 PGX 连接池时安全回退至轻量内存 Scheduler。
type CommerceBackgroundJobs struct {
	// River 为 PostgreSQL 路径启动的共享 RiverRuntime（回退模式或无启用任务时为 nil）。
	River *job.RiverRuntime
	// Fallback 为非 PostgreSQL 或未提供独立 PGX 池时的轻量兼容调度器（River 模式或无启用任务时为 nil）。
	Fallback *job.Scheduler
	// Registered 记录本次实际注册并启动的周期任务 Kind / 任务名列表。
	Registered []string
}

// StopAndCancel 停止已启动的商城后台周期任务运行时，并在 ctx 预算内主动取消在途任务。
func (b *CommerceBackgroundJobs) StopAndCancel(ctx context.Context) error {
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

type commerceBackgroundOptions struct {
	extraRegistrars   []CommerceRiverRegistrar
	testOnly          bool
	metricsCollector  *metrics.Collector
	logger            *slog.Logger
	fetchCooldown     time.Duration
	fetchPollInterval time.Duration
	clock             func() time.Time
}

// CommerceBackgroundOption 定义 StartCommerceBackgroundJobs 的可选配置函数。
type CommerceBackgroundOption func(*commerceBackgroundOptions)

// WithCommerceRiverRegistrars 追加需要注册到同一商城 RiverRuntime 的额外周期 Worker 注册器。
func WithCommerceRiverRegistrars(registrars ...CommerceRiverRegistrar) CommerceBackgroundOption {
	return func(o *commerceBackgroundOptions) {
		for _, reg := range registrars {
			if reg != nil {
				o.extraRegistrars = append(o.extraRegistrars, reg)
			}
		}
	}
}

// WithCommerceRiverTestOnly 启用 River 测试模式（关闭维护服务随机启动抖动），仅限测试使用。
func WithCommerceRiverTestOnly(testOnly bool) CommerceBackgroundOption {
	return func(o *commerceBackgroundOptions) {
		o.testOnly = testOnly
	}
}

// WithCommerceRiverMetrics 为商城 RiverRuntime 注入自定义 Prometheus Collector（主要用于测试隔离）。
func WithCommerceRiverMetrics(collector *metrics.Collector) CommerceBackgroundOption {
	return func(o *commerceBackgroundOptions) {
		o.metricsCollector = collector
	}
}

// WithCommerceRiverLogger 为商城 RiverRuntime 注入自定义 slog 日志记录器。
func WithCommerceRiverLogger(logger *slog.Logger) CommerceBackgroundOption {
	return func(o *commerceBackgroundOptions) {
		o.logger = logger
	}
}

// WithCommerceRiverFetchTimings 为商城 RiverRuntime 覆写队列拉取冷却与轮询兜底间隔（主要用于集成测试加速）。
func WithCommerceRiverFetchTimings(cooldown, pollInterval time.Duration) CommerceBackgroundOption {
	return func(o *commerceBackgroundOptions) {
		o.fetchCooldown = cooldown
		o.fetchPollInterval = pollInterval
	}
}

// WithCommerceCleanerClock 为商城发件箱清理器注入自定义时钟函数（主要用于测试时间边界断言）。
func WithCommerceCleanerClock(fn func() time.Time) CommerceBackgroundOption {
	return func(o *commerceBackgroundOptions) {
		o.clock = fn
	}
}

// HasEnabledCommerceBackgroundJobs 返回当前商城配置与依赖下是否启用了至少一项需要 River 周期调度的内置后台任务。
func HasEnabledCommerceBackgroundJobs(s *svc.ServiceContext, services CommercePeriodicServices) bool {
	if s == nil || s.DB == nil {
		return false
	}
	bg := s.Config.BackgroundJobs
	if bg.IsReconciliationEnabled() && services.Payments.ReconcileReady() {
		return true
	}
	if shouldRunRefundNotifyCompensate(s, services) {
		return true
	}
	if bg.IsUserAccountSyncEnabled() && services.Accounts.UserAccountSyncReady() {
		return true
	}
	if s.Config.OutboxCleanup.IsEnabled() {
		return true
	}
	return false
}

// StartCommerceBackgroundJobs 统一启动商城服务的后台周期任务运行时并接入优雅停机生命周期。
// 当使用 PostgreSQL 且提供了独立 PGX 连接池时，启动共享 RiverRuntime（默认 Schema river_commerce）并在
// lifecycle.PhaseBackgroundWorker 注册 StopAndCancel；当使用非 PostgreSQL（如 SQLite 单测）或未传入 PGX 池时，
// 安全回退到轻量内存 pkg/job.Scheduler（使用 StopWithContext 取消在途任务）。
// 当所有后台周期任务开关关闭或运行前提均未就绪时，不注册也不启动任何后台调度。
func StartCommerceBackgroundJobs(
	ctx context.Context,
	s *svc.ServiceContext,
	services CommercePeriodicServices,
	pool *pgxpool.Pool,
	lc *lifecycle.Manager,
	opts ...CommerceBackgroundOption,
) (*CommerceBackgroundJobs, error) {
	if s == nil || s.DB == nil {
		return &CommerceBackgroundJobs{}, nil
	}

	var resolved commerceBackgroundOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}

	isPostgres := s.DB.Dialector != nil && s.DB.Dialector.Name() == database.DriverPostgres
	if !isPostgres || pool == nil {
		sched, registered, err := startCommerceFallbackScheduler(ctx, s, services, lc, resolved)
		if err != nil {
			return nil, err
		}
		return &CommerceBackgroundJobs{
			Fallback:   sched,
			Registered: registered,
		}, nil
	}

	bg := s.Config.BackgroundJobs
	rt, err := job.NewRiverRuntime(pool, job.RiverRuntimeConfig{
		Schema:            bg.EffectiveRiverSchema(),
		ServiceName:       ServiceName,
		Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: bg.EffectiveRiverMaxWorkers()}},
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

	registrars := make([]CommerceRiverRegistrar, 0, 4+len(resolved.extraRegistrars))
	registrars = append(registrars,
		registerCommercePaymentReconcile,
		registerCommerceRefundNotifyCompensate,
		registerCommerceUserAccountSync,
		func(r *job.RiverRuntime, sc *svc.ServiceContext, _ CommercePeriodicServices) (string, bool, error) {
			ok, regErr := RegisterCommerceOutboxCleanupWorker(r, sc.DB, sc.Config.OutboxCleanup, outboxOpts...)
			return OutboxCleanupRiverKind, ok, regErr
		},
	)
	registrars = append(registrars, resolved.extraRegistrars...)

	var registered []string
	for _, reg := range registrars {
		kind, ok, regErr := reg(rt, s, services)
		if regErr != nil {
			return nil, regErr
		}
		if ok {
			registered = append(registered, kind)
		}
	}
	if len(registered) == 0 {
		return &CommerceBackgroundJobs{}, nil
	}

	if err := rt.Start(ctx); err != nil {
		return nil, err
	}
	if lc != nil {
		lc.Register("commerce-river-runtime-stop", lifecycle.PhaseBackgroundWorker, func(shutdownCtx context.Context) error {
			return rt.StopAndCancel(shutdownCtx)
		})
	}
	return &CommerceBackgroundJobs{
		River:      rt,
		Registered: registered,
	}, nil
}

func registerCommercePaymentReconcile(rt *job.RiverRuntime, s *svc.ServiceContext, services CommercePeriodicServices) (string, bool, error) {
	if !s.Config.BackgroundJobs.IsReconciliationEnabled() {
		return "", false, nil
	}
	ok, err := services.Payments.RegisterPaymentReconcileWorker(rt, s.Config.BackgroundJobs.ReconciliationInterval())
	return recharge.PaymentReconcileRiverKind, ok, err
}

func shouldRunRefundNotifyCompensate(s *svc.ServiceContext, services CommercePeriodicServices) bool {
	if s == nil || !services.Payments.RefundNotifyCompensateReady() {
		return false
	}
	// DispatchEvent 当前为直调 RPC（尚无本地 Outbox），无论是否启用统一通知中台，
	// 均默认保持 24h 安全补偿开启；仅当配置显式设置 RefundNotifyCompensateEnabled: false 时关闭。
	return s.Config.BackgroundJobs.IsRefundNotifyCompensateEnabled()
}

func registerCommerceRefundNotifyCompensate(rt *job.RiverRuntime, s *svc.ServiceContext, services CommercePeriodicServices) (string, bool, error) {
	if !shouldRunRefundNotifyCompensate(s, services) {
		return "", false, nil
	}
	ok, err := services.Payments.RegisterRefundNotifyCompensateWorker(rt, s.Config.BackgroundJobs.RefundNotifyCompensateInterval())
	return recharge.RefundNotifyCompensateRiverKind, ok, err
}

func registerCommerceUserAccountSync(rt *job.RiverRuntime, s *svc.ServiceContext, services CommercePeriodicServices) (string, bool, error) {
	if !s.Config.BackgroundJobs.IsUserAccountSyncEnabled() {
		return "", false, nil
	}
	ok, err := services.Accounts.RegisterUserAccountSyncWorker(rt, s.Config.BackgroundJobs.UserAccountSyncInterval())
	return asset.UserAccountSyncRiverKind, ok, err
}

func fallbackLockTTL(interval, capTTL time.Duration) time.Duration {
	if interval <= 0 {
		return job.DefaultJobLockTTL
	}
	if capTTL > 0 && interval > capTTL {
		return capTTL
	}
	return interval
}

func startCommerceFallbackScheduler(
	ctx context.Context,
	s *svc.ServiceContext,
	services CommercePeriodicServices,
	lc *lifecycle.Manager,
	resolved commerceBackgroundOptions,
) (*job.Scheduler, []string, error) {
	if s == nil || s.DB == nil {
		return nil, nil, nil
	}
	bg := s.Config.BackgroundJobs
	reconcileEnabled := bg.IsReconciliationEnabled() && services.Payments.ReconcileReady()
	notifyEnabled := shouldRunRefundNotifyCompensate(s, services)
	syncEnabled := bg.IsUserAccountSyncEnabled() && services.Accounts.UserAccountSyncReady()
	outboxEnabled := s.Config.OutboxCleanup.IsEnabled()
	if !reconcileEnabled && !notifyEnabled && !syncEnabled && !outboxEnabled {
		return nil, nil, nil
	}

	scheduler := job.NewScheduler()
	scheduler.SetServiceName(ServiceName)
	var registered []string

	if reconcileEnabled {
		interval := bg.ReconciliationInterval()
		if err := scheduler.RegisterInterval(
			recharge.PaymentReconcileTaskName,
			interval,
			services.Payments.ReconcileOnce,
			job.WithTimeout(recharge.PaymentReconcileTimeout),
			job.WithDistributedLock(true, fallbackLockTTL(interval, 55*time.Minute)),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, recharge.PaymentReconcileTaskName)
	}

	if notifyEnabled {
		interval := bg.RefundNotifyCompensateInterval()
		if err := scheduler.RegisterInterval(
			recharge.RefundNotifyCompensateTaskName,
			interval,
			services.Payments.CompensatePendingRefundNotifications,
			job.WithTimeout(recharge.RefundNotifyCompensateTimeout),
			job.WithDistributedLock(true, fallbackLockTTL(interval, 10*time.Minute)),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, recharge.RefundNotifyCompensateTaskName)
	}

	if syncEnabled {
		interval := bg.UserAccountSyncInterval()
		if err := scheduler.RegisterInterval(
			asset.UserAccountSyncTaskName,
			interval,
			services.Accounts.SyncUserAccounts,
			job.WithTimeout(asset.UserAccountSyncTimeout),
			job.WithDistributedLock(true, fallbackLockTTL(interval, 10*time.Minute)),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, asset.UserAccountSyncTaskName)
	}

	if outboxEnabled {
		var outboxOpts []mq.OutboxCleanerOption
		if resolved.clock != nil {
			outboxOpts = append(outboxOpts, mq.WithOutboxCleanerClock(resolved.clock))
		}
		if resolved.metricsCollector != nil {
			outboxOpts = append(outboxOpts, mq.WithOutboxCleanerMetrics(resolved.metricsCollector))
		}
		cleaner := mq.NewOutboxCleaner(s.DB, s.Config.OutboxCleanup.ToMQConfig(ServiceName), outboxOpts...)
		interval := s.Config.OutboxCleanup.Interval()
		if err := scheduler.RegisterInterval(
			OutboxCleanupTaskName,
			interval,
			func(taskCtx context.Context) error {
				_, err := cleaner.RunOnce(taskCtx)
				return err
			},
			job.WithTimeout(5*time.Minute),
			job.WithDistributedLock(true, fallbackLockTTL(interval, 10*time.Minute)),
		); err != nil {
			return nil, nil, err
		}
		registered = append(registered, OutboxCleanupTaskName)
	}

	scheduler.Start(ctx)
	if lc != nil {
		lc.Register("commerce-fallback-jobs-stop", lifecycle.PhaseBackgroundWorker, func(stopCtx context.Context) error {
			return scheduler.StopWithContext(stopCtx)
		})
	}
	return scheduler, registered, nil
}
