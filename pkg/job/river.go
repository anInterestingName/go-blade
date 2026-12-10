package job

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"gorm.io/gorm"
)

const (
	// DefaultRiverCompletedJobRetentionPeriod 表示 River 已完成作业的默认留存清理时长（24 小时）。
	DefaultRiverCompletedJobRetentionPeriod = 24 * time.Hour
	// DefaultRiverCancelledJobRetentionPeriod 表示 River 已取消作业的默认留存清理时长（24 小时）。
	DefaultRiverCancelledJobRetentionPeriod = 24 * time.Hour
	// DefaultRiverDiscardedJobRetentionPeriod 表示 River 已丢弃作业的默认留存清理时长（7 天）。
	DefaultRiverDiscardedJobRetentionPeriod = 7 * 24 * time.Hour
	// DefaultRiverMaxWorkers 表示缺省 default 队列的默认并发 Worker 数量。
	DefaultRiverMaxWorkers = 4
)

var (
	// ErrNilPGXPool 表示初始化 RiverRuntime 时未提供有效的 *pgxpool.Pool。
	ErrNilPGXPool = errors.New("pgx pool must not be nil")
	// ErrRiverRuntimeStarted 表示 RiverRuntime 已启动，禁止再执行仅限启动前的注册操作。
	ErrRiverRuntimeStarted = errors.New("river runtime already started")
	// ErrRiverRuntimeNotStarted 表示 RiverRuntime 尚未启动，无法执行运行期操作。
	ErrRiverRuntimeNotStarted = errors.New("river runtime not started")
	// ErrNilPeriodicConstructor 表示周期作业的构造函数不能为空。
	ErrNilPeriodicConstructor = errors.New("periodic job constructor must not be nil")
	// ErrNotInGormTx 表示传入的 *gorm.DB 未处于有效的 *sql.Tx 数据库事务中。
	ErrNotInGormTx = errors.New("gorm session is not inside an active SQL transaction")
	// ErrPostgresRequired 表示当前操作需要 PostgreSQL 数据库连接。
	ErrPostgresRequired = errors.New("river operation requires a PostgreSQL connection")
)

// RiverRuntimeConfig 定义面向业务微服务的 RiverRuntime 初始化配置。
type RiverRuntimeConfig struct {
	// Schema 指定 River 专属 PostgreSQL Schema（必填，例如 "river_auth"，严禁留空或设为 "public"）。
	Schema string
	// ServiceName 指定所属微服务逻辑名称，用于日志、追踪和指标标识。
	ServiceName string
	// Queues 指定队列并发配置；留空时默认注册 river.QueueDefault（MaxWorkers=4）。
	Queues map[string]river.QueueConfig
	// CompletedJobRetentionPeriod 控制已完成作业的自动清理保留期；0 默认 24h，-1 禁用清理。
	CompletedJobRetentionPeriod time.Duration
	// CancelledJobRetentionPeriod 控制已取消作业的自动清理保留期；0 默认 24h，-1 禁用清理。
	CancelledJobRetentionPeriod time.Duration
	// DiscardedJobRetentionPeriod 控制已丢弃作业的自动清理保留期；0 默认 7d，-1 禁用清理。
	DiscardedJobRetentionPeriod time.Duration
	// JobTimeout 控制默认单作业超时时长；0 使用 River 默认 1 分钟，-1 禁用默认超时。
	JobTimeout time.Duration
	// RescueStuckJobsAfter 控制僵死作业救援阈值；0 沿用 River 默认（大于 JobTimeout）。
	RescueStuckJobsAfter time.Duration
	// MaxAttempts 控制默认最大重试次数；0 沿用 River 默认值。
	MaxAttempts int
	// FetchCooldown 控制队列连续拉取冷却间隔；0 沿用 River 默认值。
	FetchCooldown time.Duration
	// FetchPollInterval 控制无通知时的轮询兜底间隔；0 沿用 River 默认值。
	FetchPollInterval time.Duration
	// PollOnly 为 true 时仅轮询而不开启 LISTEN/NOTIFY，兼容 PgBouncer 事务池模式。
	PollOnly bool
	// RetryPolicy 可选自定义重试退避策略；nil 使用 River 默认指数退避策略。
	RetryPolicy river.ClientRetryPolicy
	// ErrorHandler 可选错误与 Panic 处理器。
	ErrorHandler river.ErrorHandler
	// Middleware 可选全局 River 中间件列表（内置 OTel 与黄金指标中间件会自动前置注入）。
	Middleware []rivertype.Middleware
	// Metrics 可选独立 Prometheus 指标收集器；nil 时默认使用 metrics.DefaultCollector()。
	Metrics *metrics.Collector
	// Logger 可选 slog 结构化日志记录器；nil 时默认接入 logger.SlogWithLevel("river", logger.LevelWarn)。
	Logger *slog.Logger
	// TestOnly 仅限测试环境使用，关闭维护服务的随机启动抖动以加速测试收敛。
	TestOnly bool
}

// PeriodicJobOptions 定义通过 RiverRuntime 注册周期作业时的可选配置。
type PeriodicJobOptions struct {
	// ID 指定周期作业的唯一标识（同一客户端内不可重复）。
	ID string
	// RunOnStart 为 true 时在节点当选 Leader 或动态注册时立即触发一次入队。
	RunOnStart bool
	// InsertOpts 指定周期作业每次入队的默认插入选项（队列、重试次数、唯一性等）。
	InsertOpts *river.InsertOpts
	// UniqueOpts 指定便捷防重选项；若 InsertOpts 与构造函数均未设置 UniqueOpts，则自动应用该防重配置。
	UniqueOpts river.UniqueOpts
}

// RiverRuntime 是面向业务微服务的极薄 River 队列与周期调度门面。
// 内部基于独立的 *pgxpool.Pool 与专属 PostgreSQL Schema 运行，负责多副本自动选主、
// 周期作业入队、作业失败指数重试与停机时的优雅取消。
type RiverRuntime struct {
	mu           sync.Mutex
	pool         *pgxpool.Pool
	cfg          RiverRuntimeConfig
	workers      *river.Workers
	periodicJobs []*river.PeriodicJob
	client       *river.Client[pgx.Tx]
	started      bool
}

// NewRiverRuntime 校验配置并创建 RiverRuntime 实例。
// 构造阶段不执行任何数据库 DDL 或网络连接操作，需在注册完 Worker 与周期任务后调用 Start 启动。
func NewRiverRuntime(pool *pgxpool.Pool, cfg RiverRuntimeConfig) (*RiverRuntime, error) {
	if pool == nil {
		return nil, ErrNilPGXPool
	}
	if err := ValidateRiverSchema(cfg.Schema); err != nil {
		return nil, err
	}

	normalized, err := normalizeRiverRuntimeConfig(cfg)
	if err != nil {
		return nil, err
	}

	return &RiverRuntime{
		pool:    pool,
		cfg:     normalized,
		workers: river.NewWorkers(),
	}, nil
}

func normalizeRiverRuntimeConfig(cfg RiverRuntimeConfig) (RiverRuntimeConfig, error) {
	out := cfg
	out.ServiceName = strings.TrimSpace(cfg.ServiceName)

	if len(cfg.Queues) == 0 {
		out.Queues = map[string]river.QueueConfig{
			river.QueueDefault: {MaxWorkers: DefaultRiverMaxWorkers},
		}
	} else {
		out.Queues = maps.Clone(cfg.Queues)
		for name, qcfg := range out.Queues {
			if strings.TrimSpace(name) == "" {
				return RiverRuntimeConfig{}, errors.New("river queue name must not be empty")
			}
			if qcfg.MaxWorkers < 1 {
				return RiverRuntimeConfig{}, fmt.Errorf("river queue %q max workers must be >= 1", name)
			}
		}
	}

	var err error
	if out.CompletedJobRetentionPeriod, err = normalizeRetention(cfg.CompletedJobRetentionPeriod, DefaultRiverCompletedJobRetentionPeriod, "completed"); err != nil {
		return RiverRuntimeConfig{}, err
	}
	if out.CancelledJobRetentionPeriod, err = normalizeRetention(cfg.CancelledJobRetentionPeriod, DefaultRiverCancelledJobRetentionPeriod, "cancelled"); err != nil {
		return RiverRuntimeConfig{}, err
	}
	if out.DiscardedJobRetentionPeriod, err = normalizeRetention(cfg.DiscardedJobRetentionPeriod, DefaultRiverDiscardedJobRetentionPeriod, "discarded"); err != nil {
		return RiverRuntimeConfig{}, err
	}

	if cfg.MaxAttempts < 0 {
		return RiverRuntimeConfig{}, errors.New("river max attempts must not be negative")
	}
	if cfg.Middleware != nil {
		out.Middleware = slices.Clone(cfg.Middleware)
	}
	return out, nil
}

func normalizeRetention(val, fallback time.Duration, label string) (time.Duration, error) {
	if val == 0 {
		return fallback, nil
	}
	if val == -1 || val > 0 {
		return val, nil
	}
	return 0, fmt.Errorf("river %s job retention period must be > 0 or -1", label)
}

// Schema 返回当前运行时绑定的独立 River PostgreSQL Schema 名称。
func (r *RiverRuntime) Schema() string {
	return r.cfg.Schema
}

// ServiceName 返回当前运行时所属微服务逻辑名称。
func (r *RiverRuntime) ServiceName() string {
	return r.cfg.ServiceName
}

// Client 返回已启动的底层 River 客户端；未启动前返回 nil。
func (r *RiverRuntime) Client() *river.Client[pgx.Tx] {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.client
}

// AddRiverWorker 向尚未启动的 RiverRuntime 安全注册一个强类型 River Worker。
func AddRiverWorker[T river.JobArgs](rt *RiverRuntime, worker river.Worker[T]) error {
	if rt == nil {
		return errors.New("river runtime must not be nil")
	}
	if worker == nil {
		return errors.New("river worker must not be nil")
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.started {
		return ErrRiverRuntimeStarted
	}
	return river.AddWorkerSafely[T](rt.workers, worker)
}

// AddRiverWorkFunc 向尚未启动的 RiverRuntime 安全注册一个函数式 River Worker。
func AddRiverWorkFunc[T river.JobArgs](rt *RiverRuntime, fn func(context.Context, *river.Job[T]) error) error {
	if fn == nil {
		return ErrNilTaskFunc
	}
	return AddRiverWorker[T](rt, river.WorkFunc(fn))
}

type riverTaskWorker[T river.JobArgs] struct {
	river.WorkerDefaults[T]
	fn      TaskFunc
	timeout time.Duration
}

func (w *riverTaskWorker[T]) Timeout(*river.Job[T]) time.Duration {
	return w.timeout
}

func (w *riverTaskWorker[T]) Work(ctx context.Context, _ *river.Job[T]) error {
	return w.fn(ctx)
}

// AddRiverTask 将无状态 TaskFunc（如清理器或对账器的 RunOnce(ctx) 方法）注册为强类型 River Worker。
// 可选传入任务级 timeout（>0 或 -1）；未传时继承客户端默认 JobTimeout。
func AddRiverTask[T river.JobArgs](rt *RiverRuntime, fn TaskFunc, timeout ...time.Duration) error {
	if fn == nil {
		return ErrNilTaskFunc
	}
	var taskTimeout time.Duration
	if len(timeout) > 0 {
		taskTimeout = timeout[0]
	}
	return AddRiverWorker[T](rt, &riverTaskWorker[T]{
		fn:      fn,
		timeout: taskTimeout,
	})
}

// AddPeriodicInterval 按固定时间间隔注册一个周期作业。
// 支持在 Start 之前预注册，也支持在 Start 之后动态追加（由当前 Leader 自动调度）。
func (r *RiverRuntime) AddPeriodicInterval(interval time.Duration, constructor river.PeriodicJobConstructor, opts *PeriodicJobOptions) error {
	if interval <= 0 {
		return ErrInvalidInterval
	}
	return r.addPeriodicSchedule(river.PeriodicInterval(interval), constructor, opts)
}

// AddPeriodicCron 按 Cron 表达式（由 robfig/cron/v3 驱动，支持 5/6 段、MON-FRI/JAN-DEC、CRON_TZ= 与宏描述符）
// 注册一个周期作业。支持在 Start 之前预注册或 Start 之后动态追加。
func (r *RiverRuntime) AddPeriodicCron(cronSpec string, constructor river.PeriodicJobConstructor, opts *PeriodicJobOptions) error {
	schedule, err := ParseCron(cronSpec)
	if err != nil {
		return err
	}
	return r.addPeriodicSchedule(schedule, constructor, opts)
}

func (r *RiverRuntime) addPeriodicSchedule(schedule river.PeriodicSchedule, constructor river.PeriodicJobConstructor, opts *PeriodicJobOptions) error {
	if constructor == nil {
		return ErrNilPeriodicConstructor
	}
	wrapped := wrapPeriodicConstructor(constructor, opts)
	var riverOpts *river.PeriodicJobOpts
	if opts != nil && (opts.ID != "" || opts.RunOnStart) {
		riverOpts = &river.PeriodicJobOpts{
			ID:         opts.ID,
			RunOnStart: opts.RunOnStart,
		}
	}
	pj := river.NewPeriodicJob(schedule, wrapped, riverOpts)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started && r.client != nil {
		_, err := r.client.PeriodicJobs().AddSafely(pj)
		return err
	}
	r.periodicJobs = append(r.periodicJobs, pj)
	return nil
}

func wrapPeriodicConstructor(constructor river.PeriodicJobConstructor, opts *PeriodicJobOptions) river.PeriodicJobConstructor {
	if opts == nil || (opts.InsertOpts == nil && isZeroUniqueOpts(opts.UniqueOpts)) {
		return constructor
	}
	optsCopy := *opts
	if opts.InsertOpts != nil {
		insertCopy := *opts.InsertOpts
		if opts.InsertOpts.Tags != nil {
			insertCopy.Tags = slices.Clone(opts.InsertOpts.Tags)
		}
		if opts.InsertOpts.Metadata != nil {
			insertCopy.Metadata = slices.Clone(opts.InsertOpts.Metadata)
		}
		optsCopy.InsertOpts = &insertCopy
	}
	return func() (river.JobArgs, *river.InsertOpts) {
		args, ctorOpts := constructor()
		if args == nil {
			return nil, nil
		}
		return args, mergePeriodicInsertOpts(ctorOpts, &optsCopy)
	}
}

func mergePeriodicInsertOpts(ctorOpts *river.InsertOpts, periodicOpts *PeriodicJobOptions) *river.InsertOpts {
	var merged river.InsertOpts
	if periodicOpts != nil && periodicOpts.InsertOpts != nil {
		merged = *periodicOpts.InsertOpts
	}
	if periodicOpts != nil && !isZeroUniqueOpts(periodicOpts.UniqueOpts) && isZeroUniqueOpts(merged.UniqueOpts) {
		merged.UniqueOpts = periodicOpts.UniqueOpts
	}
	if ctorOpts != nil {
		if ctorOpts.MaxAttempts != 0 {
			merged.MaxAttempts = ctorOpts.MaxAttempts
		}
		if len(ctorOpts.Metadata) > 0 {
			merged.Metadata = ctorOpts.Metadata
		}
		if ctorOpts.Pending {
			merged.Pending = true
		}
		if ctorOpts.Priority != 0 {
			merged.Priority = ctorOpts.Priority
		}
		if ctorOpts.Queue != "" {
			merged.Queue = ctorOpts.Queue
		}
		if !ctorOpts.ScheduledAt.IsZero() {
			merged.ScheduledAt = ctorOpts.ScheduledAt
		}
		if len(ctorOpts.Tags) > 0 {
			merged.Tags = ctorOpts.Tags
		}
		if !isZeroUniqueOpts(ctorOpts.UniqueOpts) {
			merged.UniqueOpts = ctorOpts.UniqueOpts
		}
	}
	return &merged
}

func isZeroUniqueOpts(u river.UniqueOpts) bool {
	return !u.ByArgs && u.ByPeriod == 0 && !u.ByQueue && len(u.ByState) == 0 && !u.ExcludeKind
}

// Start 初始化底层 River 客户端并启动后台拉取、选主与周期调度循环。
// 所有作业上下文均派生自传入的 ctx。
func (r *RiverRuntime) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started {
		return ErrRiverRuntimeStarted
	}

	middlewares := make([]rivertype.Middleware, 0, len(r.cfg.Middleware)+1)
	middlewares = append(middlewares, NewRiverObservabilityMiddleware(r.cfg.ServiceName, r.cfg.Metrics))
	middlewares = append(middlewares, r.cfg.Middleware...)

	riverLogger := r.cfg.Logger
	if riverLogger == nil {
		riverLogger = defaultRiverLogger()
	}

	riverCfg := &river.Config{
		Schema:                      r.cfg.Schema,
		Queues:                      maps.Clone(r.cfg.Queues),
		Workers:                     r.workers,
		PeriodicJobs:                slices.Clone(r.periodicJobs),
		CompletedJobRetentionPeriod: r.cfg.CompletedJobRetentionPeriod,
		CancelledJobRetentionPeriod: r.cfg.CancelledJobRetentionPeriod,
		DiscardedJobRetentionPeriod: r.cfg.DiscardedJobRetentionPeriod,
		JobTimeout:                  r.cfg.JobTimeout,
		RescueStuckJobsAfter:        r.cfg.RescueStuckJobsAfter,
		MaxAttempts:                 r.cfg.MaxAttempts,
		FetchCooldown:               r.cfg.FetchCooldown,
		FetchPollInterval:           r.cfg.FetchPollInterval,
		PollOnly:                    r.cfg.PollOnly,
		RetryPolicy:                 r.cfg.RetryPolicy,
		ErrorHandler:                NewRiverErrorHandler(r.cfg.ServiceName, r.cfg.Metrics, r.cfg.ErrorHandler),
		Middleware:                  middlewares,
		Logger:                      riverLogger,
		TestOnly:                    r.cfg.TestOnly,
	}

	client, err := river.NewClient(riverpgxv5.New(r.pool), riverCfg)
	if err != nil {
		return fmt.Errorf("create river client for schema %q failed: %w", r.cfg.Schema, err)
	}
	if err := client.Start(ctx); err != nil {
		return fmt.Errorf("start river client for schema %q failed: %w", r.cfg.Schema, err)
	}
	r.client = client
	r.started = true
	return nil
}

// Stop 优雅停止 RiverRuntime：停止拉取新作业并等待当前已拉取的作业完成，最长不超过 ctx 预算。
func (r *RiverRuntime) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.Lock()
	client := r.client
	started := r.started
	r.mu.Unlock()

	if !started || client == nil {
		return nil
	}
	err := client.Stop(ctx)
	if err == nil {
		r.mu.Lock()
		if r.client == client {
			r.started = false
			r.client = nil
		}
		r.mu.Unlock()
	}
	return err
}

// StopAndCancel 立即停止拉取新作业并取消全部在途作业上下文，在 ctx 预算内安全返回。
// 未启动或重复调用时幂等返回 nil。
func (r *RiverRuntime) StopAndCancel(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.Lock()
	client := r.client
	started := r.started
	r.mu.Unlock()

	if !started || client == nil {
		return nil
	}
	err := client.StopAndCancel(ctx)
	if err == nil {
		r.mu.Lock()
		if r.client == client {
			r.started = false
			r.client = nil
		}
		r.mu.Unlock()
	}
	return err
}

// Insert 直接通过当前已启动的 RiverRuntime 向本运行时 Schema 异步插入一条作业。
func (r *RiverRuntime) Insert(ctx context.Context, args river.JobArgs, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	client := r.client
	started := r.started
	r.mu.Unlock()

	if !started || client == nil {
		return nil, ErrRiverRuntimeNotStarted
	}
	return client.Insert(ctx, args, opts)
}

// InsertInGormTx 在既有 GORM PostgreSQL 事务内原子向当前运行时的 Schema 插入一条作业。
func (r *RiverRuntime) InsertInGormTx(ctx context.Context, tx *gorm.DB, args river.JobArgs, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	return insertInGormTx(ctx, tx, r.cfg.Schema, args, opts)
}

// InsertInGormTx 在既有 GORM PostgreSQL 事务内原子向指定 River Schema 插入一条作业。
// 内部基于 riverdatabasesql 从 tx.Statement.ConnPool 提取 *sql.Tx，确保外层事务 Commit 时作业入队，
// Rollback 时作业同步回滚。schema 必须经 ValidateRiverSchema 校验通过。
func InsertInGormTx[T river.JobArgs](ctx context.Context, tx *gorm.DB, schema string, args T, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	return insertInGormTx(ctx, tx, schema, args, opts)
}

// InsertInSQLTx 在既有标准 *sql.Tx PostgreSQL 事务内原子向指定 River Schema 插入一条作业。
// sqlDB 可为空（仅执行事务内插入时 riverdatabasesql 仅依赖 sqlTx）。
func InsertInSQLTx[T river.JobArgs](ctx context.Context, sqlDB *sql.DB, sqlTx *sql.Tx, schema string, args T, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	return insertInSQLTx(ctx, sqlDB, sqlTx, schema, args, opts)
}

func insertInGormTx(ctx context.Context, tx *gorm.DB, schema string, args river.JobArgs, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	if err := ValidateRiverSchema(schema); err != nil {
		return nil, err
	}
	if tx == nil {
		return nil, ErrNotInGormTx
	}
	if tx.Dialector == nil || tx.Dialector.Name() != "postgres" {
		return nil, ErrPostgresRequired
	}
	sqlTx, err := extractSQLTx(tx)
	if err != nil {
		return nil, err
	}
	return insertInSQLTx(ctx, nil, sqlTx, schema, args, opts)
}

var sqlInsertClientCache sync.Map // map[string]*river.Client[*sql.Tx]，仅缓存 4 个受管 Schema（不引用 *sql.DB）

func isDefaultRiverSchema(schema string) bool {
	return schema == RiverSchemaAuth ||
		schema == RiverSchemaCommerce ||
		schema == RiverSchemaSystem ||
		schema == RiverSchemaDesk
}

func getInsertOnlySQLClient(schema string) (*river.Client[*sql.Tx], error) {
	if isDefaultRiverSchema(schema) {
		if cached, ok := sqlInsertClientCache.Load(schema); ok {
			return cached.(*river.Client[*sql.Tx]), nil
		}
		client, err := river.NewClient(riverdatabasesql.New(nil), &river.Config{
			Schema:              schema,
			SkipUnknownJobCheck: true,
			Logger:              defaultRiverLogger(),
		})
		if err != nil {
			return nil, fmt.Errorf("create river sql insert client for schema %q failed: %w", schema, err)
		}
		actual, _ := sqlInsertClientCache.LoadOrStore(schema, client)
		return actual.(*river.Client[*sql.Tx]), nil
	}

	client, err := river.NewClient(riverdatabasesql.New(nil), &river.Config{
		Schema:              schema,
		SkipUnknownJobCheck: true,
		Logger:              defaultRiverLogger(),
	})
	if err != nil {
		return nil, fmt.Errorf("create river sql insert client for schema %q failed: %w", schema, err)
	}
	return client, nil
}

func insertInSQLTx(ctx context.Context, _ *sql.DB, sqlTx *sql.Tx, schema string, args river.JobArgs, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateRiverSchema(schema); err != nil {
		return nil, err
	}
	if sqlTx == nil {
		return nil, ErrNotInGormTx
	}
	client, err := getInsertOnlySQLClient(schema)
	if err != nil {
		return nil, err
	}
	return client.InsertTx(ctx, sqlTx, args, opts)
}

func defaultRiverLogger() *slog.Logger {
	return logger.SlogWithLevel("river", logger.LevelWarn)
}

func extractSQLTx(tx *gorm.DB) (*sql.Tx, error) {
	if tx == nil || tx.Statement == nil || tx.Statement.ConnPool == nil {
		return nil, ErrNotInGormTx
	}
	switch cp := tx.Statement.ConnPool.(type) {
	case *sql.Tx:
		return cp, nil
	case *gorm.PreparedStmtTX:
		if sqlTx, ok := cp.Tx.(*sql.Tx); ok {
			return sqlTx, nil
		}
	}
	return nil, ErrNotInGormTx
}
