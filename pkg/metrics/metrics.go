// Package metrics 提供基于 Prometheus 的 HTTP、gRPC、数据库与后台任务核心监控指标采集、中间件打点与 /metrics 暴露能力。
package metrics

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/httputil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	// JobResultOK 表示后台任务单次执行成功。
	JobResultOK = "ok"
	// JobResultError 表示后台任务单次执行失败（含待重试的中间错误）。
	JobResultError = "error"
	// JobResultPanic 表示后台任务执行过程中发生未捕获 Panic。
	JobResultPanic = "panic"
	// JobResultDiscarded 表示后台任务耗尽最大重试次数被最终丢弃。
	JobResultDiscarded = "discarded"
	// JobResultSkipped 表示后台任务因分布式锁已被占用等原因主动跳过本次执行。
	JobResultSkipped = "skipped"

	// MQPublishResultOK 表示消息队列消息发布成功。
	MQPublishResultOK = "ok"
	// MQPublishResultError 表示消息队列消息发布失败。
	MQPublishResultError = "error"
	// MQPublishResultDropped 表示有界异步缓冲满或已关闭导致消息被丢弃。
	MQPublishResultDropped = "dropped"
	// MQPublishResultFallback 表示消息发布失败或异步缓冲拥塞后降级写入兜底记录器。
	MQPublishResultFallback = "fallback"

	// MQConsumeModeQueue 表示消息队列集群竞争消费模式（Queue/Consumer Group）。
	MQConsumeModeQueue = "queue"
	// MQConsumeModeBroadcast 表示消息队列全实例广播消费模式（Broadcast）。
	MQConsumeModeBroadcast = "broadcast"
	// MQConsumeModeMemory 表示消息队列进程内内存消费模式（Memory）。
	MQConsumeModeMemory = "memory"

	// MQConsumeResultOK 表示消息队列单次消费处理成功。
	MQConsumeResultOK = "ok"
	// MQConsumeResultRetry 表示消息队列单次消费失败并触发重试。
	MQConsumeResultRetry = "retry"
	// MQConsumeResultDLQ 表示消息队列消费重试耗尽或超限后转发至死信队列（DLQ）。
	MQConsumeResultDLQ = "dlq"
	// MQConsumeResultPanic 表示消息队列消费处理过程中发生未捕获 Panic。
	MQConsumeResultPanic = "panic"
	// MQConsumeResultReclaimed 表示消息从崩溃或超时消费者的 Pending 列表中被回收认领。
	MQConsumeResultReclaimed = "reclaimed"

	// MQStreamStateLength 表示 Redis Stream 当前总消息长度（XLEN）。
	MQStreamStateLength = "length"
	// MQStreamStatePending 表示 Redis Stream 消费组中未 ACK 的挂起消息数（XPENDING）。
	MQStreamStatePending = "pending"

	// LogPipelineResultQueued 表示日志条目成功进入异步日志管线缓冲队列。
	LogPipelineResultQueued = "queued"
	// LogPipelineResultOK 表示异步日志管线后台投递至消息队列成功。
	LogPipelineResultOK = "ok"
	// LogPipelineResultError 表示异步日志管线后台投递失败且无可用降级记录器。
	LogPipelineResultError = "error"
	// LogPipelineResultDropped 表示异步日志管线缓冲满或已关闭导致条目被丢弃。
	LogPipelineResultDropped = "dropped"
	// LogPipelineResultFallback 表示异步日志管线后台投递失败后降级写入兜底记录器。
	LogPipelineResultFallback = "fallback"
)

// defaultJobDurationBuckets 定义覆盖 5ms 至 5min 的后台任务执行耗时分桶。
var defaultJobDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300}

// Collector 封装统一的 HTTP、gRPC、数据库与后台任务 Prometheus 监控指标收集器。
type Collector struct {
	// Registry 当前收集器绑定的 Prometheus 注册表。
	Registry *prometheus.Registry
	// HTTPRequestsTotal HTTP 请求总数计数器（标签：service, method, path, status）。
	HTTPRequestsTotal *prometheus.CounterVec
	// HTTPRequestDurationSeconds HTTP 请求耗时直方图（标签：service, method, path）。
	HTTPRequestDurationSeconds *prometheus.HistogramVec
	// GRPCRequestsTotal gRPC 调用总数计数器（标签：service, method, code）。
	GRPCRequestsTotal *prometheus.CounterVec
	// GRPCRequestDurationSeconds gRPC 调用耗时直方图（标签：service, method）。
	GRPCRequestDurationSeconds *prometheus.HistogramVec
	// DBQueriesTotal 数据库 SQL 操作总数计数器（标签：table, operation, status）。
	DBQueriesTotal *prometheus.CounterVec
	// DBQueryDurationSeconds 数据库 SQL 操作耗时直方图（标签：table, operation）。
	DBQueryDurationSeconds *prometheus.HistogramVec
	// SettingsReadsTotal 运行时配置读取计数器（标签：namespace, key, mode, result）。
	SettingsReadsTotal *prometheus.CounterVec
	// SettingsInvalidationsTotal 运行时配置缓存失效计数器（标签：namespace, key, result）。
	SettingsInvalidationsTotal *prometheus.CounterVec
	// JobRunsTotal 后台任务执行结果总数计数器（标签：service, job, result）。
	JobRunsTotal *prometheus.CounterVec
	// JobDurationSeconds 后台任务单次执行耗时直方图（标签：service, job）。
	JobDurationSeconds *prometheus.HistogramVec
	// JobLastSuccessTimestampSeconds 后台任务最近一次成功完成的 Unix 秒级时间戳（标签：service, job）。
	JobLastSuccessTimestampSeconds *prometheus.GaugeVec
	// JobInFlight 当前正在执行中的后台任务并发数（标签：service, job）。
	JobInFlight *prometheus.GaugeVec
	// JobBacklogItems 后台队列或发件箱积压/死信条目数（标签：service, queue, state）。
	JobBacklogItems *prometheus.GaugeVec
	// MQPublishTotal 消息队列发布总数计数器（标签：service, topic, result）。
	MQPublishTotal *prometheus.CounterVec
	// MQConsumeTotal 消息队列消费结果总数计数器（标签：service, topic, mode, result）。
	MQConsumeTotal *prometheus.CounterVec
	// MQConsumeDurationSeconds 消息队列单次消费处理耗时直方图（标签：service, topic, mode）。
	MQConsumeDurationSeconds *prometheus.HistogramVec
	// MQStreamBacklog Redis Stream 积压长度或 Pending 条目数（标签：service, topic, state）。
	MQStreamBacklog *prometheus.GaugeVec
	// LogPipelineEventsTotal 异步日志管线事件总数计数器（标签：service, topic, result）。
	LogPipelineEventsTotal *prometheus.CounterVec
}

var (
	defaultOnce         sync.Once
	defaultCollector    *Collector
	registerDefaultOnce sync.Once
	registerDefaultErr  error
)

// NewCollector 创建并注册一个独立的 Prometheus 指标收集器实例。
func NewCollector() *Collector {
	reg := prometheus.NewRegistry()

	httpReqs := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_http_requests_total",
			Help: "Total number of HTTP requests processed by go-blade services.",
		},
		[]string{"service", "method", "path", "status"},
	)

	httpDur := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "blade_http_request_duration_seconds",
			Help:    "HTTP request latency distributions in seconds for go-blade services.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"service", "method", "path"},
	)

	grpcReqs := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_grpc_requests_total",
			Help: "Total number of gRPC requests processed by go-blade services.",
		},
		[]string{"service", "method", "code"},
	)

	grpcDur := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "blade_grpc_request_duration_seconds",
			Help:    "gRPC request latency distributions in seconds for go-blade services.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"service", "method"},
	)

	dbQueries := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_db_queries_total",
			Help: "Total number of database SQL operations executed by go-blade services.",
		},
		[]string{"table", "operation", "status"},
	)

	dbDur := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "blade_db_query_duration_seconds",
			Help:    "Database SQL query latency distributions in seconds for go-blade services.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"table", "operation"},
	)

	settingsReads := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_settings_reads_total",
			Help: "Total number of runtime settings reads by namespace, key, mode and result.",
		},
		[]string{"namespace", "key", "mode", "result"},
	)

	settingsInvalidations := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_settings_invalidations_total",
			Help: "Total number of runtime settings cache invalidation attempts by namespace, key and result.",
		},
		[]string{"namespace", "key", "result"},
	)

	jobRuns := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_job_runs_total",
			Help: "Total number of background job executions by service, job and result.",
		},
		[]string{"service", "job", "result"},
	)

	jobDur := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "blade_job_duration_seconds",
			Help:    "Background job execution latency distributions in seconds by service and job.",
			Buckets: defaultJobDurationBuckets,
		},
		[]string{"service", "job"},
	)

	jobLastSuccess := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "blade_job_last_success_timestamp_seconds",
			Help: "Unix timestamp in seconds of the most recent successful background job run.",
		},
		[]string{"service", "job"},
	)

	jobInFlight := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "blade_job_in_flight",
			Help: "Current number of in-flight background job executions by service and job.",
		},
		[]string{"service", "job"},
	)

	jobBacklog := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "blade_job_backlog_items",
			Help: "Current number of queued, delayed or dead-lettered background items by service, queue and state.",
		},
		[]string{"service", "queue", "state"},
	)

	mqPublishTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_mq_publish_total",
			Help: "Total number of message queue publish attempts by service, topic and result.",
		},
		[]string{"service", "topic", "result"},
	)

	mqConsumeTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_mq_consume_total",
			Help: "Total number of message queue consumption outcomes by service, topic, mode and result.",
		},
		[]string{"service", "topic", "mode", "result"},
	)

	mqConsumeDuration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "blade_mq_consume_duration_seconds",
			Help:    "Message queue consumption latency distributions in seconds by service, topic and mode.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"service", "topic", "mode"},
	)

	mqStreamBacklog := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "blade_mq_stream_backlog",
			Help: "Current Redis Stream length or pending entries count by service, topic and state.",
		},
		[]string{"service", "topic", "state"},
	)

	logPipelineEventsTotal := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "blade_logpipeline_events_total",
			Help: "Total number of asynchronous log pipeline events by service, topic and result.",
		},
		[]string{"service", "topic", "result"},
	)

	c := &Collector{
		Registry:                       reg,
		HTTPRequestsTotal:              httpReqs,
		HTTPRequestDurationSeconds:     httpDur,
		GRPCRequestsTotal:              grpcReqs,
		GRPCRequestDurationSeconds:     grpcDur,
		DBQueriesTotal:                 dbQueries,
		DBQueryDurationSeconds:         dbDur,
		SettingsReadsTotal:             settingsReads,
		SettingsInvalidationsTotal:     settingsInvalidations,
		JobRunsTotal:                   jobRuns,
		JobDurationSeconds:             jobDur,
		JobLastSuccessTimestampSeconds: jobLastSuccess,
		JobInFlight:                    jobInFlight,
		JobBacklogItems:                jobBacklog,
		MQPublishTotal:                 mqPublishTotal,
		MQConsumeTotal:                 mqConsumeTotal,
		MQConsumeDurationSeconds:       mqConsumeDuration,
		MQStreamBacklog:                mqStreamBacklog,
		LogPipelineEventsTotal:         logPipelineEventsTotal,
	}
	reg.MustRegister(c.collectors()...)
	return c
}

func (c *Collector) collectors() []prometheus.Collector {
	if c == nil {
		return nil
	}
	all := make([]prometheus.Collector, 0, 18)
	appendIfNonNil := func(col prometheus.Collector, nonNil bool) {
		if nonNil {
			all = append(all, col)
		}
	}
	appendIfNonNil(c.HTTPRequestsTotal, c.HTTPRequestsTotal != nil)
	appendIfNonNil(c.HTTPRequestDurationSeconds, c.HTTPRequestDurationSeconds != nil)
	appendIfNonNil(c.GRPCRequestsTotal, c.GRPCRequestsTotal != nil)
	appendIfNonNil(c.GRPCRequestDurationSeconds, c.GRPCRequestDurationSeconds != nil)
	appendIfNonNil(c.DBQueriesTotal, c.DBQueriesTotal != nil)
	appendIfNonNil(c.DBQueryDurationSeconds, c.DBQueryDurationSeconds != nil)
	appendIfNonNil(c.SettingsReadsTotal, c.SettingsReadsTotal != nil)
	appendIfNonNil(c.SettingsInvalidationsTotal, c.SettingsInvalidationsTotal != nil)
	appendIfNonNil(c.JobRunsTotal, c.JobRunsTotal != nil)
	appendIfNonNil(c.JobDurationSeconds, c.JobDurationSeconds != nil)
	appendIfNonNil(c.JobLastSuccessTimestampSeconds, c.JobLastSuccessTimestampSeconds != nil)
	appendIfNonNil(c.JobInFlight, c.JobInFlight != nil)
	appendIfNonNil(c.JobBacklogItems, c.JobBacklogItems != nil)
	appendIfNonNil(c.MQPublishTotal, c.MQPublishTotal != nil)
	appendIfNonNil(c.MQConsumeTotal, c.MQConsumeTotal != nil)
	appendIfNonNil(c.MQConsumeDurationSeconds, c.MQConsumeDurationSeconds != nil)
	appendIfNonNil(c.MQStreamBacklog, c.MQStreamBacklog != nil)
	appendIfNonNil(c.LogPipelineEventsTotal, c.LogPipelineEventsTotal != nil)
	return all
}

// RegisterTo 将当前 Collector 持有的全部 18 项 blade_* 指标集注册到目标 Prometheus Registerer。
// 若目标中已存在同名指标（prometheus.AlreadyRegisteredError）则视为幂等已注册并忽略。
func (c *Collector) RegisterTo(reg prometheus.Registerer) error {
	if c == nil {
		return errors.New("metrics: collector is nil")
	}
	if reg == nil {
		return errors.New("metrics: registerer is nil")
	}
	for _, col := range c.collectors() {
		if err := reg.Register(col); err != nil {
			var alreadyRegistered prometheus.AlreadyRegisteredError
			if errors.As(err, &alreadyRegistered) {
				continue
			}
			return err
		}
	}
	return nil
}

// RegisterToDefaultPrometheus 将全局默认 Collector 的全部 blade_* 指标幂等注册至 prometheus.DefaultRegisterer。
// 内部使用 sync.Once 保证并发安全与幂等，仅在需要通过 go-zero 独立 Prometheus 端口暴露指标时按需调用。
func RegisterToDefaultPrometheus() error {
	registerDefaultOnce.Do(func() {
		registerDefaultErr = DefaultCollector().RegisterTo(prometheus.DefaultRegisterer)
	})
	return registerDefaultErr
}

// DefaultCollector 获取全局默认的 Prometheus 指标收集器单例。
func DefaultCollector() *Collector {
	defaultOnce.Do(func() {
		defaultCollector = NewCollector()
	})
	return defaultCollector
}

// RecordHTTP 在当前 Collector 中记录一次 HTTP 请求的状态码计数与耗时。
func (c *Collector) RecordHTTP(service, method, path, status string, duration time.Duration) {
	if c == nil {
		return
	}
	if strings.TrimSpace(service) == "" {
		service = "go-blade-http"
	}
	if strings.TrimSpace(method) == "" {
		method = "UNKNOWN"
	}
	if strings.TrimSpace(path) == "" {
		path = "/"
	}
	if strings.TrimSpace(status) == "" {
		status = "200"
	}
	c.HTTPRequestsTotal.WithLabelValues(service, method, path, status).Inc()
	c.HTTPRequestDurationSeconds.WithLabelValues(service, method, path).Observe(duration.Seconds())
}

// RecordGRPC 在当前 Collector 中记录一次 gRPC 调用的状态码计数与耗时。
func (c *Collector) RecordGRPC(service, method, code string, duration time.Duration) {
	if c == nil {
		return
	}
	if strings.TrimSpace(service) == "" {
		service = "go-blade-grpc"
	}
	if strings.TrimSpace(method) == "" {
		method = "unknown"
	}
	if strings.TrimSpace(code) == "" {
		code = "OK"
	}
	c.GRPCRequestsTotal.WithLabelValues(service, method, code).Inc()
	c.GRPCRequestDurationSeconds.WithLabelValues(service, method).Observe(duration.Seconds())
}

// Handler 返回当前 Collector 绑定的 Prometheus HTTP 导出处理器。
func (c *Collector) Handler() http.HandlerFunc {
	if c == nil || c.Registry == nil {
		return promhttp.Handler().ServeHTTP
	}
	return promhttp.HandlerFor(c.Registry, promhttp.HandlerOpts{}).ServeHTTP
}

// MetricsHandler 暴露全局默认 Collector 的标准 Prometheus /metrics HTTP 端点。
func MetricsHandler() http.HandlerFunc {
	return DefaultCollector().Handler()
}

// RecordGRPC 向全局默认 Collector 记录一次 gRPC 请求的调用次数、状态码与耗时指标。
func RecordGRPC(service, method, code string, duration time.Duration) {
	DefaultCollector().RecordGRPC(service, method, code, duration)
}

// RecordHTTP 向全局默认 Collector 记录一次 HTTP 请求的调用次数、状态码与耗时指标。
func RecordHTTP(service, method, path, status string, duration time.Duration) {
	DefaultCollector().RecordHTTP(service, method, path, status, duration)
}

// RecordDB 在当前 Collector 中记录一次数据库 SQL 操作的状态计数与耗时直方图。
func (c *Collector) RecordDB(table, operation, status string, duration time.Duration) {
	if c == nil || c.DBQueriesTotal == nil || c.DBQueryDurationSeconds == nil {
		return
	}
	if strings.TrimSpace(table) == "" {
		table = "unknown"
	}
	if strings.TrimSpace(operation) == "" {
		operation = "query"
	}
	if strings.TrimSpace(status) == "" {
		status = "OK"
	}
	c.DBQueriesTotal.WithLabelValues(table, operation, status).Inc()
	c.DBQueryDurationSeconds.WithLabelValues(table, operation).Observe(duration.Seconds())
}

// RecordDB 向全局默认 Collector 记录一次数据库 SQL 操作的调用次数、状态与耗时指标。
func RecordDB(table, operation, status string, duration time.Duration) {
	DefaultCollector().RecordDB(table, operation, status, duration)
}

// RecordSettingsRead 记录一次运行时配置读取的命名空间、键、模式与结果状态。
func (c *Collector) RecordSettingsRead(namespace, key, mode, result string) {
	if c == nil || c.SettingsReadsTotal == nil {
		return
	}
	if strings.TrimSpace(namespace) == "" {
		namespace = "unknown"
	}
	if strings.TrimSpace(key) == "" {
		key = "unknown"
	}
	if strings.TrimSpace(mode) == "" {
		mode = "unknown"
	}
	if strings.TrimSpace(result) == "" {
		result = "unknown"
	}
	c.SettingsReadsTotal.WithLabelValues(namespace, key, mode, result).Inc()
}

// RecordSettingsRead 向全局默认 Collector 记录一次运行时配置读取指标。
func RecordSettingsRead(namespace, key, mode, result string) {
	DefaultCollector().RecordSettingsRead(namespace, key, mode, result)
}

// RecordSettingsInvalidation 记录一次运行时配置缓存失效尝试的命名空间、键与结果状态。
func (c *Collector) RecordSettingsInvalidation(namespace, key, result string) {
	if c == nil || c.SettingsInvalidationsTotal == nil {
		return
	}
	if strings.TrimSpace(namespace) == "" {
		namespace = "unknown"
	}
	if strings.TrimSpace(key) == "" {
		key = "unknown"
	}
	if strings.TrimSpace(result) == "" {
		result = "unknown"
	}
	c.SettingsInvalidationsTotal.WithLabelValues(namespace, key, result).Inc()
}

// RecordSettingsInvalidation 向全局默认 Collector 记录一次运行时配置缓存失效指标。
func RecordSettingsInvalidation(namespace, key, result string) {
	DefaultCollector().RecordSettingsInvalidation(namespace, key, result)
}

func normalizeLowCardinalityLabel(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "unknown"
	}
	return trimmed
}

func normalizeJobResult(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case JobResultOK:
		return JobResultOK
	case JobResultError:
		return JobResultError
	case JobResultPanic:
		return JobResultPanic
	case JobResultDiscarded:
		return JobResultDiscarded
	case JobResultSkipped:
		return JobResultSkipped
	default:
		return JobResultError
	}
}

// RecordJobRun 在当前 Collector 中记录一次后台任务执行的结果计数、耗时直方图与最近成功时间戳。
// result 严格归一化至 ok / error / panic / discarded / skipped 五项枚举，空标签统一兜底为 unknown。
// 当 duration >= 0 且 result 不为 skipped 时同步记录 blade_job_duration_seconds；
// 当 result 为 ok 时同步刷新 blade_job_last_success_timestamp_seconds。
func (c *Collector) RecordJobRun(service, job, result string, duration time.Duration) {
	if c == nil || c.JobRunsTotal == nil {
		return
	}
	svc := normalizeLowCardinalityLabel(service)
	jobName := normalizeLowCardinalityLabel(job)
	normResult := normalizeJobResult(result)

	c.JobRunsTotal.WithLabelValues(svc, jobName, normResult).Inc()
	if duration >= 0 && normResult != JobResultSkipped && c.JobDurationSeconds != nil {
		c.JobDurationSeconds.WithLabelValues(svc, jobName).Observe(duration.Seconds())
	}
	if normResult == JobResultOK && c.JobLastSuccessTimestampSeconds != nil {
		c.JobLastSuccessTimestampSeconds.WithLabelValues(svc, jobName).SetToCurrentTime()
	}
}

// RecordJobRun 向全局默认 Collector 记录一次后台任务执行结果、耗时与最近成功时间戳。
func RecordJobRun(service, job, result string, duration time.Duration) {
	DefaultCollector().RecordJobRun(service, job, result, duration)
}

// ObserveJobDuration 在当前 Collector 中单独记录一次后台任务的执行耗时（不递增运行结果计数）。
func (c *Collector) ObserveJobDuration(service, job string, duration time.Duration) {
	if c == nil || c.JobDurationSeconds == nil {
		return
	}
	if duration < 0 {
		duration = 0
	}
	svc := normalizeLowCardinalityLabel(service)
	jobName := normalizeLowCardinalityLabel(job)
	c.JobDurationSeconds.WithLabelValues(svc, jobName).Observe(duration.Seconds())
}

// ObserveJobDuration 向全局默认 Collector 单独记录一次后台任务的执行耗时。
func ObserveJobDuration(service, job string, duration time.Duration) {
	DefaultCollector().ObserveJobDuration(service, job, duration)
}

// AddJobInFlight 在当前 Collector 中增减指定后台任务的在途并发执行计数（+1 进入，-1 退出）。
func (c *Collector) AddJobInFlight(service, job string, delta float64) {
	if c == nil || c.JobInFlight == nil {
		return
	}
	svc := normalizeLowCardinalityLabel(service)
	jobName := normalizeLowCardinalityLabel(job)
	c.JobInFlight.WithLabelValues(svc, jobName).Add(delta)
}

// AddJobInFlight 向全局默认 Collector 增减指定后台任务的在途并发执行计数。
func AddJobInFlight(service, job string, delta float64) {
	DefaultCollector().AddJobInFlight(service, job, delta)
}

// SetJobBacklog 在当前 Collector 中设置指定服务、队列与状态维度的积压/死信条目数。
func (c *Collector) SetJobBacklog(service, queue, state string, count float64) {
	if c == nil || c.JobBacklogItems == nil {
		return
	}
	if count < 0 {
		count = 0
	}
	svc := normalizeLowCardinalityLabel(service)
	q := normalizeLowCardinalityLabel(queue)
	st := normalizeLowCardinalityLabel(state)
	c.JobBacklogItems.WithLabelValues(svc, q, st).Set(count)
}

// SetJobBacklog 向全局默认 Collector 设置指定服务、队列与状态维度的积压/死信条目数。
func SetJobBacklog(service, queue, state string, count float64) {
	DefaultCollector().SetJobBacklog(service, queue, state, count)
}

func normalizeMQPublishResult(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MQPublishResultOK:
		return MQPublishResultOK
	case MQPublishResultError:
		return MQPublishResultError
	case MQPublishResultDropped:
		return MQPublishResultDropped
	case MQPublishResultFallback:
		return MQPublishResultFallback
	default:
		return MQPublishResultError
	}
}

func normalizeMQConsumeMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MQConsumeModeQueue:
		return MQConsumeModeQueue
	case MQConsumeModeBroadcast:
		return MQConsumeModeBroadcast
	case MQConsumeModeMemory:
		return MQConsumeModeMemory
	default:
		return "unknown"
	}
}

func normalizeMQConsumeResult(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MQConsumeResultOK:
		return MQConsumeResultOK
	case MQConsumeResultRetry:
		return MQConsumeResultRetry
	case MQConsumeResultDLQ:
		return MQConsumeResultDLQ
	case MQConsumeResultPanic:
		return MQConsumeResultPanic
	case MQConsumeResultReclaimed:
		return MQConsumeResultReclaimed
	default:
		return "unknown"
	}
}

func normalizeMQStreamState(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case MQStreamStateLength:
		return MQStreamStateLength
	case MQStreamStatePending:
		return MQStreamStatePending
	default:
		return "unknown"
	}
}

// RecordMQPublish 在当前 Collector 中记录一次消息队列发布结果计数。
// result 严格归一化至 ok / error / dropped / fallback 四项低基数枚举，空 service 或 topic 兜底为 unknown。
func (c *Collector) RecordMQPublish(service, topic, result string) {
	if c == nil || c.MQPublishTotal == nil {
		return
	}
	svc := normalizeLowCardinalityLabel(service)
	tp := normalizeLowCardinalityLabel(topic)
	res := normalizeMQPublishResult(result)
	c.MQPublishTotal.WithLabelValues(svc, tp, res).Inc()
}

// RecordMQPublish 向全局默认 Collector 记录一次消息队列发布结果计数。
func RecordMQPublish(service, topic, result string) {
	DefaultCollector().RecordMQPublish(service, topic, result)
}

// RecordMQConsume 在当前 Collector 中记录一次消息队列消费结果计数与耗时直方图。
// mode 严格归一化至 queue / broadcast / memory（未识别值兜底为 unknown）；
// result 严格归一化至 ok / retry / dlq / panic / reclaimed（未识别值兜底为 unknown）；
// 当 duration >= 0 时同步记录 blade_mq_consume_duration_seconds。
func (c *Collector) RecordMQConsume(service, topic, mode, result string, duration time.Duration) {
	if c == nil || c.MQConsumeTotal == nil {
		return
	}
	svc := normalizeLowCardinalityLabel(service)
	tp := normalizeLowCardinalityLabel(topic)
	md := normalizeMQConsumeMode(mode)
	res := normalizeMQConsumeResult(result)

	c.MQConsumeTotal.WithLabelValues(svc, tp, md, res).Inc()
	if duration >= 0 && c.MQConsumeDurationSeconds != nil {
		c.MQConsumeDurationSeconds.WithLabelValues(svc, tp, md).Observe(duration.Seconds())
	}
}

// RecordMQConsume 向全局默认 Collector 记录一次消息队列消费结果计数与耗时指标。
func RecordMQConsume(service, topic, mode, result string, duration time.Duration) {
	DefaultCollector().RecordMQConsume(service, topic, mode, result, duration)
}

// SetMQStreamBacklog 在当前 Collector 中设置 Redis Stream 积压长度或 Pending 条目数。
// state 严格归一化至 length / pending（未识别值兜底为 unknown），负数计数自动归零。
func (c *Collector) SetMQStreamBacklog(service, topic, state string, count float64) {
	if c == nil || c.MQStreamBacklog == nil {
		return
	}
	if count < 0 {
		count = 0
	}
	svc := normalizeLowCardinalityLabel(service)
	tp := normalizeLowCardinalityLabel(topic)
	st := normalizeMQStreamState(state)
	c.MQStreamBacklog.WithLabelValues(svc, tp, st).Set(count)
}

// SetMQStreamBacklog 向全局默认 Collector 设置 Redis Stream 积压长度或 Pending 条目数。
func SetMQStreamBacklog(service, topic, state string, count float64) {
	DefaultCollector().SetMQStreamBacklog(service, topic, state, count)
}

func normalizeLogPipelineResult(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case LogPipelineResultQueued:
		return LogPipelineResultQueued
	case LogPipelineResultOK:
		return LogPipelineResultOK
	case LogPipelineResultError:
		return LogPipelineResultError
	case LogPipelineResultDropped:
		return LogPipelineResultDropped
	case LogPipelineResultFallback:
		return LogPipelineResultFallback
	default:
		return LogPipelineResultError
	}
}

// RecordLogPipelineEvent 在当前 Collector 中记录一次异步日志管线事件计数。
// result 严格归一化至 queued / dropped / fallback / ok / error 五项低基数枚举，空 service 或 topic 兜底为 unknown。
func (c *Collector) RecordLogPipelineEvent(service, topic, result string) {
	if c == nil || c.LogPipelineEventsTotal == nil {
		return
	}
	svc := normalizeLowCardinalityLabel(service)
	tp := normalizeLowCardinalityLabel(topic)
	res := normalizeLogPipelineResult(result)
	c.LogPipelineEventsTotal.WithLabelValues(svc, tp, res).Inc()
}

// RecordLogPipelineEvent 向全局默认 Collector 记录一次异步日志管线事件计数。
func RecordLogPipelineEvent(service, topic, result string) {
	DefaultCollector().RecordLogPipelineEvent(service, topic, result)
}

// PathNormalizer 定义针对特定业务路径前缀的自定义归一化函数。
// 参数 rawPath 已确保以 "/" 开头；若匹配自定义规则，返回归一化路径与 true，否则返回 "", false。
type PathNormalizer func(rawPath string) (string, bool)

var (
	pathNormalizersMu sync.RWMutex
	pathNormalizers   []PathNormalizer
)

// RegisterPathNormalizer 注册自定义路径归一化规则，用于在默认动态段折叠前归一化特定业务路径前缀。
func RegisterPathNormalizer(fn PathNormalizer) {
	if fn == nil {
		return
	}
	pathNormalizersMu.Lock()
	defer pathNormalizersMu.Unlock()
	pathNormalizers = append(pathNormalizers, fn)
}

// ResetPathNormalizers 清空已注册的自定义路径归一化规则（主要用于单元测试隔离）。
func ResetPathNormalizers() {
	pathNormalizersMu.Lock()
	defer pathNormalizersMu.Unlock()
	pathNormalizers = nil
}

// NormalizePath 对 URL Path 执行防高基数归一化处理：
// 将纯数字 ID（如雪花 ID）、UUID 或超长哈希段替换为统一的 ":id" 占位符，并优先匹配已注册的自定义路径归一化规则，防止动态路径撑爆 Prometheus 时间序列内存。
func NormalizePath(rawPath string) string {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" || trimmed == "/" {
		return "/"
	}
	prefixed := trimmed
	if !strings.HasPrefix(prefixed, "/") {
		prefixed = "/" + prefixed
	}
	pathNormalizersMu.RLock()
	normalizers := make([]PathNormalizer, len(pathNormalizers))
	copy(normalizers, pathNormalizers)
	pathNormalizersMu.RUnlock()
	for _, fn := range normalizers {
		if normalized, ok := fn(prefixed); ok {
			return normalized
		}
	}
	parts := strings.Split(trimmed, "/")
	for i, seg := range parts {
		if seg == "" {
			continue
		}
		if isDynamicPathSegment(seg) {
			parts[i] = ":id"
		}
	}
	normalized := strings.Join(parts, "/")
	if !strings.HasPrefix(normalized, "/") {
		normalized = "/" + normalized
	}
	return normalized
}

func isDynamicPathSegment(seg string) bool {
	// 1. 纯数字段（如 "/users/1782390182301"）
	allDigits := true
	for i := 0; i < len(seg); i++ {
		if seg[i] < '0' || seg[i] > '9' {
			allDigits = false
			break
		}
	}
	if allDigits && len(seg) > 0 {
		return true
	}

	// 2. 标准 36 位 UUID 或 32 位 Hex 字符串
	if len(seg) == 36 && seg[8] == '-' && seg[13] == '-' && seg[18] == '-' && seg[23] == '-' {
		return true
	}
	if len(seg) >= 24 {
		allHex := true
		for i := 0; i < len(seg); i++ {
			ch := seg[i]
			if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F') || ch == '-') {
				allHex = false
				break
			}
		}
		if allHex {
			return true
		}
	}
	return false
}

// MetricsMiddleware 构造 HTTP 监控指标采集中间件，自动统计 HTTP 请求次数、响应状态码与耗时直方图。
func MetricsMiddleware(serviceName string) func(http.HandlerFunc) http.HandlerFunc {
	if strings.TrimSpace(serviceName) == "" {
		serviceName = "go-blade-http"
	}
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := httputil.NewStatusWriter(w)

			next(rec, r)

			duration := time.Since(start)
			statusStr := strconv.Itoa(rec.StatusCode())
			normalizedPath := NormalizePath(r.URL.Path)
			DefaultCollector().RecordHTTP(serviceName, r.Method, normalizedPath, statusStr, duration)
		}
	}
}
