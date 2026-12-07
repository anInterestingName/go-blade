package job

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	oteltrace "go.opentelemetry.io/otel/trace"
)

const jobTracerName = "go-blade-job"

// RiverObservabilityMiddleware 是面向 River Worker 的统一可观测性中间件。
// 每次执行作业时开启独立的 OpenTelemetry Root Span（确保下游 GORM SQL / gRPC 拥有完整 TraceID），
// 维护 blade_job_in_flight 与 blade_job_duration_seconds，并在成功时写入 ok 计数与最近成功时间戳；
// 失败与 Panic 计数交由 RiverErrorHandler 统一区分 error / discarded / panic，避免重复计次。
type RiverObservabilityMiddleware struct {
	river.MiddlewareDefaults
	serviceName string
	collector   *metrics.Collector
}

// NewRiverObservabilityMiddleware 创建绑定指定服务名与指标收集器的 River 可观测性中间件。
// collector 为 nil 时默认使用 metrics.DefaultCollector()。
func NewRiverObservabilityMiddleware(serviceName string, collector *metrics.Collector) *RiverObservabilityMiddleware {
	svc := strings.TrimSpace(serviceName)
	if svc == "" {
		svc = "unknown"
	}
	if collector == nil {
		collector = metrics.DefaultCollector()
	}
	return &RiverObservabilityMiddleware{
		serviceName: svc,
		collector:   collector,
	}
}

// Work 拦截单次 River 作业执行，创建 OTel Root Span、记录在途并发与耗时，并在成功时记录 ok 指标。
// 发生 Panic 时记录 Span 异常与耗时后继续向上抛出，交由 River 内置恢复机制触发 ErrorHandler.HandlePanic。
func (m *RiverObservabilityMiddleware) Work(ctx context.Context, job *rivertype.JobRow, doInner func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	kind, jobID, attempt, _, queue := extractRiverJobMeta(job)

	spanCtx, span := otel.Tracer(jobTracerName).Start(
		ctx,
		"job/"+kind,
		oteltrace.WithNewRoot(),
		oteltrace.WithSpanKind(oteltrace.SpanKindInternal),
		oteltrace.WithAttributes(
			attribute.String("service.name", m.serviceName),
			attribute.String("job.kind", kind),
			attribute.Int64("job.id", jobID),
			attribute.Int("job.attempt", attempt),
			attribute.String("job.queue", queue),
		),
	)
	defer span.End()

	m.collector.AddJobInFlight(m.serviceName, kind, 1)
	defer m.collector.AddJobInFlight(m.serviceName, kind, -1)

	start := time.Now()
	panicked := true
	defer func() {
		if !panicked {
			return
		}
		if r := recover(); r != nil {
			summary := sanitizePanicSummary(r)
			span.RecordError(errors.New(summary))
			span.SetStatus(codes.Error, summary)
			m.collector.ObserveJobDuration(m.serviceName, kind, time.Since(start))
			panic(r)
		}
	}()

	err := doInner(spanCtx)
	panicked = false

	duration := time.Since(start)
	if err != nil {
		summary := sanitizePanicSummary(err)
		span.RecordError(errors.New(summary))
		span.SetStatus(codes.Error, summary)
		m.collector.ObserveJobDuration(m.serviceName, kind, duration)
		return err
	}

	m.collector.RecordJobRun(m.serviceName, kind, metrics.JobResultOK, duration)
	return nil
}

// RiverErrorHandler 是面向 River 的脱敏错误与 Panic 处理器。
// 严格禁止输出 job.EncodedArgs 原文，仅记录低敏作业元信息与脱敏错误/堆栈摘要，并按最终态区分 error / discarded / panic 指标。
type RiverErrorHandler struct {
	serviceName string
	collector   *metrics.Collector
	next        river.ErrorHandler
}

// NewRiverErrorHandler 创建 River 脱敏错误与 Panic 处理器；可选传入上游自定义 ErrorHandler 进行链式委托。
func NewRiverErrorHandler(serviceName string, collector *metrics.Collector, next ...river.ErrorHandler) *RiverErrorHandler {
	svc := strings.TrimSpace(serviceName)
	if svc == "" {
		svc = "unknown"
	}
	if collector == nil {
		collector = metrics.DefaultCollector()
	}
	var delegate river.ErrorHandler
	if len(next) > 0 {
		delegate = next[0]
	}
	return &RiverErrorHandler{
		serviceName: svc,
		collector:   collector,
		next:        delegate,
	}
}

// HandleError 处理 River 作业返回错误：按 attempt >= maxAttempts 区分中间重试（error）与最终丢弃（discarded），
// 记录指标并输出脱敏结构化日志（严禁打印 job.EncodedArgs）。
func (h *RiverErrorHandler) HandleError(ctx context.Context, job *rivertype.JobRow, err error) *river.ErrorHandlerResult {
	if ctx == nil {
		ctx = context.Background()
	}
	kind, jobID, attempt, maxAttempts, queue := extractRiverJobMeta(job)
	errSummary := sanitizePanicSummary(err)

	result := metrics.JobResultError
	if maxAttempts > 0 && attempt >= maxAttempts {
		result = metrics.JobResultDiscarded
	}
	h.collector.RecordJobRun(h.serviceName, kind, result, -1)

	if result == metrics.JobResultDiscarded {
		logger.Component("job.river").Error(ctx, "river job discarded after exhausting max attempts",
			logger.Event("job.river.discarded"),
			logger.Bool("alert", true),
			logger.String("severity", "critical"),
			logger.String("job_service", h.serviceName),
			logger.String("job", kind),
			logger.Int64("job_id", jobID),
			logger.String("queue", queue),
			logger.Int("attempt", attempt),
			logger.Int("max_attempts", maxAttempts),
			logger.String("result", result),
			logger.String(logger.FieldError, errSummary),
		)
	} else {
		logger.Component("job.river").Error(ctx, "river job failed and scheduled for retry",
			logger.Event("job.river.retry_scheduled"),
			logger.String("job_service", h.serviceName),
			logger.String("job", kind),
			logger.Int64("job_id", jobID),
			logger.String("queue", queue),
			logger.Int("attempt", attempt),
			logger.Int("max_attempts", maxAttempts),
			logger.String("result", result),
			logger.String(logger.FieldError, errSummary),
		)
	}

	if h.next != nil {
		return h.next.HandleError(ctx, job, err)
	}
	return nil
}

// HandlePanic 处理 River 作业执行期未捕获的 Panic：记录 panic 指标并输出含脱敏堆栈的 Error 日志（严禁打印 job.EncodedArgs）。
func (h *RiverErrorHandler) HandlePanic(ctx context.Context, job *rivertype.JobRow, panicVal any, stackTrace string) *river.ErrorHandlerResult {
	if ctx == nil {
		ctx = context.Background()
	}
	kind, jobID, attempt, maxAttempts, queue := extractRiverJobMeta(job)
	h.collector.RecordJobRun(h.serviceName, kind, metrics.JobResultPanic, -1)

	logger.Component("job.river").Error(ctx, "panic recovered in river worker",
		logger.Event("job.river.panic"),
		logger.String("job_service", h.serviceName),
		logger.String("job", kind),
		logger.Int64("job_id", jobID),
		logger.String("queue", queue),
		logger.Int("attempt", attempt),
		logger.Int("max_attempts", maxAttempts),
		logger.String("result", metrics.JobResultPanic),
		logger.String("panic", sanitizePanicSummary(panicVal)),
		logger.String(logger.FieldStack, sanitizeSensitiveText(stackTrace)),
	)

	if h.next != nil {
		return h.next.HandlePanic(ctx, job, panicVal, stackTrace)
	}
	return nil
}

func extractRiverJobMeta(job *rivertype.JobRow) (kind string, jobID int64, attempt, maxAttempts int, queue string) {
	if job == nil {
		return "unknown", 0, 0, 0, "unknown"
	}
	kind = strings.TrimSpace(job.Kind)
	if kind == "" {
		kind = "unknown"
	}
	queue = strings.TrimSpace(job.Queue)
	if queue == "" {
		queue = river.QueueDefault
	}
	return kind, job.ID, job.Attempt, job.MaxAttempts, queue
}
