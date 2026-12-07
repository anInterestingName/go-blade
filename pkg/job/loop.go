package job

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"runtime/debug"
	"strings"
	"time"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
)

// DefaultLoopInterval 表示 RunLoop 未显式配置轮询间隔时的默认间隔（1 秒）。
const DefaultLoopInterval = time.Second

// LoopConfig 定义高频常驻状态机轮询循环的运行配置。
type LoopConfig struct {
	// Name 指定轮询任务的逻辑名称（用于结构化日志及指标 job 标签）。
	Name string
	// Service 指定所属微服务逻辑名称（用于结构化日志及指标 service 标签）。
	Service string
	// Interval 指定相邻两轮轮询之间的等待间隔（<=0 时回退至 DefaultLoopInterval）。
	Interval time.Duration
	// RunOnStart 为 true 时在进入定时等待前立即执行首轮轮询。
	RunOnStart bool
	// IdleMetrics 控制空闲空轮询（worked=false 且 err=nil）是否上报运行计数指标（默认 false）。
	IdleMetrics bool
	// Metrics 可选独立 Prometheus 指标收集器；nil 时默认使用 metrics.DefaultCollector()。
	Metrics *metrics.Collector
}

// LoopFunc 定义常驻轮询循环的单轮业务执行函数。
// worked 指示本轮是否实际认领或处理了待办条目；err 指示本轮发生的错误。
type LoopFunc func(ctx context.Context) (worked bool, err error)

var (
	panicURICredentialsRe = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://[^/\s:@]+:)([^/\s@]+)(@)`)
	panicSecretKVRe       = regexp.MustCompile(`(?i)\b(password|passwd|pwd|secret|token|authorization|apikey|api_key|private_key)\s*([=:])\s*([^\s,;'"}\]]+)`)
)

const maxSanitizedPanicLen = 512

// RunLoop 以固定周期持续驱动高频状态机轮询函数 fn，并提供单轮 Panic 隔离、黄金指标打点与上下文取消退出。
// 每轮调用均包裹在独立匿名函数中并通过 defer recover() 捕获 Panic，输出带完整堆栈、服务名与任务名的脱敏错误日志后
// 继续下一周期，绝不因单次 Panic 退出循环或导致所在微服务进程崩溃；当 ctx 取消时立即安全返回。
func RunLoop(ctx context.Context, cfg LoopConfig, fn LoopFunc) {
	if fn == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultLoopInterval
	}
	service := strings.TrimSpace(cfg.Service)
	if service == "" {
		service = "unknown"
	}
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = "unnamed"
	}
	collector := cfg.Metrics
	if collector == nil {
		collector = metrics.DefaultCollector()
	}

	if cfg.RunOnStart {
		runLoopIteration(ctx, service, name, cfg.IdleMetrics, collector, fn)
		if ctx.Err() != nil {
			return
		}
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			runLoopIteration(ctx, service, name, cfg.IdleMetrics, collector, fn)
			if ctx.Err() != nil {
				return
			}
		}
	}
}

func runLoopIteration(ctx context.Context, service, name string, idleMetrics bool, collector *metrics.Collector, fn LoopFunc) (worked bool, err error, panicked bool) {
	collector.AddJobInFlight(service, name, 1)
	defer collector.AddJobInFlight(service, name, -1)

	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			collector.RecordJobRun(service, name, metrics.JobResultPanic, time.Since(start))
			logger.Component("job.loop").Error(ctx, "panic recovered in RunLoop",
				logger.Event("job.loop.panic"),
				logger.String("job_service", service),
				logger.String("job", name),
				logger.String("panic", sanitizePanicSummary(r)),
				logger.String(logger.FieldStack, sanitizeSensitiveText(string(debug.Stack()))),
			)
		}
	}()

	worked, err = fn(ctx)
	duration := time.Since(start)
	if err != nil {
		// 正常停机导致的上下文取消不计为业务失败指标
		if ctx.Err() == nil || !errors.Is(err, context.Canceled) {
			collector.RecordJobRun(service, name, metrics.JobResultError, duration)
		}
		return worked, err, false
	}
	if worked || idleMetrics {
		collector.RecordJobRun(service, name, metrics.JobResultOK, duration)
	}
	return worked, nil, false
}

func sanitizeSensitiveText(raw string) string {
	raw = panicURICredentialsRe.ReplaceAllString(raw, `${1}***${3}`)
	raw = panicSecretKVRe.ReplaceAllString(raw, `${1}${2}***`)
	return raw
}

func sanitizePanicSummary(v any) string {
	raw := sanitizeSensitiveText(fmt.Sprint(v))
	if len(raw) > maxSanitizedPanicLen {
		return raw[:maxSanitizedPanicLen] + "...(truncated)"
	}
	return raw
}
