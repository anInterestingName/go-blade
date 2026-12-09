// Package errorlog 提供对标 SpringBlade `blade_log_error` 的全局系统异常日志采集、敏感参数脱敏与 MQ 异步落盘底座。
// 当 HTTP / gRPC 代理层发生 Panic 或未捕获的 5xx 系统内部异常时，对外向客户端输出模糊安全提示，
// 对内自动提取 TraceID、TenantID、操作人、脱敏请求体及原始错误原因/调用栈，经消息队列投递至 `services/system` 持久化入库。
package errorlog

import (
	"context"
	"fmt"
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/httputil"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/logpipeline"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
)

const (
	// ErrorLogEventTopic 系统异常日志投递至分布式消息队列的默认主题名称。
	ErrorLogEventTopic = "blade.log.error"
	// DefaultMaxMemoryEntries MemoryRecorder 默认保留的最大异常日志条数。
	DefaultMaxMemoryEntries = 500
	// MaxStackTraceLen 单条异常日志保留的最大堆栈字符数（按 rune 截断）。
	MaxStackTraceLen = 4096
)

var errorLogger = logger.Component("errorlog")

// Entry 表示单条系统全局异常日志记录（映射数据库表 `blade_log_error`）。
type Entry struct {
	// ID 异常日志雪花主键 ID
	ID snowflake.ID `json:"id"`
	// TenantID 租户编号
	TenantID string `json:"tenant_id"`
	// ServiceName 产生异常的服务名称
	ServiceName string `json:"service_name"`
	// UserID 当前请求用户 ID（未登录时为 0）
	UserID snowflake.ID `json:"user_id"`
	// Account 当前请求用户账号
	Account string `json:"account"`
	// Method HTTP 请求方法
	Method string `json:"method"`
	// Path HTTP 请求路径
	Path string `json:"path"`
	// Query URL 查询参数
	Query string `json:"query_params,omitempty"`
	// RequestBody 经 MaskRequestBody 脱敏或省略的请求体摘要
	RequestBody string `json:"request_body,omitempty"`
	// StatusCode HTTP 或业务错误状态码（如 500）
	StatusCode int `json:"status_code"`
	// ErrorType 异常类别（如 "panic", "grpc_Internal", "internal_error", "http_5xx"）
	ErrorType string `json:"error_type"`
	// ErrorMsg 原始内部异常摘要描述（仅落库留痕，绝不直出前端）
	ErrorMsg string `json:"error_msg"`
	// StackTrace 调用堆栈快照（Panic 或调试栈）
	StackTrace string `json:"stack_trace,omitempty"`
	// ClientIP 客户端真实 IP
	ClientIP string `json:"client_ip"`
	// TraceID 分布式链路追踪 TraceID
	TraceID string `json:"trace_id"`
	// CreatedAt 异常发生时间
	CreatedAt time.Time `json:"created_at"`
}

// Recorder 定义系统异常日志记录器接口。
type Recorder = logpipeline.Recorder[Entry]

// MemoryRecorder 线程安全的内存环形异常日志记录器，适用于进程内快速诊断与单元测试断言。
type MemoryRecorder = logpipeline.MemoryRecorder[Entry]

// MQRecorder 将系统异常日志异步发布至 `pkg/mq` 消息队列的记录器实现。
type MQRecorder = logpipeline.MQRecorder[Entry]

// AsyncMQOptions 定义有界异步异常日志消息队列记录器的可选配置。
type AsyncMQOptions = logpipeline.AsyncMQOptions[Entry]

// AsyncMQRecorder 使用有界异步缓冲通道将系统异常日志投递至 pkg/mq 的记录器实现。
type AsyncMQRecorder = logpipeline.AsyncMQRecorder[Entry]

// MultiRecorder 组合多个异常日志记录器顺序写入。
type MultiRecorder = logpipeline.MultiRecorder[Entry]

func prepareErrorEntry(entry *Entry) {
	if entry.ID == 0 {
		entry.ID = snowflake.NextID()
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	} else {
		entry.CreatedAt = entry.CreatedAt.UTC()
	}
}

func prepareErrorMQEntry(entry *Entry) string {
	prepareErrorEntry(entry)
	return entry.TenantID
}

// NewMemoryRecorder 创建指定容量的内存异常日志记录器。
func NewMemoryRecorder(maxEntries ...int) *MemoryRecorder {
	return logpipeline.NewMemoryRecorder(DefaultMaxMemoryEntries, prepareErrorEntry, maxEntries...)
}

// NewMQRecorder 构造基于消息队列的异常日志记录器。
func NewMQRecorder(broker mq.Broker, topic ...string) *MQRecorder {
	return logpipeline.NewMQRecorder(broker, ErrorLogEventTopic, prepareErrorMQEntry, topic...)
}

// NewAsyncMQRecorder 创建一个基于有界异步缓冲与 pkg/mq.Broker 的系统异常日志记录器。
// 若传入的 broker 为 nil，则默认使用 mq.DefaultBroker()；默认主题为 ErrorLogEventTopic ("blade.log.error")。
func NewAsyncMQRecorder(broker mq.Broker, opts ...AsyncMQOptions) *AsyncMQRecorder {
	return logpipeline.NewAsyncMQRecorder(broker, ErrorLogEventTopic, prepareErrorMQEntry, opts...)
}

// NewMultiRecorder 构造多路组合异常日志记录器。
func NewMultiRecorder(recorders ...Recorder) *MultiRecorder {
	return logpipeline.NewMultiRecorder(recorders...)
}

type capturedErrorHolder struct {
	mu      sync.Mutex
	errType string
	errMsg  string
	stack   string
}

type errorHolderCtxKeyType struct{}

var errorHolderCtxKey = errorHolderCtxKeyType{}

var registerReporterOnce sync.Once

func ensureResponseReporterHook() {
	registerReporterOnce.Do(func() {
		response.SetServerErrorReporter(func(ctx context.Context, errType string, rawErr error) {
			if ctx == nil || rawErr == nil {
				return
			}
			if holder, ok := ctx.Value(errorHolderCtxKey).(*capturedErrorHolder); ok && holder != nil {
				holder.mu.Lock()
				if holder.errMsg == "" {
					holder.errType = errType
					holder.errMsg = rawErr.Error()
					holder.stack = truncateStack(string(debug.Stack()))
				}
				holder.mu.Unlock()
			}
		})
	})
}

type errorLogOptions struct {
	trustedCIDRs  []string
	sensitiveKeys []string
	maxBodyBytes  int64
}

// ErrorLogOption 定义 ErrorLogMiddleware 的可选行为配置。
type ErrorLogOption func(*errorLogOptions)

// WithTrustedProxyCIDRs 配置提取客户端真实 IP 时可采信 X-Forwarded-For 的反向代理网段。
func WithTrustedProxyCIDRs(cidrs ...string) ErrorLogOption {
	return func(o *errorLogOptions) {
		o.trustedCIDRs = append(o.trustedCIDRs, cidrs...)
	}
}

// WithSensitiveKeys 为当前异常日志中间件实例注入额外的业务敏感脱敏字段键名（与 auditlog.WithSensitiveKeys 保持一致）。
func WithSensitiveKeys(keys ...string) ErrorLogOption {
	return func(o *errorLogOptions) {
		for _, k := range keys {
			if trimmed := strings.TrimSpace(k); trimmed != "" {
				o.sensitiveKeys = append(o.sensitiveKeys, trimmed)
			}
		}
	}
}

// WithMaxBodyBytes 配置异常采集采样请求正文的最大字节数（默认为 64 KiB）。
func WithMaxBodyBytes(limit int64) ErrorLogOption {
	return func(o *errorLogOptions) {
		if limit > 0 {
			o.maxBodyBytes = limit
		}
	}
}

// ErrorLogMiddleware 构造全局系统异常日志采集中间件：
// 1. 自动挂载 `response.SetServerErrorReporter` 捕获经 `ResultResponse` 脱敏收敛的内部 gRPC/DB 500 错误；
// 2. 自动捕获 Handler 链中的未恢复 Panic，记录完整调用栈并向客户端返回标准脱敏 500 JSON 响应；
// 3. 自动捕获任何直接写出 HTTP Status >= 500 的异常响应；
// 4. 复用上下文中有界请求体副本并执行 `auditlog.MaskRequestBodyWithScopedKeys` 与 `auditlog.MaskRawQuery` 脱敏后写入 `Recorder`。
func ErrorLogMiddleware(serviceName string, recorder Recorder, opts ...ErrorLogOption) func(http.HandlerFunc) http.HandlerFunc {
	ensureResponseReporterHook()
	if strings.TrimSpace(serviceName) == "" {
		serviceName = "go-blade-http"
	}
	var cfg errorLogOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	trustedNets := httputil.ParseTrustedCIDRs(cfg.trustedCIDRs)
	sensitiveKeySet := auditlog.NewSensitiveKeySet(cfg.sensitiveKeys...)

	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var bodyBytes []byte
			var bodyTruncated bool
			contentType := strings.ToLower(r.Header.Get("Content-Type"))
			isMultipart := strings.HasPrefix(contentType, "multipart/")
			if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 && !isMultipart && !auditlog.PayloadOmitted(r.Context()) {
				r, bodyBytes, bodyTruncated = httputil.CaptureRequestBody(r, cfg.maxBodyBytes)
			}

			holder := &capturedErrorHolder{}
			ctx := context.WithValue(r.Context(), errorHolderCtxKey, holder)
			r = r.WithContext(ctx)

			sw := httputil.NewStatusWriter(w)

			defer func() {
				if recPanic := recover(); recPanic != nil {
					stack := truncateStack(string(debug.Stack()))
					logStack := stack
					if auditlog.PayloadOmitted(ctx) {
						recPanic = "sensitive request panic"
						logStack = ""
					}
					holder.mu.Lock()
					holder.errType = "panic"
					holder.errMsg = fmt.Sprintf("panic recovered: %v", recPanic)
					holder.stack = stack
					holder.mu.Unlock()

					panicAttrs := []logger.Attr{
						logger.Event("http.panic"),
						logger.String(logger.FieldHTTPMethod, strings.ToUpper(r.Method)),
						logger.String(logger.FieldHTTPRoute, r.URL.Path),
						logger.String(logger.FieldError, fmt.Sprintf("%v", recPanic)),
					}
					if logStack != "" {
						panicAttrs = append(panicAttrs, logger.String(logger.FieldStack, logStack))
					}
					errorLogger.Error(ctx, "http panic recovered", panicAttrs...)
					if !sw.Written() {
						response.FailJsonWithStatus(
							ctx,
							sw,
							http.StatusInternalServerError,
							xerr.ServerCommonError,
							xerr.MapErrMsg(xerr.ServerCommonError),
						)
					}
				}

				holder.mu.Lock()
				errType := holder.errType
				errMsg := holder.errMsg
				stack := holder.stack
				holder.mu.Unlock()

				if errMsg == "" && sw.StatusCode() >= http.StatusInternalServerError {
					errType = "http_5xx"
					errMsg = fmt.Sprintf("HTTP status %d %s", sw.StatusCode(), http.StatusText(sw.StatusCode()))
				}

				if errMsg == "" || recorder == nil {
					return
				}

				tenantID := tenant.FromTenant(ctx)
				claims := jwt.FromClaims(ctx)
				traceID := trace.TraceIDFromContext(ctx)
				if traceID == "" {
					traceID = strings.TrimSpace(sw.Header().Get(trace.HeaderTraceID))
				}

				var userID int64
				var account string
				if claims != nil {
					userID = claims.UserID
					account = claims.Account
					if claims.TenantID != "" && (tenantID == "" || tenantID == tenant.DefaultTenantID) {
						tenantID = claims.TenantID
					}
				}

				maskedBody := ""
				if isMultipart {
					maskedBody = auditlog.MultipartRequestBody
				} else if bodyTruncated {
					maskedBody = auditlog.OmittedRequestBody
				} else if len(bodyBytes) > 0 {
					maskedBody = sensitiveKeySet.MaskRequestBody(bodyBytes)
				}

				statusCode := sw.StatusCode()
				if statusCode < http.StatusInternalServerError {
					statusCode = xerr.ServerCommonError
				}

				query := ""
				if auditlog.PayloadOmitted(ctx) {
					maskedBody = auditlog.OmittedRequestBody
					errMsg = "sensitive request failed"
					stack = ""
				} else if r.URL != nil && r.URL.RawQuery != "" {
					query = sensitiveKeySet.MaskRawQuery(r.URL.RawQuery)
				}
				clientIP, hasClientIP := httputil.ClientIPFromContext(ctx)
				if !hasClientIP {
					clientIP = httputil.ExtractClientIPWithNets(r, trustedNets)
				}
				entry := Entry{
					ID:          snowflake.NextID(),
					TenantID:    tenantID,
					ServiceName: serviceName,
					UserID:      snowflake.ID(userID),
					Account:     account,
					Method:      strings.ToUpper(r.Method),
					Path:        r.URL.Path,
					Query:       query,
					RequestBody: maskedBody,
					StatusCode:  statusCode,
					ErrorType:   errType,
					ErrorMsg:    errMsg,
					StackTrace:  stack,
					ClientIP:    clientIP,
					TraceID:     traceID,
					CreatedAt:   time.Now().UTC(),
				}

				if recErr := recorder.Record(ctx, entry); recErr != nil {
					errorLogger.Error(ctx, "record error entry failed",
						logger.Event("errorlog.record.failed"),
						logger.String(logger.FieldHTTPMethod, entry.Method),
						logger.String(logger.FieldHTTPRoute, entry.Path),
						logger.String("error_type", entry.ErrorType),
						logger.Err(recErr),
					)
				}
			}()

			next(sw, r)
		}
	}
}

func truncateStack(s string) string {
	return logpipeline.TruncateRunes(s, MaxStackTraceLen)
}
