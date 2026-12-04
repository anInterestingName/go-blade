// Package errorlog 提供对标 SpringBlade `blade_log_error` 的全局系统异常日志采集、敏感参数脱敏与 MQ 异步落盘底座。
// 当 HTTP / gRPC 代理层发生 Panic 或未捕获的 5xx 系统内部异常时，对外向客户端输出模糊安全提示，
// 对内自动提取 TraceID、TenantID、操作人、脱敏请求体及原始错误原因/调用栈，经消息队列投递至 `services/system` 持久化入库。
package errorlog

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	// ErrorLogEventTopic 系统异常日志投递至分布式消息队列的默认主题名称。
	ErrorLogEventTopic = "blade.log.error"
	// DefaultMaxMemoryEntries MemoryRecorder 默认保留的最大异常日志条数。
	DefaultMaxMemoryEntries = 500
	// MaxStackTraceLen 单条异常日志保留的最大堆栈字符数。
	MaxStackTraceLen = 4096
)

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
type Recorder interface {
	// Record 记录一条系统异常日志。
	Record(ctx context.Context, entry Entry) error
}

// MemoryRecorder 线程安全的内存环形异常日志记录器，适用于进程内快速诊断与单元测试断言。
type MemoryRecorder struct {
	mu      sync.RWMutex
	maxSize int
	entries []Entry
}

// NewMemoryRecorder 创建指定容量的内存异常日志记录器。
func NewMemoryRecorder(maxEntries ...int) *MemoryRecorder {
	limit := DefaultMaxMemoryEntries
	if len(maxEntries) > 0 && maxEntries[0] > 0 {
		limit = maxEntries[0]
	}
	return &MemoryRecorder{
		maxSize: limit,
		entries: make([]Entry, 0, 32),
	}
}

// Record 将异常日志追加至内存缓冲区（超出容量时淘汰最旧记录）。
func (r *MemoryRecorder) Record(_ context.Context, entry Entry) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.entries) >= r.maxSize {
		copy(r.entries, r.entries[1:])
		r.entries[len(r.entries)-1] = entry
		return nil
	}
	r.entries = append(r.entries, entry)
	return nil
}

// Entries 返回当前内存中记录的所有异常日志副本。
func (r *MemoryRecorder) Entries() []Entry {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	cp := make([]Entry, len(r.entries))
	copy(cp, r.entries)
	return cp
}

// MQRecorder 将系统异常日志异步发布至 `pkg/mq` 消息队列的记录器实现。
type MQRecorder struct {
	broker mq.Broker
	topic  string
}

// NewMQRecorder 构造基于消息队列的异常日志记录器。
func NewMQRecorder(broker mq.Broker, topic ...string) *MQRecorder {
	if broker == nil {
		broker = mq.DefaultBroker()
	}
	t := ErrorLogEventTopic
	if len(topic) > 0 && strings.TrimSpace(topic[0]) != "" {
		t = strings.TrimSpace(topic[0])
	}
	return &MQRecorder{
		broker: broker,
		topic:  t,
	}
}

// Record 将异常日志发布至消息队列主题。
func (r *MQRecorder) Record(ctx context.Context, entry Entry) error {
	if r == nil || r.broker == nil {
		return nil
	}
	if entry.ID == 0 {
		entry.ID = snowflake.NextID()
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}
	return r.broker.Publish(ctx, r.topic, entry, mq.WithKey(entry.TenantID))
}

// MultiRecorder 组合多个异常日志记录器顺序写入。
type MultiRecorder struct {
	recorders []Recorder
}

// NewMultiRecorder 构造多路组合异常日志记录器。
func NewMultiRecorder(recorders ...Recorder) *MultiRecorder {
	valid := make([]Recorder, 0, len(recorders))
	for _, rec := range recorders {
		if rec != nil {
			valid = append(valid, rec)
		}
	}
	return &MultiRecorder{recorders: valid}
}

// Record 依次向内部所有 Recorder 写入异常日志。
func (m *MultiRecorder) Record(ctx context.Context, entry Entry) error {
	if m == nil {
		return nil
	}
	var firstErr error
	for _, rec := range m.recorders {
		if err := rec.Record(ctx, entry); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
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

type statusCaptureWriter struct {
	http.ResponseWriter
	statusCode int
	written    bool
}

func (w *statusCaptureWriter) WriteHeader(code int) {
	if !w.written {
		w.statusCode = code
		w.written = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCaptureWriter) Write(b []byte) (int, error) {
	if !w.written {
		w.statusCode = http.StatusOK
		w.written = true
	}
	return w.ResponseWriter.Write(b)
}

// Flush 透传 http.Flusher 接口，保障 SSE 等流式接口不受中间件包装影响。
func (w *statusCaptureWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// ErrorLogMiddleware 构造全局系统异常日志采集中间件：
// 1. 自动挂载 `response.SetServerErrorReporter` 捕获经 `ResultResponse` 脱敏收敛的内部 gRPC/DB 500 错误；
// 2. 自动捕获 Handler 链中的未恢复 Panic，记录完整调用栈并向客户端返回标准脱敏 500 JSON 响应；
// 3. 自动捕获任何直接写出 HTTP Status >= 500 的异常响应；
// 4. 对请求体执行 `auditlog.MaskRequestBody` 脱敏或省略后写入 `Recorder`（如投递至 `"blade.log.error"`）。
func ErrorLogMiddleware(serviceName string, recorder Recorder) func(http.HandlerFunc) http.HandlerFunc {
	ensureResponseReporterHook()
	if strings.TrimSpace(serviceName) == "" {
		serviceName = "go-blade-http"
	}

	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var bodyBytes []byte
			contentType := strings.ToLower(r.Header.Get("Content-Type"))
			isMultipart := strings.HasPrefix(contentType, "multipart/")
			if r.Body != nil && !isMultipart && !auditlog.PayloadOmitted(r.Context()) {
				if b, err := io.ReadAll(r.Body); err == nil {
					bodyBytes = b
				}
				r.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
			}

			holder := &capturedErrorHolder{}
			ctx := context.WithValue(r.Context(), errorHolderCtxKey, holder)
			r = r.WithContext(ctx)

			sw := &statusCaptureWriter{
				ResponseWriter: w,
				statusCode:     http.StatusOK,
			}

			defer func() {
				if recPanic := recover(); recPanic != nil {
					stack := truncateStack(string(debug.Stack()))
					holder.mu.Lock()
					holder.errType = "panic"
					if auditlog.PayloadOmitted(ctx) {
						recPanic = "sensitive request panic"
					}
					holder.errMsg = fmt.Sprintf("panic recovered: %v", recPanic)
					holder.stack = stack
					holder.mu.Unlock()

					logx.WithContext(ctx).Errorf("[HTTP-PANIC] path=%s panic=%v\n%s", r.URL.Path, recPanic, stack)
					if !sw.written {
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

				if errMsg == "" && sw.statusCode >= http.StatusInternalServerError {
					errType = "http_5xx"
					errMsg = fmt.Sprintf("HTTP status %d %s", sw.statusCode, http.StatusText(sw.statusCode))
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
					maskedBody = "[multipart/form-data]"
				} else if len(bodyBytes) > 0 {
					maskedBody = auditlog.MaskRequestBody(bodyBytes)
				}

				statusCode := sw.statusCode
				if statusCode < http.StatusInternalServerError {
					statusCode = xerr.ServerCommonError
				}

				query := r.URL.RawQuery
				if auditlog.PayloadOmitted(ctx) {
					maskedBody = auditlog.OmittedRequestBody
					query = ""
					errMsg = "sensitive request failed"
					stack = ""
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
					ClientIP:    extractIP(r),
					TraceID:     traceID,
					CreatedAt:   time.Now(),
				}

				if recErr := recorder.Record(ctx, entry); recErr != nil {
					logx.WithContext(ctx).Errorf("[errorlog] record error entry failed: %v", recErr)
				}
			}()

			next(sw, r)
		}
	}
}

func truncateStack(s string) string {
	if len(s) <= MaxStackTraceLen {
		return s
	}
	return s[:MaxStackTraceLen]
}

func extractIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		parts := strings.Split(xff, ",")
		if ip := strings.TrimSpace(parts[0]); ip != "" {
			return ip
		}
	}
	if xrip := strings.TrimSpace(r.Header.Get("X-Real-Ip")); xrip != "" {
		return xrip
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	return strings.TrimSpace(r.RemoteAddr)
}
