// Package logger 提供基于 Go 标准库 log/slog 的统一结构化运行日志内核。
// 负责全链路 UTC RFC3339Nano 单行 JSON 输出、四级日志语义、上下文维度自动注入、
// 真实调用点 CallerSkip 解析，以及 pkg/logger、go-zero/logx、标准库 log 与 River slog 四路出口统一接管。
package logger

import (
	"log/slog"
	"time"
)

// Attr 是 slog.Attr 的类型别名，便于业务包直接构造结构化日志属性而无需重复导入 log/slog。
type Attr = slog.Attr

const (
	// FieldTimestamp 表示 UTC RFC3339Nano 格式日志时间戳字段键名。
	FieldTimestamp = "ts"
	// FieldLevel 表示日志级别字段键名（DEBUG/INFO/WARN/ERROR）。
	FieldLevel = "level"
	// FieldService 表示逻辑服务标准名字段键名（如 service-gateway）。
	FieldService = "service"
	// FieldEnv 表示运行环境字段键名（dev/test/prod）。
	FieldEnv = "env"
	// FieldVersion 表示构建版本字段键名。
	FieldVersion = "version"
	// FieldCaller 表示跳过包装栈后的源码位置字段键名（pkg/file.go:line）。
	FieldCaller = "caller"
	// FieldMessage 表示简短静态日志消息字段键名。
	FieldMessage = "msg"
	// FieldTraceID 表示分布式链路追踪 TraceID 字段键名。
	FieldTraceID = "trace_id"
	// FieldSpanID 表示分布式链路追踪 SpanID 字段键名。
	FieldSpanID = "span_id"
	// FieldTenantID 表示多租户编号字段键名。
	FieldTenantID = "tenant_id"
	// FieldUserID 表示字符串化用户雪花主键字段键名。
	FieldUserID = "user_id"

	// FieldComponent 表示模块或组件标识字段键名（如 http.access、grpc.server、gorm、river）。
	FieldComponent = "component"
	// FieldEvent 表示稳定点分事件名字段键名（如 http.request、grpc.request、db.slow_query）。
	FieldEvent = "event"
	// FieldDurationMs 表示操作耗时毫秒数字段键名。
	FieldDurationMs = "duration_ms"
	// FieldErrorCode 表示归类错误码字段键名。
	FieldErrorCode = "error_code"
	// FieldError 表示脱敏后的错误摘要字段键名。
	FieldError = "error"
	// FieldHTTPMethod 表示 HTTP 请求方法字段键名。
	FieldHTTPMethod = "http_method"
	// FieldHTTPRoute 表示归一化 HTTP 路由模板字段键名。
	FieldHTTPRoute = "http_route"
	// FieldHTTPStatus 表示 HTTP 状态码字段键名。
	FieldHTTPStatus = "http_status"
	// FieldBizCode 表示业务响应码字段键名。
	FieldBizCode = "biz_code"
	// FieldRPCMethod 表示 gRPC 全方法路径字段键名。
	FieldRPCMethod = "rpc_method"
	// FieldGRPCCode 表示 gRPC 状态码名称字段键名。
	FieldGRPCCode = "grpc_code"
	// FieldClientIP 表示客户端 IP 字段键名。
	FieldClientIP = "client_ip"
	// FieldSQL 表示数据库 SQL 文本字段键名。
	FieldSQL = "sql"
	// FieldRows 表示数据库查询或影响行数字段键名。
	FieldRows = "rows"
	// FieldSlowThresholdMs 表示慢查询阈值毫秒数字段键名。
	FieldSlowThresholdMs = "slow_threshold_ms"
	// FieldStack 表示脱敏截断后的堆栈信息字段键名。
	FieldStack = "stack"
	// FieldQuery 表示脱敏后的 URL 查询串字段键名。
	FieldQuery = "query"
)

// String 构造字符串类型的结构化日志属性。
func String(key, value string) Attr {
	return slog.String(key, value)
}

// Int 构造 int 类型的结构化日志属性。
func Int(key string, value int) Attr {
	return slog.Int(key, value)
}

// Int64 构造 int64 类型的结构化日志属性。
func Int64(key string, value int64) Attr {
	return slog.Int64(key, value)
}

// Uint64 构造 uint64 类型的结构化日志属性。
func Uint64(key string, value uint64) Attr {
	return slog.Uint64(key, value)
}

// Float64 构造 float64 类型的结构化日志属性。
func Float64(key string, value float64) Attr {
	return slog.Float64(key, value)
}

// Bool 构造 bool 类型的结构化日志属性。
func Bool(key string, value bool) Attr {
	return slog.Bool(key, value)
}

// Duration 构造 time.Duration 类型的结构化日志属性。
func Duration(key string, value time.Duration) Attr {
	return slog.Duration(key, value)
}

// Time 构造 time.Time 类型的结构化日志属性（自动归一化为 UTC）。
func Time(key string, value time.Time) Attr {
	return slog.Time(key, value.UTC())
}

// Any 构造任意类型的结构化日志属性。
func Any(key string, value any) Attr {
	return slog.Any(key, value)
}

// Group 构造分组类型的结构化日志属性。
func Group(key string, args ...any) Attr {
	return slog.Group(key, args...)
}

// Event 构造标准事件名（event）结构化日志属性。
func Event(name string) Attr {
	if name == "" {
		return Attr{}
	}
	return slog.String(FieldEvent, name)
}

// Err 构造标准错误摘要（error）结构化日志属性；err 为 nil 时返回空属性（自动忽略）。
func Err(err error) Attr {
	if err == nil {
		return Attr{}
	}
	return slog.String(FieldError, err.Error())
}

// ErrorCode 构造标准错误码（error_code）结构化日志属性；为空时返回空属性。
func ErrorCode(code string) Attr {
	if code == "" {
		return Attr{}
	}
	return slog.String(FieldErrorCode, code)
}

// DurationMs 构造标准毫秒耗时（duration_ms）结构化日志属性。
func DurationMs(d time.Duration) Attr {
	return slog.Int64(FieldDurationMs, d.Milliseconds())
}
