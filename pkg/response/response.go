// Package response 提供符合 SpringBlade / Saber 前端规范的统一 HTTP JSON 响应结构与输出辅助函数。
// 支持泛型数据载荷、分页 IPage 标准格式以及全局业务异常与 gRPC 异常的统一转换。
package response

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/trace"
	"github.com/go-blade/pkg/xerr"
	"github.com/zeromicro/go-zero/rest/httpx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ServerErrorReporter 定义当 ResultResponse 捕获到未预期的服务端内部系统异常（500 / gRPC Internal）时的上报钩子函数。
type ServerErrorReporter func(ctx context.Context, errType string, rawErr error)

// OutboundPolicyDeniedError 标记本地出站内网 RPC 策略缺失或未获授权错误，供响应层无耦合地识别并收敛为 503。
type OutboundPolicyDeniedError interface {
	error
	OutboundPolicyDenied() bool
}

var (
	errorReporterMu            sync.RWMutex
	serverErrorReporter        ServerErrorReporter
	outboundPolicyMatcherMu    sync.RWMutex
	outboundPolicyErrorMatcher func(error) bool
)

// SetOutboundPolicyErrorMatcher 注册外部出站策略错误判定器（可选，用于兼容仅以原始 gRPC Status 形式返回的调用链）。
func SetOutboundPolicyErrorMatcher(matcher func(error) bool) {
	outboundPolicyMatcherMu.Lock()
	outboundPolicyErrorMatcher = matcher
	outboundPolicyMatcherMu.Unlock()
}

func isOutboundPolicyDenied(err error) bool {
	if err == nil {
		return false
	}
	var policyErr OutboundPolicyDeniedError
	if errors.As(err, &policyErr) && policyErr != nil && policyErr.OutboundPolicyDenied() {
		return true
	}
	outboundPolicyMatcherMu.RLock()
	matcher := outboundPolicyErrorMatcher
	outboundPolicyMatcherMu.RUnlock()
	return matcher != nil && matcher(err)
}

// SetServerErrorReporter 注册全局服务端内部异常上报器（供 pkg/errorlog 中间件挂载，将内部原始异常写入上下文或消息队列，避免直出前端）。
func SetServerErrorReporter(reporter ServerErrorReporter) {
	errorReporterMu.Lock()
	serverErrorReporter = reporter
	errorReporterMu.Unlock()
}

// ReportServerError 将服务端内部故障显式上报至已注册的异常日志采集器（如 pkg/errorlog）。
// 适用于网关在收敛内部配置或依赖故障为 503/500 对外响应时保留后台可观测记录。
func ReportServerError(ctx context.Context, errType string, rawErr error) {
	notifyServerError(ctx, errType, rawErr)
}

func notifyServerError(ctx context.Context, errType string, rawErr error) {
	errorReporterMu.RLock()
	rep := serverErrorReporter
	errorReporterMu.RUnlock()
	if rep != nil && rawErr != nil {
		rep(ctx, errType, rawErr)
	}
}

// Response 对标 SpringBlade 的统一响应实体 R<T>。
// 提供前端规范所需的 code、success、msg、data 四大核心字段。
type Response[T any] struct {
	// Code 业务状态码（200 代表成功，非 200 代表各类业务或系统错误）
	Code int `json:"code"`
	// Success 业务操作是否成功的布尔标识
	Success bool `json:"success"`
	// Msg 业务提示信息或异常描述
	Msg string `json:"msg"`
	// Data 泛型响应数据载荷
	Data T `json:"data"`
}

// IPage 对标 SpringBlade / MyBatis-Plus 的标准分页返回结构 IPage<T>。
// 完全兼容 Saber 前端表格组件的数据分页解析要求。
type IPage[T any] struct {
	// Records 当前页数据记录列表
	Records []T `json:"records"`
	// Total 数据记录总数
	Total int64 `json:"total"`
	// Size 每页展示记录上限
	Size int64 `json:"size"`
	// Current 当前页码（从 1 开始）
	Current int64 `json:"current"`
	// Pages 总页数计算值
	Pages int64 `json:"pages"`
}

// NewIPage 构造并计算包含分页统计信息的 IPage 实例。
// records: 当前页记录切片；total: 总条数；current: 当前页码；size: 每页显示条数。
func NewIPage[T any](records []T, total, current, size int64) *IPage[T] {
	if records == nil {
		records = make([]T, 0)
	}
	var pages int64
	if size > 0 {
		pages = (total + size - 1) / size
	}
	return &IPage[T]{
		Records: records,
		Total:   total,
		Size:    size,
		Current: current,
		Pages:   pages,
	}
}

// Success 构造一个成功状态的 Response 响应体。
// data: 泛型数据结果。
func Success[T any](data T) *Response[T] {
	return SuccessCtx(context.Background(), data)
}

// SuccessCtx 根据请求语言构造包含标准成功文案的响应体。
func SuccessCtx[T any](ctx context.Context, data T) *Response[T] {
	return &Response[T]{
		Code:    xerr.OK,
		Success: true,
		Msg:     xerr.MapErrMsgCtx(ctx, xerr.OK),
		Data:    data,
	}
}

// SuccessMsg 构造一个携带自定义成功提示语的 Response 响应体。
// msg: 成功提示语；data: 泛型数据结果。
func SuccessMsg[T any](msg string, data T) *Response[T] {
	return &Response[T]{
		Code:    xerr.OK,
		Success: true,
		Msg:     msg,
		Data:    data,
	}
}

// Fail 构造一个业务失败的 Response 响应体。
// code: 失败错误码；msg: 失败提示语。
func Fail(code int, msg string) *Response[any] {
	return &Response[any]{
		Code:    code,
		Success: false,
		Msg:     msg,
		Data:    nil,
	}
}

type bizCodeRecorderKey struct{}

// WithBizCodeRecorder 向上下文注入业务状态码记录回调，供外层 HTTP Access Log 中间件在不采集或解析响应体的情况下回填 biz_code。
func WithBizCodeRecorder(ctx context.Context, record func(code int)) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if record == nil {
		return ctx
	}
	return context.WithValue(ctx, bizCodeRecorderKey{}, record)
}

func recordBizCode(ctx context.Context, code int) {
	if ctx == nil {
		return
	}
	if record, ok := ctx.Value(bizCodeRecorderKey{}).(func(int)); ok && record != nil {
		record(code)
	}
}

// OkJson 将成功的业务数据序列化为统一 JSON 格式并写入 HTTP 响应流。
func OkJson[T any](ctx context.Context, w http.ResponseWriter, data T) {
	recordBizCode(ctx, xerr.OK)
	httpx.OkJsonCtx(ctx, w, SuccessCtx(ctx, data))
}

// OkJsonMsg 将携带自定义提示语的成功数据序列化为 JSON 写入 HTTP 响应流。
func OkJsonMsg[T any](ctx context.Context, w http.ResponseWriter, msg string, data T) {
	recordBizCode(ctx, xerr.OK)
	httpx.OkJsonCtx(ctx, w, SuccessMsg(msg, data))
}

// FailJson 将业务失败响应序列化为 JSON 写入 HTTP 响应流。
func FailJson(ctx context.Context, w http.ResponseWriter, code int, msg string) {
	recordBizCode(ctx, code)
	httpx.OkJsonCtx(ctx, w, Fail(code, xerr.LocalizeErrMsg(ctx, code, msg)))
}

// FailJsonWithStatus 将业务失败响应以指定的 HTTP 状态码写入 HTTP 响应流。
// 例如鉴权拦截输出 HTTP 401 配合业务错误码。
func FailJsonWithStatus(ctx context.Context, w http.ResponseWriter, httpStatus int, code int, msg string) {
	recordBizCode(ctx, code)
	httpx.WriteJsonCtx(ctx, w, httpStatus, Fail(code, xerr.LocalizeErrMsg(ctx, code, msg)))
}

// mapGrpcCodeToHTTP 将 gRPC 状态码安全映射为标准业务/HTTP 状态码。
func mapGrpcCodeToHTTP(c codes.Code) int {
	switch c {
	case codes.OK:
		return xerr.OK
	case codes.InvalidArgument:
		return xerr.RequestParamError
	case codes.Unauthenticated:
		return xerr.Unauthorized
	case codes.PermissionDenied:
		return xerr.Forbidden
	case codes.NotFound:
		return xerr.NotFound
	default:
		return xerr.ServerCommonError
	}
}

// ResultResponse 统一包装并输出 go-zero API Handler 的执行结果。
// 当 err 为 nil 时返回标准 200 成功响应；
// 当 err 为 *xerr.CodeError 时返回业务定义的错误码与提示；
// 当 err 为 gRPC Status 异常时映射为合规的业务错误码；
// 未知系统错误时自动在服务端记录详细日志，对外仅返回统一模糊提示，杜绝内部敏感信息泄露。
func ResultResponse(ctx context.Context, w http.ResponseWriter, resp any, err error) {
	// 自动从 Context 提取 Trace-ID 并写入 HTTP 响应头
	if traceID := trace.TraceIDFromContext(ctx); traceID != "" {
		w.Header().Set(trace.HeaderTraceID, traceID)
	}

	if err == nil {
		OkJson(ctx, w, resp)
		return
	}

	errCode := xerr.ServerCommonError
	var errMsg string
	var bizErr *xerr.CodeError

	if errors.As(err, &bizErr) && bizErr != nil {
		errCode = bizErr.GetCode()
		errMsg = bizErr.GetMsg()
	} else if isOutboundPolicyDenied(err) {
		logger.Component("http.response").Error(ctx, "outbound rpc policy missing",
			logger.Event("http.response.outbound_policy_denied"),
			logger.Err(err),
		)
		notifyServerError(ctx, "rpc_outbound_policy_denied", err)
		errCode, errMsg = xerr.ServiceUnavailable, ""
	} else if gstatus, ok := status.FromError(err); ok {
		if bizCode, bizMsg, isBiz := xerr.ParseGrpcBizError(gstatus.Message()); isBiz {
			errCode, errMsg = bizCode, bizMsg
		} else {
			errCode, errMsg = mapGrpcCodeToHTTP(gstatus.Code()), gstatus.Message()
		}
		if errCode == xerr.ServerCommonError {
			// 下游 gRPC 边界已记录 ERROR，此处仅上报异常管线并脱敏文案，避免跨层重复刷 ERROR。
			notifyServerError(ctx, "grpc_"+gstatus.Code().String(), err)
			errMsg = ""
		}
	} else {
		// 网关本地未知非 gRPC 内部异常在服务端保留结构化 ERROR 并上报异常管线。
		logger.Component("http.response").Error(ctx, "unhandled internal server error",
			logger.Event("http.response.internal_error"),
			logger.Err(err),
		)
		notifyServerError(ctx, "internal_error", err)
	}

	recordBizCode(ctx, errCode)
	failed := Fail(errCode, xerr.LocalizeErrMsg(ctx, errCode, errMsg))
	failed.Data = resp
	httpx.OkJsonCtx(ctx, w, failed)
}
