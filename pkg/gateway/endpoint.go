package gateway

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"time"

	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/response"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/xerr"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// DefaultRPCTimeout 网关调用下游 gRPC 服务的默认超时时间（15 秒）。
const DefaultRPCTimeout = 15 * time.Second

// BeforeInvokeFunc 定义请求严格解码完成后、下游 gRPC 调用发起前的强类型前置钩子。
type BeforeInvokeFunc[Req proto.Message] func(ctx context.Context, r *http.Request, req Req) error

// VOAdapterFunc 定义将强类型 Protobuf 响应消息适配为历史聚合视图对象的转换函数。
type VOAdapterFunc[Resp proto.Message] func(resp Resp) any

// RPCCallFunc 定义强类型下游 gRPC 调用函数签名（可直接适配 v1.XxxServiceClient 的方法）。
type RPCCallFunc[Req proto.Message, Resp proto.Message] func(ctx context.Context, req Req, opts ...grpc.CallOption) (Resp, error)

// Endpoint 封装单条声明式 HTTP-to-gRPC 路由的完整四段式运行时管道。
type Endpoint[Req proto.Message, Resp proto.Message] struct {
	// Route 关联的生效 HTTP 路由契约（主绑定或 additional_bindings）。
	Route contract.HTTPRouteSpec
	// Adapters 网关运行时基础设施适配器（可为 nil，使用内置默认行为）。
	Adapters *RuntimeAdapters
	// ClientFn 返回下游 gRPC 客户端实例，用于在 Stage 3 执行空客户端可用性守卫。
	ClientFn func() any
	// NewRequest 可选请求消息构造器；为 nil 时通过泛型反射创建零值实例。
	NewRequest func() Req
	// Call 强类型下游 gRPC 调用函数。
	Call RPCCallFunc[Req, Resp]
	// BeforeInvoke 可选调用前强类型前置钩子（如写入 client_ip 或注入服务端受控字段）。
	BeforeInvoke BeforeInvokeFunc[Req]
	// ToVO 当 ResponseMode 为 VO_ADAPTER 时必填的视图对象适配函数。
	ToVO VOAdapterFunc[Resp]
	// ErrorMapper 可选路由级错误映射覆写函数。
	ErrorMapper ErrorMapper
}

// Validate 校验 Endpoint 的装配完整性。
func (e *Endpoint[Req, Resp]) Validate() error {
	if e == nil {
		return errors.New("gateway: endpoint cannot be nil")
	}
	if e.Route.Method == nil {
		return errors.New("gateway: endpoint Route.Method cannot be nil")
	}
	if e.Route.Binding.CustomHandler {
		return errors.New("gateway: custom_handler route must use WrapCustomHandler instead of Endpoint")
	}
	if e.Call == nil {
		return errors.New("gateway: endpoint Call function cannot be nil")
	}
	if e.Route.Binding.ResponseMode == contract.ResponseModeVOAdapter && e.ToVO == nil {
		return errors.New("gateway: VO_ADAPTER route requires non-nil ToVO adapter")
	}
	req := e.newRequest()
	if IsClientNil(req) || !req.ProtoReflect().IsValid() {
		return errors.New("gateway: Req type must resolve to a valid proto.Message pointer")
	}
	return nil
}

// BuildHandler 校验装配完整性、登记路由元数据并返回四段式 HTTP 处理函数；非法装配返回明确错误。
func (e *Endpoint[Req, Resp]) BuildHandler() (http.HandlerFunc, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	e.Adapters.registerRoute(e.Route)

	// BuildHandler 启动期预解析一次请求实例指针元素类型，免去无 NewRequest 路由逐请求 reflect.TypeOf。
	var reqElemType reflect.Type
	if e.NewRequest == nil {
		var zero Req
		if t := reflect.TypeOf(zero); t != nil && t.Kind() == reflect.Ptr {
			reqElemType = t.Elem()
		}
	}
	allocateRequest := func() Req {
		if e.NewRequest != nil {
			return e.NewRequest()
		}
		if reqElemType != nil {
			return reflect.New(reqElemType).Interface().(Req)
		}
		var zero Req
		return zero
	}

	return func(w http.ResponseWriter, r *http.Request) {
		// Stage 1: 契约驱动治理前置层
		nextReq, ok := applyGovernance(w, r, e.Route, e.Adapters)
		if !ok {
			return
		}
		r = nextReq
		ctx := r.Context()

		// Stage 2: 基于描述符的严格输入解码 + 审计元数据提取 + BeforeInvoke
		req := allocateRequest()
		if err := decodeRequest(r, e.Route, req); err != nil {
			var tooLarge *payloadTooLargeError
			if errors.As(err, &tooLarge) {
				response.FailJsonWithStatus(ctx, w, http.StatusRequestEntityTooLarge, http.StatusRequestEntityTooLarge, tooLarge.Error())
				return
			}
			response.ResultResponse(ctx, w, nil, err)
			return
		}

		auditObj := extractScalarFieldPath(req.ProtoReflect(), e.Route.Binding.AuditObjectField)
		auditTarget := extractScalarFieldPath(req.ProtoReflect(), e.Route.Binding.AuditTargetField)
		if auditObj != "" || auditTarget != "" {
			auditlog.SetOperationMetadata(ctx, auditObj, auditTarget)
		}

		if e.BeforeInvoke != nil {
			if err := e.BeforeInvoke(ctx, r, req); err != nil {
				writeMappedError(ctx, w, e.Route, e.Adapters, e.ErrorMapper, err)
				return
			}
		}

		// Stage 3: 下游客户端守卫 + 超时/重试控制 + 强类型 gRPC 调用
		if e.ClientFn != nil && IsClientNil(e.ClientFn()) {
			msg := e.Adapters.unavailableMsg(e.Route.Method.LogicalService)
			response.FailJsonWithStatus(ctx, w, http.StatusServiceUnavailable, http.StatusServiceUnavailable, msg)
			return
		}

		timeout := DefaultRPCTimeout
		if e.Route.Method.RPC.TimeoutMs > 0 {
			timeout = time.Duration(e.Route.Method.RPC.TimeoutMs) * time.Millisecond
		}
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()

		var callOpts []grpc.CallOption
		if !e.Route.Method.RPC.Retryable {
			callOpts = append(callOpts, rpc.WithoutRetry())
		}

		resp, err := e.Call(callCtx, req, callOpts...)
		if err == nil && IsClientNil(resp) {
			err = status.Error(codes.Unavailable, "empty upstream")
		}
		if err != nil {
			// 优先识别出站内网 RPC 策略拒绝错误并告警为 503，避免被域映射器误伤为 403/业务错误。
			if rpc.IsOutboundPolicyError(err) {
				response.ReportServerError(ctx, "rpc_outbound_policy_denied", err)
				response.ResultResponse(ctx, w, nil, xerr.NewCode(xerr.ServiceUnavailable))
				return
			}
			writeMappedError(ctx, w, e.Route, e.Adapters, e.ErrorMapper, err)
			return
		}

		// Stage 4: 响应编码、write_only 守卫、mask 脱敏与统一信封包装
		encodeResponse(ctx, w, e.Route, resp, e.ToVO)
	}, nil
}

// Handler 校验装配并构建四段式 HTTP 处理函数；若装配不合法将立即 panic（Fail-Fast）。
func (e *Endpoint[Req, Resp]) Handler() http.HandlerFunc {
	h, err := e.BuildHandler()
	if err != nil {
		panic(err.Error())
	}
	return h
}

// RestRoute 返回可直接注册至 go-zero rest.Server 的 rest.Route 与 RouteOption 列表；非法装配时立即 panic。
func (e *Endpoint[Req, Resp]) RestRoute() (rest.Route, []rest.RouteOption) {
	return rest.Route{
		Method:  e.Route.HTTPMethod,
		Path:    RestPath(e.Route.Path),
		Handler: e.Handler(),
	}, RouteOptions(e.Route)
}

func (e *Endpoint[Req, Resp]) newRequest() Req {
	if e.NewRequest != nil {
		return e.NewRequest()
	}
	var zero Req
	t := reflect.TypeOf(zero)
	if t != nil && t.Kind() == reflect.Ptr {
		return reflect.New(t.Elem()).Interface().(Req)
	}
	return zero
}

// NewHTTPStatusError 将业务错误包装为携带显式 HTTP 状态码的错误，供 BeforeInvoke 执行条件权限拦截时保留状态码。
func NewHTTPStatusError(status int, err error) error {
	if err == nil {
		return nil
	}
	return &httpStatusError{status: status, err: err}
}

type httpStatusError struct {
	status int
	err    error
}

func (e *httpStatusError) Error() string {
	return e.err.Error()
}

func (e *httpStatusError) Unwrap() error {
	return e.err
}

func (e *httpStatusError) HTTPStatus() int {
	return e.status
}

func writeMappedError(
	ctx context.Context,
	w http.ResponseWriter,
	route contract.HTTPRouteSpec,
	adapters *RuntimeAdapters,
	override ErrorMapper,
	err error,
) {
	var hs interface {
		HTTPStatus() int
	}
	if errors.As(err, &hs) && hs.HTTPStatus() > 0 {
		code := hs.HTTPStatus()
		msg := err.Error()
		var ce *xerr.CodeError
		if errors.As(err, &ce) && ce != nil {
			code = ce.GetCode()
			msg = ce.GetMsg()
		}
		response.FailJsonWithStatus(ctx, w, hs.HTTPStatus(), code, msg)
		return
	}
	profile := contract.ErrorProfileStandard
	if route.Binding.ErrorProfile != contract.ErrorProfileUnspecified {
		profile = route.Binding.ErrorProfile
	} else if route.Method != nil && route.Method.HTTP.ErrorProfile != contract.ErrorProfileUnspecified {
		profile = route.Method.HTTP.ErrorProfile
	}
	mapped := err
	if override != nil {
		mapped = override(ctx, profile, err)
	} else if adapters != nil && adapters.MapError != nil {
		mapped = adapters.MapError(ctx, profile, err)
	}
	response.ResultResponse(ctx, w, nil, mapped)
}
