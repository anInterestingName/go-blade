// Package rpc 提供统一的 gRPC 客户端与服务端拦截器、TraceContext 传播及 Prometheus 指标打点的单元测试。
package rpc

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/trace"
)

// customCodec 允许在单测中直接传递 string 避免强制依赖 proto.Message 结构体
type customCodec struct{}

func (customCodec) Marshal(v any) ([]byte, error) {
	if s, ok := v.(*string); ok {
		return []byte(*s), nil
	}
	if s, ok := v.(string); ok {
		return []byte(s), nil
	}
	return []byte{}, nil
}

func (customCodec) Unmarshal(data []byte, v any) error {
	if s, ok := v.(*string); ok {
		*s = string(data)
	}
	return nil
}

func (customCodec) Name() string {
	return "custom"
}

func init() {
	encoding.RegisterCodec(customCodec{})
}

// TestUnaryInterceptorsLocalePropagation 验证客户端语言元数据经服务端还原，并保留其他元数据。
func TestUnaryInterceptorsLocalePropagation(t *testing.T) {
	const method = "/test.TestService/Ping"
	client := ClientUnaryInterceptor()
	server := ServerUnaryInterceptor()
	for _, locale := range []string{i18n.LocaleEN, i18n.LocaleZH, ""} {
		t.Run(locale, func(t *testing.T) {
			ctx := metadata.AppendToOutgoingContext(t.Context(), MetadataLang, "fr", "other-key", "preserved")
			if locale != "" {
				ctx = i18n.WithLocale(ctx, locale)
			}
			want := i18n.NormalizeLocale(locale)
			err := client(ctx, method, nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				md, ok := metadata.FromOutgoingContext(ctx)
				require.True(t, ok)
				require.Equal(t, []string{want}, md.Get(MetadataLang))
				require.Equal(t, []string{"preserved"}, md.Get("other-key"))
				incoming := metadata.NewIncomingContext(t.Context(), md)
				_, err := server(incoming, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
					require.Equal(t, want, i18n.FromLocale(ctx))
					return nil, nil
				})
				return err
			})
			require.NoError(t, err)
		})
	}
	for _, raw := range []string{"en_GB", "fr-FR", ""} {
		ctx := t.Context()
		if raw != "" {
			ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(MetadataLang, raw))
		}
		_, err := server(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
			require.Equal(t, i18n.NormalizeLocale(raw), i18n.FromLocale(ctx))
			return nil, nil
		})
		require.NoError(t, err)
	}
}

func TestUnaryInterceptors_TenantPropagation(t *testing.T) {
	// 创建测试 Listener
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	var receivedTenant string

	// 模拟 gRPC 服务端注册 Dummy Handler
	srv := NewServer()
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.TestService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Ping",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					var in string
					_ = dec(&in)
					handler := func(innerCtx context.Context, req any) (any, error) {
						receivedTenant = tenant.FromTenant(innerCtx)
						reply := "pong"
						return &reply, nil
					}
					if interceptor != nil {
						return interceptor(ctx, &in, &grpc.UnaryServerInfo{FullMethod: "/test.TestService/Ping"}, handler)
					}
					return handler(ctx, &in)
				},
			},
		},
	}, struct{}{})

	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	// 客户端连接，使用 customCodec 绕过 protobuf 强类型校验
	conn, err := Dial(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype((customCodec{}).Name())),
	)
	require.NoError(t, err)
	defer conn.Close()

	// 1. 测试未显式设置租户时，客户端与服务端默认使用 DefaultTenantID ("000000")
	var reply string
	pingReq := "ping"
	err = conn.Invoke(context.Background(), "/test.TestService/Ping", &pingReq, &reply)
	assert.NoError(t, err)
	assert.Equal(t, "pong", reply)
	assert.Equal(t, tenant.DefaultTenantID, receivedTenant)

	// 2. 测试显式注入自定义租户 "tenant_888"
	ctxCustom := tenant.WithTenant(context.Background(), "tenant_888")
	err = conn.Invoke(ctxCustom, "/test.TestService/Ping", &pingReq, &reply)
	assert.NoError(t, err)
	assert.Equal(t, "tenant_888", receivedTenant)
}

func TestUnaryInterceptors_FullClaimsPropagation(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	var receivedClaims *jwt.BladeClaims
	var receivedTenant string

	srv := NewServer()
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.TestService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "CheckIdentity",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					var in string
					_ = dec(&in)
					handler := func(innerCtx context.Context, req any) (any, error) {
						receivedTenant = tenant.FromTenant(innerCtx)
						receivedClaims = jwt.FromClaims(innerCtx)
						reply := "verified"
						return &reply, nil
					}
					if interceptor != nil {
						return interceptor(ctx, &in, &grpc.UnaryServerInfo{FullMethod: "/test.TestService/CheckIdentity"}, handler)
					}
					return handler(ctx, &in)
				},
			},
		},
	}, struct{}{})

	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	conn, err := Dial(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype((customCodec{}).Name())),
	)
	require.NoError(t, err)
	defer conn.Close()

	expectedClaims := &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   9007199254740993,
		DeptID:   9007199254740995,
		RoleID:   "101,102",
		RoleName: "admin,editor",
		Account:  "blade_admin",
		UserName: "张管理员",
		NickName: "小张",
	}

	ctx := jwt.WithClaims(context.Background(), expectedClaims)
	var reply string
	req := "hello"
	err = conn.Invoke(ctx, "/test.TestService/CheckIdentity", &req, &reply)
	require.NoError(t, err)
	assert.Equal(t, "verified", reply)
	assert.Equal(t, "100001", receivedTenant)
	require.NotNil(t, receivedClaims)
	assert.Equal(t, expectedClaims.UserID, receivedClaims.UserID)
	assert.Equal(t, expectedClaims.DeptID, receivedClaims.DeptID)
	assert.Equal(t, expectedClaims.RoleID, receivedClaims.RoleID)
	assert.Equal(t, expectedClaims.RoleName, receivedClaims.RoleName)
	assert.Equal(t, expectedClaims.Account, receivedClaims.Account)
	assert.Equal(t, expectedClaims.UserName, receivedClaims.UserName)
	assert.Equal(t, expectedClaims.NickName, receivedClaims.NickName)
}

func TestServerUnaryInterceptor_PanicRecover(t *testing.T) {
	cap := logger.CaptureForTest(t)
	interceptor := ServerUnaryInterceptor()

	info := &grpc.UnaryServerInfo{
		FullMethod: "/test.TestService/PanicMethod",
	}

	const secretToken = "top-secret-bearer-token-999"
	const secretPass = "db-super-secret-pass"
	panicHandler := func(ctx context.Context, req any) (any, error) {
		panic("database connection failure simulate password=" + secretPass + " Bearer " + secretToken)
	}

	resp, err := interceptor(context.Background(), nil, info, panicHandler)
	require.Nil(t, resp)
	require.Error(t, err)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Equal(t, "internal server error", status.Convert(err).Message())
	require.NotContains(t, err.Error(), "database connection failure simulate")
	require.NotContains(t, err.Error(), secretPass)
	require.NotContains(t, err.Error(), secretToken)

	entries := cap.Entries()
	require.Len(t, entries, 2)

	// 1. grpc.panic 事件必须为 ERROR、携带脱敏堆栈且不泄露凭据
	panicEntry := entries[0]
	require.Equal(t, "ERROR", panicEntry[logger.FieldLevel])
	require.Equal(t, "grpc.server", panicEntry[logger.FieldComponent])
	require.Equal(t, "grpc.panic", panicEntry[logger.FieldEvent])
	require.Equal(t, info.FullMethod, panicEntry[logger.FieldRPCMethod])
	stack, _ := panicEntry[logger.FieldStack].(string)
	require.NotEmpty(t, stack)
	require.True(t, utf8.ValidString(stack))
	require.Contains(t, stack, "goroutine ")
	require.NotContains(t, cap.Raw(), secretPass)
	require.NotContains(t, cap.Raw(), secretToken)

	// 2. grpc.request 宽事件必须为 ERROR、记录 Internal 状态码
	reqEntry := entries[1]
	require.Equal(t, "ERROR", reqEntry[logger.FieldLevel])
	require.Equal(t, "grpc.server", reqEntry[logger.FieldComponent])
	require.Equal(t, "grpc.request", reqEntry[logger.FieldEvent])
	require.Equal(t, info.FullMethod, reqEntry[logger.FieldRPCMethod])
	require.Equal(t, codes.Internal.String(), reqEntry[logger.FieldGRPCCode])
	require.Equal(t, "internal server error", reqEntry[logger.FieldError])
}

func TestServerUnaryInterceptor_WideEventLevelsAndHealthDebug(t *testing.T) {
	cap := logger.CaptureForTest(t)
	interceptor := ServerUnaryInterceptor()

	cases := []struct {
		name      string
		method    string
		returnErr error
		wantLevel string
		wantCode  codes.Code
	}{
		{"ok_business", "/test.Service/GetUser", nil, "INFO", codes.OK},
		{"ok_health_check_debug", "/grpc.health.v1.Health/Check", nil, "DEBUG", codes.OK},
		{"invalid_argument_warn", "/test.Service/Submit", status.Error(codes.InvalidArgument, "bad arg"), "WARN", codes.InvalidArgument},
		{"not_found_warn", "/test.Service/Get", status.Error(codes.NotFound, "missing"), "WARN", codes.NotFound},
		{"already_exists_warn", "/test.Service/Create", status.Error(codes.AlreadyExists, "dup"), "WARN", codes.AlreadyExists},
		{"failed_precondition_warn", "/test.Service/Pay", status.Error(codes.FailedPrecondition, "state"), "WARN", codes.FailedPrecondition},
		{"out_of_range_warn", "/test.Service/Page", status.Error(codes.OutOfRange, "range"), "WARN", codes.OutOfRange},
		{"unauthenticated_warn", "/test.Service/Me", status.Error(codes.Unauthenticated, "no auth"), "WARN", codes.Unauthenticated},
		{"permission_denied_warn", "/test.Service/Admin", status.Error(codes.PermissionDenied, "denied"), "WARN", codes.PermissionDenied},
		{"canceled_warn", "/test.Service/Cancel", status.Error(codes.Canceled, "canceled"), "WARN", codes.Canceled},
		{"internal_error", "/test.Service/Boom", status.Error(codes.Internal, "boom"), "ERROR", codes.Internal},
		{"unavailable_error", "/test.Service/Down", status.Error(codes.Unavailable, "down"), "ERROR", codes.Unavailable},
		{"deadline_exceeded_error", "/test.Service/Slow", status.Error(codes.DeadlineExceeded, "timeout"), "ERROR", codes.DeadlineExceeded},
		{"unknown_error", "/test.Service/Unknown", status.Error(codes.Unknown, "unknown"), "ERROR", codes.Unknown},
		{"data_loss_error", "/test.Service/Loss", status.Error(codes.DataLoss, "loss"), "ERROR", codes.DataLoss},
		{"resource_exhausted_error", "/test.Service/Quota", status.Error(codes.ResourceExhausted, "quota"), "ERROR", codes.ResourceExhausted},
		{"unimplemented_error", "/test.Service/Todo", status.Error(codes.Unimplemented, "todo"), "ERROR", codes.Unimplemented},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cap.Reset()
			_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: tc.method}, func(context.Context, any) (any, error) {
				return "ok", tc.returnErr
			})
			if tc.returnErr != nil {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			entries := cap.Entries()
			require.Len(t, entries, 1)
			entry := entries[0]
			require.Equal(t, tc.wantLevel, entry[logger.FieldLevel])
			require.Equal(t, "grpc.server", entry[logger.FieldComponent])
			require.Equal(t, "grpc.request", entry[logger.FieldEvent])
			require.Equal(t, tc.method, entry[logger.FieldRPCMethod])
			require.Equal(t, tc.wantCode.String(), entry[logger.FieldGRPCCode])
			require.Contains(t, entry, logger.FieldDurationMs)
		})
	}
}

func TestServerUnaryInterceptor_MachineAuthDeniedWarnLog(t *testing.T) {
	cap := logger.CaptureForTest(t)
	prev := processMachine.Swap(&machineSecurity{service: "system"})
	t.Cleanup(func() { processMachine.Store(prev) })

	interceptor := ServerUnaryInterceptor()
	const method = "/system.v1.SystemService/GetUser"
	_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
		t.Fatal("handler must not execute when machine auth fails")
		return nil, nil
	})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	entries := cap.Entries()
	require.Len(t, entries, 1)
	entry := entries[0]
	require.Equal(t, "WARN", entry[logger.FieldLevel])
	require.Equal(t, "grpc.server", entry[logger.FieldComponent])
	require.Equal(t, "grpc.machine_auth.denied", entry[logger.FieldEvent])
	require.Equal(t, method, entry[logger.FieldRPCMethod])
	require.Equal(t, codes.Unauthenticated.String(), entry[logger.FieldGRPCCode])
}

func TestSanitizePanicText_UTF8RuneTruncationAndMasking(t *testing.T) {
	raw := "异常发生 postgres://blade:my_secret_pwd@10.0.0.1:5432/blade Bearer eyJabc.def.ghi " + strings.Repeat("中文", 300)
	got := sanitizePanicText(raw, 80)
	require.True(t, utf8.ValidString(got))
	require.NotContains(t, got, "my_secret_pwd")
	require.NotContains(t, got, "eyJabc.def.ghi")
	require.Contains(t, got, "******")
	require.True(t, strings.HasSuffix(got, "...(truncated)"))
}

func TestServerUnaryInterceptor_MetadataExtract(t *testing.T) {
	interceptor := ServerUnaryInterceptor()

	info := &grpc.UnaryServerInfo{
		FullMethod: "/test.TestService/Echo",
	}

	var extractedTenant string
	handler := func(ctx context.Context, req any) (any, error) {
		extractedTenant = tenant.FromTenant(ctx)
		return "ok", nil
	}

	// 构造附带 Incoming Metadata 的 context
	md := metadata.Pairs(MetadataTenantID, "tenant_999")
	ctxWithMD := metadata.NewIncomingContext(context.Background(), md)

	resp, err := interceptor(ctxWithMD, nil, info, handler)
	assert.NoError(t, err)
	assert.Equal(t, "ok", resp)
	assert.Equal(t, "tenant_999", extractedTenant)
}

func TestUnaryInterceptors_TracePropagationAndMetrics(t *testing.T) {
	tpHolder, err := trace.InitTracer(trace.Config{
		ServiceName: "test-rpc-observability",
		Sampler:     1.0,
	})
	require.NoError(t, err)
	defer func() {
		_ = tpHolder.Shutdown(context.Background())
	}()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	var serverTraceID, serverSpanID, serverReqID string
	var serverIncomingTraceParent string

	srv := NewServer()
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.ObservabilityService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "TraceAndMetrics",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					var in string
					_ = dec(&in)
					handler := func(innerCtx context.Context, req any) (any, error) {
						serverTraceID = trace.TraceIDFromContext(innerCtx)
						serverSpanID = trace.SpanIDFromContext(innerCtx)
						if v, ok := innerCtx.Value(MetadataRequestID).(string); ok {
							serverReqID = v
						}
						if md, ok := metadata.FromIncomingContext(innerCtx); ok {
							if vals := md.Get("traceparent"); len(vals) > 0 {
								serverIncomingTraceParent = vals[0]
							}
						}
						if in == "not_found" {
							return nil, status.Error(codes.NotFound, "resource not found")
						}
						reply := "traced"
						return &reply, nil
					}
					if interceptor != nil {
						return interceptor(ctx, &in, &grpc.UnaryServerInfo{FullMethod: "/test.ObservabilityService/TraceAndMetrics"}, handler)
					}
					return handler(ctx, &in)
				},
			},
		},
	}, struct{}{})

	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	conn, err := Dial(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype((customCodec{}).Name())),
	)
	require.NoError(t, err)
	defer conn.Close()

	// 1. 发起携带上游根 Span 的 gRPC 调用，验证父子 TraceID 一致性与 SpanID 层级演进
	rootCtx, rootSpan := trace.StartSpan(context.Background(), "http-gateway-entry")
	defer rootSpan.End()
	expectedTraceID := trace.TraceIDFromContext(rootCtx)
	rootSpanID := trace.SpanIDFromContext(rootCtx)

	var reply string
	reqOK := "ok"
	err = conn.Invoke(rootCtx, "/test.ObservabilityService/TraceAndMetrics", &reqOK, &reply)
	require.NoError(t, err)
	assert.Equal(t, "traced", reply)
	assert.NotEmpty(t, serverIncomingTraceParent)
	assert.Equal(t, expectedTraceID, serverTraceID, "跨进程 gRPC 服务端必须继承上游相同的 TraceID")
	assert.Equal(t, expectedTraceID, serverReqID, "MetadataRequestID 应自动关联当前 TraceID")
	assert.NotEmpty(t, serverSpanID)
	assert.NotEqual(t, rootSpanID, serverSpanID, "服务端必须开启新的 SpanKindServer 子 Span")

	// 2. 发起返回 NotFound 错误的 gRPC 调用，验证状态码指标采集
	reqNotFound := "not_found"
	err = conn.Invoke(rootCtx, "/test.ObservabilityService/TraceAndMetrics", &reqNotFound, &reply)
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))

	// 3. 验证 Prometheus /metrics 中已自动记录 OK 与 NotFound 的 gRPC 指标
	metricsReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRec := httptest.NewRecorder()
	metrics.MetricsHandler()(metricsRec, metricsReq)
	require.Equal(t, http.StatusOK, metricsRec.Code)
	metricsBody := metricsRec.Body.String()

	assert.Contains(t, metricsBody, `blade_grpc_requests_total{code="OK",method="/test.ObservabilityService/TraceAndMetrics",service="go-blade-grpc"} 1`)
	assert.Contains(t, metricsBody, `blade_grpc_requests_total{code="NotFound",method="/test.ObservabilityService/TraceAndMetrics",service="go-blade-grpc"} 1`)
	assert.Contains(t, metricsBody, `blade_grpc_request_duration_seconds_count{method="/test.ObservabilityService/TraceAndMetrics",service="go-blade-grpc"} 2`)
}

// TestCircuitBreaker_StateTransitionsAndBusinessErrorExemption 验证熔断器三态转换、快速失败与业务状态码豁免。
func TestCircuitBreaker_StateTransitionsAndBusinessErrorExemption(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	var serverCalls atomic.Int32
	srv := NewServer()
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.ResilienceService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Call",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					var in string
					_ = dec(&in)
					handler := func(innerCtx context.Context, req any) (any, error) {
						serverCalls.Add(1)
						switch in {
						case "unavailable":
							return nil, status.Error(codes.Unavailable, "downstream unavailable")
						case "not_found":
							return nil, status.Error(codes.NotFound, "entity not found")
						case "invalid_arg":
							return nil, status.Error(codes.InvalidArgument, "bad argument")
						default:
							reply := "ok"
							return &reply, nil
						}
					}
					if interceptor != nil {
						return interceptor(ctx, &in, &grpc.UnaryServerInfo{FullMethod: "/test.ResilienceService/Call"}, handler)
					}
					return handler(ctx, &in)
				},
			},
		},
	}, struct{}{})

	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	breaker := NewCircuitBreaker(BreakerConfig{
		FailureThreshold: 3,
		OpenTimeout:      80 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})

	conn, err := DialWithConfig(ClientConfig{
		Target:  lis.Addr().String(),
		Breaker: breaker,
	},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype((customCodec{}).Name())),
	)
	require.NoError(t, err)
	defer conn.Close()

	var reply string

	// 1. 业务异常（NotFound / InvalidArgument）不应计入系统故障，连续调用也不触发熔断
	for i := 0; i < 5; i++ {
		req := "not_found"
		callErr := conn.Invoke(context.Background(), "/test.ResilienceService/Call", &req, &reply)
		require.Error(t, callErr)
		assert.Equal(t, codes.NotFound, status.Code(callErr))

		reqInvalid := "invalid_arg"
		callErr = conn.Invoke(context.Background(), "/test.ResilienceService/Call", &reqInvalid, &reply)
		require.Error(t, callErr)
		assert.Equal(t, codes.InvalidArgument, status.Code(callErr))
	}
	assert.Equal(t, StateClosed, breaker.State())

	// 2. 连续 3 次系统级故障 codes.Unavailable 达到阈值，触发 StateOpen
	serverCalls.Store(0)
	for i := 0; i < 3; i++ {
		req := "unavailable"
		callErr := conn.Invoke(context.Background(), "/test.ResilienceService/Call", &req, &reply)
		require.Error(t, callErr)
		assert.Equal(t, codes.Unavailable, status.Code(callErr))
	}
	assert.Equal(t, StateOpen, breaker.State())
	assert.Equal(t, int32(3), serverCalls.Load())

	// 3. 处于 StateOpen 且未过冷却期时，拦截器直接快速失败，请求不会打到下游服务端
	reqOK := "ok"
	fastFailErr := conn.Invoke(context.Background(), "/test.ResilienceService/Call", &reqOK, &reply)
	require.Error(t, fastFailErr)
	assert.Equal(t, codes.Unavailable, status.Code(fastFailErr))
	assert.Contains(t, fastFailErr.Error(), "circuit breaker is open")
	assert.Equal(t, int32(3), serverCalls.Load(), "熔断开启期间不应向服务端发送请求")

	// 4. 等待冷却时间 OpenTimeout 过后，自动进入 StateHalfOpen，放行探测请求并恢复至 StateClosed
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, StateHalfOpen, breaker.State())

	recoverErr := conn.Invoke(context.Background(), "/test.ResilienceService/Call", &reqOK, &reply)
	require.NoError(t, recoverErr)
	assert.Equal(t, "ok", reply)
	assert.Equal(t, StateClosed, breaker.State())
	assert.Equal(t, int32(4), serverCalls.Load())
}

// TestClientResilienceInterceptor_TransientRetryAndTimeout 验证客户端瞬态错误自动重试与超时控制。
func TestClientResilienceInterceptor_TransientRetryAndTimeout(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	var attempts atomic.Int32
	srv := NewServer()
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.RetryService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "FlakyCall",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					var in string
					_ = dec(&in)
					handler := func(innerCtx context.Context, req any) (any, error) {
						if in == "slow" {
							select {
							case <-time.After(200 * time.Millisecond):
								reply := "slow-done"
								return &reply, nil
							case <-innerCtx.Done():
								return nil, status.FromContextError(innerCtx.Err()).Err()
							}
						}
						cur := attempts.Add(1)
						if cur <= 2 {
							return nil, status.Error(codes.Unavailable, "temporary network glitch")
						}
						reply := "recovered-on-attempt-3"
						return &reply, nil
					}
					if interceptor != nil {
						return interceptor(ctx, &in, &grpc.UnaryServerInfo{FullMethod: "/test.RetryService/FlakyCall"}, handler)
					}
					return handler(ctx, &in)
				},
			},
		},
	}, struct{}{})

	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	breaker := NewCircuitBreaker(BreakerConfig{
		FailureThreshold: 5,
		OpenTimeout:      time.Second,
	})

	conn, err := DialWithConfig(ClientConfig{
		Target:     lis.Addr().String(),
		Timeout:    60,
		MaxRetries: 2,
		Breaker:    breaker,
	},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype((customCodec{}).Name())),
	)
	require.NoError(t, err)
	defer conn.Close()

	// 1. 前 2 次返回 codes.Unavailable，第 3 次返回成功，客户端自动重试并拿到正确响应，且熔断器保持闭合
	var reply string
	req := "flaky"
	err = conn.Invoke(context.Background(), "/test.RetryService/FlakyCall", &req, &reply)
	require.NoError(t, err)
	assert.Equal(t, "recovered-on-attempt-3", reply)
	assert.Equal(t, int32(3), attempts.Load())
	assert.Equal(t, StateClosed, breaker.State())

	// 2. 测试客户端单次调用超时控制生效（Timeout=60ms，下游耗时 200ms，返回 DeadlineExceeded）
	reqSlow := "slow"
	err = conn.Invoke(context.Background(), "/test.RetryService/FlakyCall", &reqSlow, &reply)
	require.Error(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

// TestClientUnaryInterceptor_OverwritesPresetIdentityMetadata 验证存在预设 outgoing metadata 时采用覆写而非重复追加。
func TestClientUnaryInterceptor_OverwritesPresetIdentityMetadata(t *testing.T) {
	interceptor := ClientUnaryInterceptor()
	preset := metadata.Pairs(
		MetadataTenantID, "stale-tenant",
		MetadataUserID, "9999",
		MetadataDeptID, "8888",
		MetadataRoleID, "old-role",
		MetadataRoleName, "OldRole",
		MetadataAccount, "old-account",
		MetadataUserName, "OldUser",
		MetadataNickName, "OldNick",
		MetadataRequestID, "stale-req-id",
		MetadataLang, "en-US",
		"x-custom-passthrough", "keep-me",
	)
	ctx := metadata.NewOutgoingContext(context.Background(), preset)
	ctx = tenant.WithTenant(ctx, "100001")
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{
		TenantID: "100001",
		UserID:   42,
		DeptID:   77,
		RoleID:   "1,2",
		RoleName: "admin",
		Account:  "new-account",
		UserName: "NewUser",
		NickName: "NewNick",
	})
	ctx = context.WithValue(ctx, MetadataRequestID, "fresh-req-id")
	ctx = i18n.WithLocale(ctx, i18n.LocaleZH)

	err := interceptor(ctx, "/test.TestService/Echo", nil, nil, nil, func(outCtx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		md, ok := metadata.FromOutgoingContext(outCtx)
		require.True(t, ok)
		assert.Equal(t, []string{"100001"}, md.Get(MetadataTenantID))
		assert.Equal(t, []string{"42"}, md.Get(MetadataUserID))
		assert.Equal(t, []string{"77"}, md.Get(MetadataDeptID))
		assert.Equal(t, []string{"1%2C2"}, md.Get(MetadataRoleID))
		assert.Equal(t, []string{"admin"}, md.Get(MetadataRoleName))
		assert.Equal(t, []string{"new-account"}, md.Get(MetadataAccount))
		assert.Equal(t, []string{"NewUser"}, md.Get(MetadataUserName))
		assert.Equal(t, []string{"NewNick"}, md.Get(MetadataNickName))
		assert.Equal(t, []string{"fresh-req-id"}, md.Get(MetadataRequestID))
		assert.Equal(t, []string{i18n.LocaleZH}, md.Get(MetadataLang))
		assert.Equal(t, []string{"keep-me"}, md.Get("x-custom-passthrough"))
		return nil
	})
	require.NoError(t, err)
	// 验证不会原地污染调用方持有的 preset MD
	assert.Equal(t, []string{"stale-tenant"}, preset.Get(MetadataTenantID))
}

// TestClientResilienceInterceptor_HalfOpenPanicReleasesSlot 验证半开探测触发 panic 时 defer 必录失败，防止熔断器永久卡死在半开状态。
func TestClientResilienceInterceptor_HalfOpenPanicReleasesSlot(t *testing.T) {
	breaker := NewCircuitBreaker(BreakerConfig{
		FailureThreshold: 1,
		OpenTimeout:      25 * time.Millisecond,
		HalfOpenMaxCalls: 1,
	})
	interceptor := ClientResilienceInterceptor(ClientConfig{
		Breaker: breaker,
	})

	// 1. 先触发一次系统故障进入 Open
	err := interceptor(context.Background(), "/test.Service/Call", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		return status.Error(codes.Unavailable, "boom")
	})
	require.Error(t, err)
	require.Equal(t, StateOpen, breaker.State())

	// 2. 等待进入 HalfOpen 后在探测调用中触发 panic
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, StateHalfOpen, breaker.State())

	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		_ = interceptor(context.Background(), "/test.Service/Call", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			panic("simulated invoker panic")
		})
	}()
	require.Equal(t, "simulated invoker panic", recovered)
	require.Equal(t, StateOpen, breaker.State(), "panic during half-open probe must record failure and transition back to Open")

	// 3. 再次等待冷却期后，应能正常放行探测并恢复至 Closed
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, StateHalfOpen, breaker.State())
	err = interceptor(context.Background(), "/test.Service/Call", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, StateClosed, breaker.State())
}

// TestClientResilienceInterceptor_TimeoutDefaultsAndOverride 验证客户端默认 5s 超时、负值禁用与保留上游 deadline。
func TestClientResilienceInterceptor_TimeoutDefaultsAndOverride(t *testing.T) {
	require.Equal(t, int64(5000), DefaultClientTimeoutMs)

	t.Run("zero_timeout_applies_default_5s", func(t *testing.T) {
		interceptor := ClientResilienceInterceptor(ClientConfig{Timeout: 0, DisableBreaker: true})
		start := time.Now()
		err := interceptor(context.Background(), "/test.Service/Call", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			deadline, hasDeadline := ctx.Deadline()
			require.True(t, hasDeadline, "Timeout == 0 must apply default 5s deadline")
			remaining := deadline.Sub(start)
			require.GreaterOrEqual(t, remaining, 4500*time.Millisecond)
			require.LessOrEqual(t, remaining, 5200*time.Millisecond)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("negative_timeout_disables_default_deadline", func(t *testing.T) {
		interceptor := ClientResilienceInterceptor(ClientConfig{Timeout: -1, DisableBreaker: true})
		err := interceptor(context.Background(), "/test.Service/Call", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			_, hasDeadline := ctx.Deadline()
			require.False(t, hasDeadline, "Timeout < 0 must disable interceptor default deadline")
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("positive_timeout_uses_configured_value", func(t *testing.T) {
		interceptor := ClientResilienceInterceptor(ClientConfig{Timeout: 250, DisableBreaker: true})
		start := time.Now()
		err := interceptor(context.Background(), "/test.Service/Call", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			deadline, hasDeadline := ctx.Deadline()
			require.True(t, hasDeadline)
			remaining := deadline.Sub(start)
			require.GreaterOrEqual(t, remaining, 150*time.Millisecond)
			require.LessOrEqual(t, remaining, 350*time.Millisecond)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("preserves_caller_deadline_shorter_or_longer", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			clientTimeout  int64
			callerDuration time.Duration
		}{
			{"default_with_shorter_caller", 0, 120 * time.Millisecond},
			{"default_with_longer_caller", 0, 12 * time.Second},
			{"configured_with_longer_caller", 200, 10 * time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				interceptor := ClientResilienceInterceptor(ClientConfig{Timeout: tc.clientTimeout, DisableBreaker: true})
				callerCtx, cancel := context.WithTimeout(context.Background(), tc.callerDuration)
				defer cancel()
				wantDeadline, _ := callerCtx.Deadline()

				err := interceptor(callerCtx, "/test.Service/Call", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
					gotDeadline, hasDeadline := ctx.Deadline()
					require.True(t, hasDeadline)
					require.Equal(t, wantDeadline, gotDeadline, "must preserve caller deadline without overriding")
					return nil
				})
				require.NoError(t, err)
			})
		}
	})
}
