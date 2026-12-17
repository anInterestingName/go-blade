package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	resourcev1 "github.com/go-blade/api/proto/resource/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/auditlog"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/errorlog"
	"github.com/go-blade/pkg/gateway"
	"github.com/go-blade/pkg/jwt"
	pkgmiddleware "github.com/go-blade/pkg/middleware"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/svc"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

type runtimeSystemMock struct {
	systemv1.SystemServiceClient
	role               string
	realtimePerms      []string
	routeButtons       []string
	lastGetUser        *systemv1.GetUserRequest
	getUserCalls       int
	getUserRoutesCalls int
}

func (m *runtimeSystemMock) GetUser(ctx context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	m.getUserCalls++
	m.lastGetUser = req
	tid := tenant.FromTenant(ctx)
	if claims := jwt.FromClaims(ctx); claims != nil && claims.TenantID != "" {
		tid = claims.TenantID
	}
	role := m.role
	if role == "" {
		role = "staff"
	}
	resp := &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.UserId,
			TenantId: tid,
			DeptId:   10,
			Status:   1,
			Account:  "rt-user",
			Name:     "Runtime User",
		},
		Roles: []string{role},
	}
	if !req.IdentityOnly {
		resp.Permissions = append([]string(nil), m.realtimePerms...)
	}
	return resp, nil
}

func (m *runtimeSystemMock) GetUserRoutes(_ context.Context, _ *systemv1.GetUserRoutesRequest, _ ...grpc.CallOption) (*systemv1.GetUserRoutesResponse, error) {
	m.getUserRoutesCalls++
	return &systemv1.GetUserRoutesResponse{Buttons: append([]string(nil), m.routeButtons...)}, nil
}

type runtimePaymentMock struct {
	commercev1.CommercePaymentServiceClient
	resp *commercev1.PaymentMerchantDiagnostic
	err  error
}

func (m *runtimePaymentMock) TestPaymentMerchant(_ context.Context, _ *commercev1.IDRequest, _ ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
	return m.resp, m.err
}

func buildRuntimeTestContract(t *testing.T) *contract.Registry {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("api/proto/runtime_test/v1/runtime.proto"),
		Package:    proto.String("runtime_test.v1"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{"api/proto/blade/v1/contract.proto", "api/proto/commerce/v1/commerce.proto", "api/proto/commerce/v1/payment.proto"},
		Service: []*descriptorpb.ServiceDescriptorProto{
			{
				Name: proto.String("RuntimeTestService"),
				Options: func() *descriptorpb.ServiceOptions {
					so := &descriptorpb.ServiceOptions{}
					proto.SetExtension(so, bladev1.E_Service, &bladev1.ServiceOptions{
						LogicalService:     "commerce",
						DefaultRpcScope:    "blade.rpc.commerce.access",
						DefaultRpcIdentity: bladev1.RpcIdentity_USER,
						GatewayExposed:     true,
						BackendAuthMode:    bladev1.BackendAuthMode_REALTIME_RESOLVE,
						DefaultHttpProfile: &bladev1.HttpProfile{
							JsonNaming:       bladev1.JsonNaming_SNAKE_CASE,
							NoStore:          true,
							OmitAuditPayload: true,
							MaxBodyBytes:     128 << 10,
							TenantMode:       bladev1.TenantMode_COMMERCE_FIXED,
							ErrorProfile:     bladev1.ErrorProfile_PAYMENT,
						},
					})
					return so
				}(),
				Method: []*descriptorpb.MethodDescriptorProto{
					{
						Name:       proto.String("TestPaymentMerchant"),
						InputType:  proto.String(".commerce.v1.IDRequest"),
						OutputType: proto.String(".commerce.v1.PaymentMerchantDiagnostic"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{
									Method:           "POST",
									Path:             "/blade-rt/payment/merchant/test",
									RequestMode:      bladev1.RequestMode_JSON_STRICT,
									ResponseMode:     bladev1.ResponseMode_PROTO_JSON,
									IdempotentMode:   bladev1.IdempotentMode_HEADER_KEY,
									AuditObjectField: "id",
									RateLimitGroup:   "payment-diag",
								},
								Auth: &bladev1.AuthPolicy{
									Access:          bladev1.AccessLevel_PERMISSION,
									Permissions:     []string{commercev1.PermissionPaymentSettingsEdit},
									ExactPermission: true,
								},
							}
							opt := &descriptorpb.MethodOptions{}
							proto.SetExtension(opt, bladev1.E_Method, mo)
							return opt
						}(),
					},
					{
						Name:       proto.String("CachedPermAction"),
						InputType:  proto.String(".commerce.v1.IDRequest"),
						OutputType: proto.String(".commerce.v1.PaymentMerchantDiagnostic"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{
									Method:         "POST",
									Path:           "/blade-rt/commerce/cached",
									RequestMode:    bladev1.RequestMode_JSON_STRICT,
									ResponseMode:   bladev1.ResponseMode_PROTO_JSON,
									IdempotentMode: bladev1.IdempotentMode_BYPASS_REPLAY,
								},
								Auth: &bladev1.AuthPolicy{
									Access:      bladev1.AccessLevel_PERMISSION,
									Permissions: []string{"commerce:cached:write"},
								},
							}
							opt := &descriptorpb.MethodOptions{}
							proto.SetExtension(opt, bladev1.E_Method, mo)
							return opt
						}(),
					},
					{
						Name:       proto.String("NotifyWebhook"),
						InputType:  proto.String(".commerce.v1.IDRequest"),
						OutputType: proto.String(".commerce.v1.PaymentMerchantDiagnostic"),
						Options: func() *descriptorpb.MethodOptions {
							mo := &bladev1.MethodOptions{
								Http: &bladev1.HttpBinding{
									Method:        "POST",
									Path:          "/blade-rt/payment/notify/{channel}/{merchant_id}",
									CustomHandler: true,
								},
								Auth: &bladev1.AuthPolicy{
									Access: bladev1.AccessLevel_PUBLIC,
								},
								Rpc: &bladev1.RpcPolicy{
									Identity: bladev1.RpcIdentity_MACHINE,
								},
							}
							opt := &descriptorpb.MethodOptions{}
							proto.SetExtension(opt, bladev1.E_Method, mo)
							return opt
						}(),
					},
				},
			},
		},
	}

	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(descriptorpb.File_google_protobuf_descriptor_proto))
	require.NoError(t, files.RegisterFile(bladev1.File_api_proto_blade_v1_contract_proto))
	require.NoError(t, files.RegisterFile(systemv1.File_api_proto_system_v1_system_proto))
	// commerce.proto 依赖 fulfillment.proto；直接注册其依赖以确保 protodesc.NewFile 解析通过。
	commerceFile := commercev1.File_api_proto_commerce_v1_commerce_proto
	for i := 0; i < commerceFile.Imports().Len(); i++ {
		imp := commerceFile.Imports().Get(i)
		if _, err := files.FindFileByPath(imp.Path()); err != nil {
			require.NoError(t, files.RegisterFile(imp))
		}
	}
	require.NoError(t, files.RegisterFile(commerceFile))
	require.NoError(t, files.RegisterFile(commercev1.File_api_proto_commerce_v1_payment_proto))

	fd, err := protodesc.NewFile(fdp, files)
	require.NoError(t, err)
	reg, err := contract.Load(fd)
	require.NoError(t, err)
	return reg
}

func findContractRoute(t *testing.T, reg *contract.Registry, method, normPath string) contract.HTTPRouteSpec {
	t.Helper()
	for _, r := range reg.HTTPRoutes() {
		if r.HTTPMethod == method && r.NormalizedPath == normPath {
			return r
		}
	}
	t.Fatalf("contract route %s %s not found", method, normPath)
	return contract.HTTPRouteSpec{}
}

func TestContractRuntimeSparseAndPermissionsAndErrorMapping(t *testing.T) {
	reg := buildRuntimeTestContract(t)
	exactRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/payment/merchant/test")
	cachedRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/commerce/cached")
	publicRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/payment/notify/{channel}/{merchant_id}")

	// 1. 稀疏 &svc.ServiceContext{} 构造下不发生 nil panic。
	sysMock := &runtimeSystemMock{
		role:          "administrator",
		realtimePerms: []string{}, // 缺少精确权限
		routeButtons:  []string{"commerce:cached:write"},
	}
	sparseSvc := &svc.ServiceContext{
		SystemClient: sysMock,
	}
	sparseSvc.Config.CommerceTenantID = "shop"
	rt := NewContractRuntime(sparseSvc)

	// exact_permission=true 时，即使角色是 administrator，无实时精确权限仍返回 403！
	epExact := (&gateway.Endpoint[*commercev1.IDRequest, *commercev1.PaymentMerchantDiagnostic]{
		Route:      exactRoute,
		Adapters:   rt.Adapters(),
		NewRequest: func() *commercev1.IDRequest { return &commercev1.IDRequest{} },
		Call: func(ctx context.Context, req *commercev1.IDRequest, opts ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
			return &commercev1.PaymentMerchantDiagnostic{MerchantId: req.Id}, nil
		},
	}).Handler()

	newExactReq := func() *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/blade-rt/payment/merchant/test", strings.NewReader(`{"id":"100"}`))
		return r.WithContext(tenant.WithTenant(pkgmiddleware.WithClaims(r.Context(), &jwt.BladeClaims{
			TenantID: "shop",
			UserID:   7,
		}), "shop"))
	}
	w403 := httptest.NewRecorder()
	epExact(w403, newExactReq())
	require.Equal(t, http.StatusForbidden, w403.Code)
	require.NotNil(t, sysMock.lastGetUser)
	require.False(t, sysMock.lastGetUser.IdentityOnly)

	// 授予精确权限后通过，并校验 Payment 错误映射保留 SettingsConflict (48112/409)。
	sysMock.realtimePerms = []string{commercev1.PermissionPaymentSettingsEdit}
	w200 := httptest.NewRecorder()
	epExact(w200, newExactReq())
	require.Equal(t, http.StatusOK, w200.Code)

	require.Equal(t, xerr.SettingsConflict, rt.mapError(t.Context(), contract.ErrorProfilePayment, xerr.ToGrpcError(xerr.NewCode(xerr.SettingsConflict))).(*xerr.CodeError).GetCode())

	// exact_permission=false 时走缓存/GetUserRoutes 且允许超级管理员豁免。
	epCached := (&gateway.Endpoint[*commercev1.IDRequest, *commercev1.PaymentMerchantDiagnostic]{
		Route:      cachedRoute,
		Adapters:   rt.Adapters(),
		NewRequest: func() *commercev1.IDRequest { return &commercev1.IDRequest{} },
		Call: func(_ context.Context, _ *commercev1.IDRequest, _ ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
			return nil, status.Error(codes.NotFound, "raw internal db id")
		},
	}).Handler()
	reqCached := httptest.NewRequest(http.MethodPost, "/blade-rt/commerce/cached", strings.NewReader(`{"id":"100"}`))
	reqCached = reqCached.WithContext(tenant.WithTenant(pkgmiddleware.WithClaims(reqCached.Context(), &jwt.BladeClaims{
		TenantID: "shop",
		UserID:   7,
	}), "shop"))
	wCachedErr := httptest.NewRecorder()
	epCached(wCachedErr, reqCached)
	require.Equal(t, http.StatusOK, wCachedErr.Code)
	require.Contains(t, wCachedErr.Body.String(), `"code":48203`)
	require.NotContains(t, wCachedErr.Body.String(), "raw internal db id")

	// 2. PUBLIC + COMMERCE_FIXED 校验（含 nil custom handler 拒绝）
	_, err := rt.WrapCustomHandler(publicRoute, nil)
	require.Error(t, err)

	var seenTenant string
	customWrapped, err := rt.WrapCustomHandler(publicRoute, func(w http.ResponseWriter, r *http.Request) {
		seenTenant = tenant.FromTenant(r.Context())
		w.WriteHeader(http.StatusNoContent)
	})
	require.NoError(t, err)

	wPubOK := httptest.NewRecorder()
	customWrapped(wPubOK, httptest.NewRequest(http.MethodPost, "/blade-rt/payment/notify/WECHAT/123", nil))
	require.Equal(t, http.StatusNoContent, wPubOK.Code)
	require.Equal(t, "shop", seenTenant)

	// PUBLIC webhook 携带错误显式租户头时返回 403
	rWrongTenant := httptest.NewRequest(http.MethodPost, "/blade-rt/payment/notify/WECHAT/123", nil)
	rWrongTenant = rWrongTenant.WithContext(tenant.WithTenant(rWrongTenant.Context(), "other"))
	wPubBad := httptest.NewRecorder()
	customWrapped(wPubBad, rWrongTenant)
	require.Equal(t, http.StatusForbidden, wPubBad.Code)
}

func TestContractRuntimeGovernanceMiddlewareAuditAndPostRegistrationClientMutation(t *testing.T) {
	reg := buildRuntimeTestContract(t)
	exactRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/payment/merchant/test")
	cachedRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/commerce/cached")
	publicRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/payment/notify/{channel}/{merchant_id}")

	c := config.Config{
		CommerceTenantID: "shop",
		Auth: config.AuthConfig{
			AccessSecret: "contract-runtime-secret-key-for-test-only",
		},
	}
	s := svc.NewServiceContext(c)
	t.Cleanup(s.Close)
	s.SystemClient = &runtimeSystemMock{
		role:          "ops",
		realtimePerms: []string{commercev1.PermissionPaymentSettingsEdit},
		routeButtons:  []string{"commerce:cached:write"},
	}

	rt := NewContractRuntime(s)
	web := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(web.Stop)

	memAudit := auditlog.NewMemoryRecorder()
	errMem := errorlog.NewMemoryRecorder()

	// 模拟 M3-M5 全局中间件链顺序：GovernanceMiddleware -> AuthMiddleware -> AuditMiddleware -> ErrorLogMiddleware
	web.Use(rt.GovernanceMiddleware())
	web.Use(s.AuthMiddleware.Handle)
	web.Use(auditlog.AuditMiddleware("test-gateway", memAudit))
	web.Use(errorlog.ErrorLogMiddleware("test-gateway", errMem))

	// 故意在 s.CommercePaymentClient == nil 时完成路由注册（验证与既有 mock 测试兼容）。
	ep := &gateway.Endpoint[*commercev1.IDRequest, *commercev1.PaymentMerchantDiagnostic]{
		Route:      exactRoute,
		Adapters:   rt.Adapters(),
		ClientFn:   func() any { return s.CommercePaymentClient },
		NewRequest: func() *commercev1.IDRequest { return &commercev1.IDRequest{} },
		Call: func(ctx context.Context, req *commercev1.IDRequest, opts ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
			return s.CommercePaymentClient.TestPaymentMerchant(ctx, req, opts...)
		},
	}
	h, err := ep.BuildHandler()
	require.NoError(t, err)
	web.AddRoutes([]rest.Route{{Method: exactRoute.HTTPMethod, Path: gateway.RestPath(exactRoute.Path), Handler: h}}, gateway.RouteOptions(exactRoute)...)

	epCached := &gateway.Endpoint[*commercev1.IDRequest, *commercev1.PaymentMerchantDiagnostic]{
		Route:      cachedRoute,
		Adapters:   rt.Adapters(),
		ClientFn:   func() any { return s.CommercePaymentClient },
		NewRequest: func() *commercev1.IDRequest { return &commercev1.IDRequest{} },
		Call: func(ctx context.Context, req *commercev1.IDRequest, opts ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
			return s.CommercePaymentClient.TestPaymentMerchant(ctx, req, opts...)
		},
	}
	hCached, err := epCached.BuildHandler()
	require.NoError(t, err)
	web.AddRoutes([]rest.Route{{Method: cachedRoute.HTTPMethod, Path: gateway.RestPath(cachedRoute.Path), Handler: hCached}})

	hPub, err := rt.WrapCustomHandler(publicRoute, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	require.NoError(t, err)
	web.AddRoutes([]rest.Route{{Method: publicRoute.HTTPMethod, Path: gateway.RestPath(publicRoute.Path), Handler: hPub}})

	// 验证白名单自动同步（含参数化路径转换为前缀通配）与路由治理查询方法。
	require.Contains(t, s.AuthMiddleware.Whitelist(), "/blade-rt/payment/notify/*")
	require.Equal(t, []string{"/blade-rt/payment/notify/:channel/:merchant_id"}, rt.PublicPaths())

	reqExactLookup := httptest.NewRequest(http.MethodPost, "/blade-rt/payment/merchant/test", nil)
	require.True(t, rt.IsOmitAuditPayload(reqExactLookup))
	require.True(t, rt.IsExactPermission(reqExactLookup))
	require.True(t, rt.IsNoStore(reqExactLookup))
	require.False(t, rt.IsBypassReplay(reqExactLookup))
	require.Equal(t, "payment-diag", rt.RateLimitGroup(reqExactLookup))

	reqCachedLookup := httptest.NewRequest(http.MethodPost, "/blade-rt/commerce/cached", nil)
	require.True(t, rt.IsBypassReplay(reqCachedLookup))
	require.False(t, rt.IsExactPermission(reqCachedLookup))

	reqPubLookup := httptest.NewRequest(http.MethodPost, "/blade-rt/payment/notify/ALIPAY/999", nil)
	require.True(t, rt.IsOmitAuditPayload(reqPubLookup))

	// 1. PUBLIC 路由无需 JWT 直接放行。
	wPub := httptest.NewRecorder()
	web.ServeHTTP(wPub, httptest.NewRequest(http.MethodPost, "/blade-rt/payment/notify/ALIPAY/999", nil))
	require.Equal(t, http.StatusNoContent, wPub.Code)

	tok, err := s.JWTHandler.GenerateToken(jwt.TokenPayload{TenantID: "shop", UserID: 7})
	require.NoError(t, err)

	doAuthPost := func(body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/blade-rt/payment/merchant/test", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Blade-Auth", "bearer "+tok.AccessToken)
		r.Header.Set("Blade-Tenant-Id", "shop")
		w := httptest.NewRecorder()
		web.ServeHTTP(w, r)
		return w
	}

	// 2. Client 未注入时返回 HTTP 503。
	w503 := doAuthPost(`{"id":"777"}`)
	require.Equal(t, http.StatusServiceUnavailable, w503.Code)
	require.Contains(t, w503.Body.String(), `"商城服务暂不可用"`)

	// 3. 注册后动态注入 Client mock（与 vpn_handler_test / commerce_payment_settings_test 一致）。
	s.CommercePaymentClient = &runtimePaymentMock{
		resp: &commercev1.PaymentMerchantDiagnostic{
			MerchantId: "777",
			Channel:    "WECHAT",
			Healthy:    true,
			LatencyMs:  12,
		},
	}
	wOK := doAuthPost(`{"id":"777"}`)
	require.Equal(t, http.StatusOK, wOK.Code)
	var env map[string]any
	require.NoError(t, json.Unmarshal(wOK.Body.Bytes(), &env))
	require.Equal(t, float64(200), env["code"])
	data := env["data"].(map[string]any)
	require.Equal(t, "777", data["merchant_id"])
	require.Equal(t, true, data["healthy"])

	// 4. 验证 GovernanceMiddleware 预先注入 WithPayloadOmitted 后，AuditMiddleware 正确保留 object_id="777" 且不泄露请求正文！
	entries := memAudit.Entries()
	require.NotEmpty(t, entries)
	last := entries[len(entries)-1]
	require.Contains(t, last.RequestBody, `"object_id":"777"`)

	// 5. 验证出站策略缺失错误 -> code 503 + ErrorRecorder。
	s.CommercePaymentClient = &runtimePaymentMock{
		err: status.Error(codes.Unimplemented, "出站内网 RPC 未获授权"),
	}
	wPolicy := doAuthPost(`{"id":"777"}`)
	require.Equal(t, http.StatusOK, wPolicy.Code)
	require.Contains(t, wPolicy.Body.String(), `"code":503`)
	require.NotEmpty(t, errMem.Entries())
	require.Equal(t, "rpc_outbound_policy_denied", errMem.Entries()[len(errMem.Entries())-1].ErrorType)
}

func TestContractRuntimeBeforeInvokePreservesCodeError(t *testing.T) {
	reg := buildRuntimeTestContract(t)
	paymentRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/payment/merchant/test")

	// 额外克隆一份 ErrorProfileCommerce 路由，覆盖 COMMERCE 与 PAYMENT 两种异常剖面。
	commerceRoute := paymentRoute
	commerceMethod := *paymentRoute.Method
	commerceMethod.HTTP.ErrorProfile = contract.ErrorProfileCommerce
	commerceRoute.Method = &commerceMethod
	commerceRoute.Path = "/blade-rt/commerce/before-invoke"
	commerceRoute.NormalizedPath = "/blade-rt/commerce/before-invoke"

	sysMock := &runtimeSystemMock{
		role:          "ops",
		realtimePerms: []string{commercev1.PermissionPaymentSettingsEdit},
	}
	sparseSvc := &svc.ServiceContext{SystemClient: sysMock}
	sparseSvc.Config.CommerceTenantID = "shop"
	rt := NewContractRuntime(sparseSvc)

	for _, tc := range []struct {
		name    string
		route   contract.HTTPRouteSpec
		hookErr error
		want    int
		wantMsg string
	}{
		{
			name:    "payment_profile_400",
			route:   paymentRoute,
			hookErr: xerr.NewCodeError(xerr.RequestParamError, "自定义前置参数校验失败"),
			want:    xerr.RequestParamError,
			wantMsg: "自定义前置参数校验失败",
		},
		{
			name:    "commerce_profile_400",
			route:   commerceRoute,
			hookErr: xerr.NewCodeError(xerr.RequestParamError, "商城前置参数错误"),
			want:    xerr.RequestParamError,
			wantMsg: "商城前置参数错误",
		},
		{
			name:    "commerce_profile_403",
			route:   commerceRoute,
			hookErr: xerr.NewCodeError(xerr.Forbidden, "商城前置禁止访问"),
			want:    xerr.Forbidden,
			wantMsg: "商城前置禁止访问",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep := (&gateway.Endpoint[*commercev1.IDRequest, *commercev1.PaymentMerchantDiagnostic]{
				Route:      tc.route,
				Adapters:   rt.Adapters(),
				NewRequest: func() *commercev1.IDRequest { return &commercev1.IDRequest{} },
				BeforeInvoke: func(_ context.Context, _ *http.Request, _ *commercev1.IDRequest) error {
					return tc.hookErr
				},
				Call: func(_ context.Context, _ *commercev1.IDRequest, _ ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
					t.Fatal("Call must not run when BeforeInvoke returns error")
					return nil, nil
				},
			}).Handler()

			r := httptest.NewRequest(http.MethodPost, tc.route.Path, strings.NewReader(`{"id":"100"}`))
			r = r.WithContext(tenant.WithTenant(pkgmiddleware.WithClaims(r.Context(), &jwt.BladeClaims{
				TenantID: "shop",
				UserID:   7,
			}), "shop"))
			w := httptest.NewRecorder()
			ep(w, r)

			require.Equal(t, http.StatusOK, w.Code)
			var env map[string]any
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &env))
			require.Equal(t, float64(tc.want), env["code"])
			require.Equal(t, tc.wantMsg, env["msg"])
			require.NotEqual(t, float64(xerr.CommerceUnavailable), env["code"])
		})
	}
}

func TestContractRuntimeGovernanceMaxBytesWithAuditMiddleware(t *testing.T) {
	reg := buildRuntimeTestContract(t)
	baseRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/commerce/cached")

	// 覆盖 max_body_bytes=64 且 omit_audit_payload=false（保留审计载荷场景）。
	auditedRoute := baseRoute
	auditedRoute.Binding.OmitAuditPayload = false
	auditedRoute.Binding.MaxBodyBytes = 64
	auditedRoute.Path = "/blade-rt/commerce/audited-limit"
	auditedRoute.NormalizedPath = "/blade-rt/commerce/audited-limit"

	sysMock := &runtimeSystemMock{
		role:         "ops",
		routeButtons: []string{"commerce:cached:write"},
	}
	sparseSvc := &svc.ServiceContext{SystemClient: sysMock}
	sparseSvc.Config.CommerceTenantID = "shop"
	rt := NewContractRuntime(sparseSvc)

	ep := (&gateway.Endpoint[*commercev1.IDRequest, *commercev1.PaymentMerchantDiagnostic]{
		Route:      auditedRoute,
		Adapters:   rt.Adapters(),
		NewRequest: func() *commercev1.IDRequest { return &commercev1.IDRequest{} },
		Call: func(_ context.Context, req *commercev1.IDRequest, _ ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
			return &commercev1.PaymentMerchantDiagnostic{MerchantId: req.Id, Healthy: true}, nil
		},
	}).Handler()

	memAudit := auditlog.NewMemoryRecorder()
	chain := rt.GovernanceMiddleware()(auditlog.AuditMiddleware("test-gateway", memAudit)(ep))

	newReq := func(body string, chunked bool) *http.Request {
		r := httptest.NewRequest(http.MethodPost, auditedRoute.Path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		if chunked {
			r.ContentLength = -1
		}
		return r.WithContext(tenant.WithTenant(pkgmiddleware.WithClaims(r.Context(), &jwt.BladeClaims{
			TenantID: "shop",
			UserID:   7,
		}), "shop"))
	}

	oversized := `{"id":"` + strings.Repeat("9", 80) + `"}`

	// 1. 已知 Content-Length > 64 -> HTTP 413 JSON
	wKnown := httptest.NewRecorder()
	chain(wKnown, newReq(oversized, false))
	require.Equal(t, http.StatusRequestEntityTooLarge, wKnown.Code)
	require.Contains(t, wKnown.Body.String(), `"code":413`)

	// 2. 分块/未知 Content-Length (-1) 且载荷 > 64 -> Stage 1 MaxBytesReader 生效，返回 HTTP 413 JSON（不被 AuditMiddleware 吞为 400）
	wChunked := httptest.NewRecorder()
	chain(wChunked, newReq(oversized, true))
	require.Equal(t, http.StatusRequestEntityTooLarge, wChunked.Code)
	require.Contains(t, wChunked.Body.String(), `"code":413`)

	// 3. 未超限请求正常通过并由 AuditMiddleware 采集请求体。
	wOK := httptest.NewRecorder()
	chain(wOK, newReq(`{"id":"123"}`, true))
	require.Equal(t, http.StatusOK, wOK.Code)
	require.Contains(t, wOK.Body.String(), `"code":200`)
	entries := memAudit.Entries()
	require.NotEmpty(t, entries)
	require.Contains(t, entries[len(entries)-1].RequestBody, `"id":"123"`)
}

func TestContractRuntimeConcurrentPublicWhitelistSync(t *testing.T) {
	reg := buildRuntimeTestContract(t)
	basePub := findContractRoute(t, reg, http.MethodPost, "/blade-rt/payment/notify/{channel}/{merchant_id}")

	c := config.Config{
		CommerceTenantID: "shop",
		Auth: config.AuthConfig{
			AccessSecret: "contract-runtime-secret-key-for-test-only",
		},
	}
	s := svc.NewServiceContext(c)
	t.Cleanup(s.Close)
	rt := NewContractRuntime(s)

	const total = 12
	var wg sync.WaitGroup
	wg.Add(total)
	for i := 0; i < total; i++ {
		i := i
		go func() {
			defer wg.Done()
			r := basePub
			p := fmt.Sprintf("/blade-rt/public/concurrent-%d", i)
			r.Path = p
			r.NormalizedPath = p
			_, err := rt.WrapCustomHandler(r, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
			require.NoError(t, err)
		}()
	}
	wg.Wait()

	wl := s.AuthMiddleware.Whitelist()
	for i := 0; i < total; i++ {
		require.Contains(t, wl, fmt.Sprintf("/blade-rt/public/concurrent-%d", i))
	}
}

// TestExactPermissionMiddlewareSingleGetUserCall 验证 exact_permission 路由经完整网关中间件链处理时仅查询一次 SystemClient.GetUser。
func TestExactPermissionMiddlewareSingleGetUserCall(t *testing.T) {
	sysMock := &runtimeSystemMock{
		role:          "administrator",
		realtimePerms: []string{commercev1.PermissionPaymentSettingsView},
	}
	s := &svc.ServiceContext{
		CommerceClient:        &commerceMock{},
		CommercePaymentClient: &paymentClientFixture{},
		SystemClient:          sysMock,
		TokenValidator:        commerceValidator{},
		AuditRecorder:         auditlog.NewMemoryRecorder(),
		ErrorRecorder:         errorlog.NewMemoryRecorder(),
	}
	s.Config.CommerceTenantID = "shop"
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)

	req := httptest.NewRequest(http.MethodGet, commercePaymentPath+"/settings", nil)
	req.Header.Set("Blade-Auth", "buyer")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	require.Equal(t, 1, sysMock.getUserCalls, "exact_permission 路由经 permissionLoadMiddleware 后不得重复调用 GetUser")
	require.NotNil(t, sysMock.lastGetUser)
	require.False(t, sysMock.lastGetUser.IdentityOnly)

	// 即使超级管理员缺少精确权限，仍被拒绝且仅调用一次 GetUser。
	sysMock.getUserCalls = 0
	sysMock.realtimePerms = []string{"*", "*:*:*"}
	w403 := httptest.NewRecorder()
	server.ServeHTTP(w403, req)
	require.Equal(t, http.StatusForbidden, w403.Code)
	require.Equal(t, 1, sysMock.getUserCalls)
}

// TestContractRuntime_NativePublicAndOptionalAuthAndEffectiveAuth 验证原生公开路径注册、可选鉴权同步及逐绑定权限覆盖。
func TestContractRuntime_NativePublicAndOptionalAuthAndEffectiveAuth(t *testing.T) {
	s := &svc.ServiceContext{
		SystemClient:   &runtimeSystemMock{role: "administrator"},
		TokenValidator: commerceValidator{},
		AuditRecorder:  auditlog.NewMemoryRecorder(),
		ErrorRecorder:  errorlog.NewMemoryRecorder(),
	}
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)

	require.Contains(t, s.AuthMiddleware.Whitelist(), "/blade-auth/session/csrf")
	require.NotContains(t, s.AuthMiddleware.Whitelist(), "/blade-resource/attach/content")
	require.NotContains(t, s.AuthMiddleware.OptionalAuthPaths(), "/blade-resource/attach/content")
	require.NotContains(t, s.AuthMiddleware.Whitelist(), "/blade-auth/email/binding/send")
	require.NotContains(t, s.AuthMiddleware.Whitelist(), "/blade-auth/email/binding/verify")

	// 动态重载配置后，原生公开路径必须保持且已下线路径不回流。
	s.ApplyDynamicConfig(config.Config{
		Auth: config.AuthConfig{Whitelist: []string{"/ping"}},
	})
	require.Contains(t, s.AuthMiddleware.Whitelist(), "/blade-auth/session/csrf")
	require.NotContains(t, s.AuthMiddleware.OptionalAuthPaths(), "/blade-resource/attach/content")

	// 核对 ContractRuntime LookupRoute：已下线 /blade-resource/attach/content 不再注册，presigned-url 仍受 AUTHENTICATED 保护。
	rt := NewContractRuntime(nil)
	reg, err := contract.Load(resourcev1.File_api_proto_resource_v1_resource_proto)
	require.NoError(t, err)
	for _, r := range reg.HTTPRoutes() {
		rt.registerRoute(r)
	}
	require.Empty(t, rt.OptionalAuthPaths())

	reqRemoved := httptest.NewRequest(http.MethodGet, "/blade-resource/attach/content?key=x", nil)
	_, ok := rt.LookupRoute(reqRemoved)
	require.False(t, ok)

	reqPresign := httptest.NewRequest(http.MethodGet, "/blade-resource/oss/endpoint/presigned-url?attach_id=1", nil)
	presignRoute, ok := rt.LookupRoute(reqPresign)
	require.True(t, ok)
	require.Equal(t, contract.AccessAuthenticated, presignRoute.EffectiveAuth().Access)
}

// TestCachedPermissionMiddlewareSingleGetUserCall 验证 exact_permission=false 路由经完整网关中间件链处理时仅调用一次 SystemClient.GetUser 与 GetUserRoutes。
func TestCachedPermissionMiddlewareSingleGetUserCall(t *testing.T) {
	sysMock := &runtimeSystemMock{
		role:         "staff",
		routeButtons: []string{"commerce:catalog:view"},
	}
	s := &svc.ServiceContext{
		CommerceClient: &commerceMock{},
		SystemClient:   sysMock,
		TokenValidator: commerceValidator{},
		AuditRecorder:  auditlog.NewMemoryRecorder(),
		ErrorRecorder:  errorlog.NewMemoryRecorder(),
	}
	s.Config.CommerceTenantID = "shop"
	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	RegisterHandlers(server, s)

	// 1. 非超级管理员：仅调用 1 次 GetUser (IdentityOnly=true) 与 1 次 GetUserRoutes。
	req := httptest.NewRequest(http.MethodGet, "/blade-commerce/category/list", nil)
	req.Header.Set("Blade-Auth", "buyer")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"success":true`)
	require.Equal(t, 1, sysMock.getUserCalls, "exact_permission=false 路由经 permissionLoadMiddleware 后不得重复调用 GetUser")
	require.Equal(t, 1, sysMock.getUserRoutesCalls, "exact_permission=false 路由不得重复调用 GetUserRoutes")
	require.NotNil(t, sysMock.lastGetUser)
	require.True(t, sysMock.lastGetUser.IdentityOnly)

	// 2. 超级管理员：仅调用 1 次 GetUser (IdentityOnly=true)，0 次 GetUserRoutes。
	sysMock.getUserCalls = 0
	sysMock.getUserRoutesCalls = 0
	sysMock.role = "administrator"
	sysMock.routeButtons = nil
	wAdmin := httptest.NewRecorder()
	server.ServeHTTP(wAdmin, req)

	require.Equal(t, http.StatusOK, wAdmin.Code)
	require.Contains(t, wAdmin.Body.String(), `"success":true`)
	require.Equal(t, 1, sysMock.getUserCalls)
	require.Equal(t, 0, sysMock.getUserRoutesCalls)
}

// TestHeaderKeyIdempotentFullRegisterHandlersChain 验证完整 RegisterHandlers 中间件链下 HEADER_KEY 路由不被全局 IdempotentMiddleware 误锁或毒化重试。
func TestHeaderKeyIdempotentFullRegisterHandlersChain(t *testing.T) {
	reg := buildRuntimeTestContract(t)
	headerKeyRoute := findContractRoute(t, reg, http.MethodPost, "/blade-rt/payment/merchant/test")

	sysMock := &runtimeSystemMock{
		role:          "ops",
		realtimePerms: []string{commercev1.PermissionPaymentSettingsEdit},
	}
	s := &svc.ServiceContext{
		SystemClient:   sysMock,
		TokenValidator: commerceValidator{},
		AuditRecorder:  auditlog.NewMemoryRecorder(),
		ErrorRecorder:  errorlog.NewMemoryRecorder(),
	}
	s.Config.CommerceTenantID = "shop"

	server := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(server.Stop)
	rt := registerHandlers(server, s)

	var seenKeys []string
	ep := &gateway.Endpoint[*commercev1.IDRequest, *commercev1.PaymentMerchantDiagnostic]{
		Route:      headerKeyRoute,
		Adapters:   rt.Adapters(),
		NewRequest: func() *commercev1.IDRequest { return &commercev1.IDRequest{} },
		Call: func(ctx context.Context, req *commercev1.IDRequest, _ ...grpc.CallOption) (*commercev1.PaymentMerchantDiagnostic, error) {
			seenKeys = append(seenKeys, gateway.IdempotencyKeyFromContext(ctx))
			return &commercev1.PaymentMerchantDiagnostic{MerchantId: req.Id, Healthy: true}, nil
		},
	}
	h, err := ep.BuildHandler()
	require.NoError(t, err)
	server.AddRoutes([]rest.Route{{
		Method:  headerKeyRoute.HTTPMethod,
		Path:    gateway.RestPath(headerKeyRoute.Path),
		Handler: h,
	}}, gateway.RouteOptions(headerKeyRoute)...)

	newReq := func(hdrs ...[2]string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/blade-rt/payment/merchant/test", strings.NewReader(`{"id":"100"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Blade-Auth", "buyer")
		r.Header.Set("Blade-Tenant-Id", "shop")
		for _, kv := range hdrs {
			r.Header.Add(kv[0], kv[1])
		}
		return r
	}

	// 1. 携带 Blade-Idempotent-Token 返回 400，且不得向 IdempotentMiddleware 写入锁毒化后续同值 Idempotency-Key。
	wBlade := httptest.NewRecorder()
	server.ServeHTTP(wBlade, newReq([2]string{"Blade-Idempotent-Token", "poison-token-x"}))
	require.NotEqual(t, http.StatusConflict, wBlade.Code)
	require.Contains(t, wBlade.Body.String(), `"code":400`)
	require.Empty(t, seenKeys)

	wAfterBlade := httptest.NewRecorder()
	server.ServeHTTP(wAfterBlade, newReq([2]string{"Idempotency-Key", "poison-token-x"}))
	require.Equal(t, http.StatusOK, wAfterBlade.Code)
	require.Contains(t, wAfterBlade.Body.String(), `"code":200`)
	require.Equal(t, []string{"poison-token-x"}, seenKeys)

	// 2. 携带重复 Idempotency-Key 头返回 400，且不得毒化后续合法单值重试。
	wDup := httptest.NewRecorder()
	server.ServeHTTP(wDup, newReq([2]string{"Idempotency-Key", "dup-valid-key"}, [2]string{"Idempotency-Key", "dup-other-key"}))
	require.NotEqual(t, http.StatusConflict, wDup.Code)
	require.Contains(t, wDup.Body.String(), `"code":400`)

	// 3. 携带空白 Idempotency-Key 头返回 400。
	wBlank := httptest.NewRecorder()
	server.ServeHTTP(wBlank, newReq([2]string{"Idempotency-Key", "   "}))
	require.NotEqual(t, http.StatusConflict, wBlank.Code)
	require.Contains(t, wBlank.Body.String(), `"code":400`)

	// 4. 连续两次携带相同合法 Idempotency-Key 均必须透传至 Stage 3 处理器，不得被全局 IdempotentMiddleware 拦截为 409。
	for i := 0; i < 2; i++ {
		wValid := httptest.NewRecorder()
		server.ServeHTTP(wValid, newReq([2]string{"Idempotency-Key", "dup-valid-key"}))
		require.Equal(t, http.StatusOK, wValid.Code, "第 %d 次相同 Idempotency-Key 请求不应被 409 拦截", i+1)
		require.Contains(t, wValid.Body.String(), `"code":200`)
	}
	require.Equal(t, []string{"poison-token-x", "dup-valid-key", "dup-valid-key"}, seenKeys)
}

func BenchmarkLookupRoute(b *testing.B) {
	rt := NewContractRuntime(&svc.ServiceContext{})
	staticRoute := contract.HTTPRouteSpec{
		FullMethod: "/bench.v1.Svc/Get",
		HTTPMethod: http.MethodGet,
		Path:       "/blade-bench/item",
		Binding:    contract.HTTPBindingSpec{NoStore: true},
	}
	paramRoute := contract.HTTPRouteSpec{
		FullMethod: "/bench.v1.Svc/Detail",
		HTTPMethod: http.MethodGet,
		Path:       "/blade-bench/items/:id",
	}
	rt.registerRoute(staticRoute)
	rt.registerRoute(paramRoute)

	reqUncached := httptest.NewRequest(http.MethodGet, "/blade-bench/items/123", nil)
	var cachedReq *http.Request
	rt.GovernanceMiddleware()(func(_ http.ResponseWriter, r *http.Request) {
		cachedReq = r
	})(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/blade-bench/items/123", nil))

	b.Run("uncached_param", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = rt.LookupRoute(reqUncached)
		}
	})
	b.Run("governance_cached", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, _ = rt.LookupRoute(cachedReq)
		}
	})
}
