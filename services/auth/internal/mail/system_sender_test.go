package mail

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	mailv1 "github.com/go-blade/api/proto/mail/v1"
	"github.com/go-blade/pkg/contract"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/jwt"
	pkgmail "github.com/go-blade/pkg/mail"
	pkgrpc "github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	pkgtrace "github.com/go-blade/pkg/trace"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type recordedSendCall struct {
	req        *mailv1.SendMailRequest
	tenantID   string
	locale     string
	hasClaims  bool
	outgoingMD metadata.MD
	requestID  string
	traceID    string
	hasBudget  bool
}

type recordedStatusCall struct {
	req        *mailv1.GetRuntimeStatusRequest
	tenantID   string
	hasClaims  bool
	outgoingMD metadata.MD
	hasBudget  bool
}

type stubMailClient struct {
	mailv1.MailServiceClient
	mu          sync.Mutex
	sendCalls   []recordedSendCall
	statusCalls []recordedStatusCall
	sendResp    *mailv1.SendMailResponse
	sendErr     error
	statusResp  *mailv1.GetRuntimeStatusResponse
	statusErr   error
	sendHook    func(ctx context.Context, in *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error)
	statusHook  func(ctx context.Context, in *mailv1.GetRuntimeStatusRequest) (*mailv1.GetRuntimeStatusResponse, error)
}

func (c *stubMailClient) SendMail(ctx context.Context, in *mailv1.SendMailRequest, _ ...grpc.CallOption) (*mailv1.SendMailResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	reqID, _ := ctx.Value(pkgrpc.MetadataRequestID).(string)
	_, hasDeadline := ctx.Deadline()
	c.mu.Lock()
	c.sendCalls = append(c.sendCalls, recordedSendCall{
		req:        in,
		tenantID:   tenant.FromTenant(ctx),
		locale:     i18n.FromLocale(ctx),
		hasClaims:  jwt.FromClaims(ctx) != nil,
		outgoingMD: md.Copy(),
		requestID:  reqID,
		traceID:    pkgtrace.TraceIDFromContext(ctx),
		hasBudget:  hasDeadline,
	})
	hook := c.sendHook
	resp, err := c.sendResp, c.sendErr
	c.mu.Unlock()
	if hook != nil {
		return hook(ctx, in)
	}
	if err != nil {
		return nil, err
	}
	if resp != nil {
		return resp, nil
	}
	return &mailv1.SendMailResponse{Accepted: true, Provider: pkgmail.ProviderSMTP}, nil
}

func (c *stubMailClient) GetRuntimeStatus(ctx context.Context, in *mailv1.GetRuntimeStatusRequest, _ ...grpc.CallOption) (*mailv1.GetRuntimeStatusResponse, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	_, hasDeadline := ctx.Deadline()
	c.mu.Lock()
	c.statusCalls = append(c.statusCalls, recordedStatusCall{
		req:        in,
		tenantID:   tenant.FromTenant(ctx),
		hasClaims:  jwt.FromClaims(ctx) != nil,
		outgoingMD: md.Copy(),
		hasBudget:  hasDeadline,
	})
	hook := c.statusHook
	resp, err := c.statusResp, c.statusErr
	c.mu.Unlock()
	if hook != nil {
		return hook(ctx, in)
	}
	if err != nil {
		return nil, err
	}
	if resp != nil {
		return resp, nil
	}
	return &mailv1.GetRuntimeStatusResponse{Available: true, EffectiveSource: pkgmail.SourceCustom}, nil
}

// TestSystemSenderSceneMappingsAndPayload 验证全部 4 类认证场景映射、变量白名单、ephemeral=true 及用户态上下文剥离。
func TestSystemSenderSceneMappingsAndPayload(t *testing.T) {
	cases := []struct {
		name      string
		purpose   string
		useSend   bool
		locale    string
		wantScene string
		wantLoc   string
	}{
		{name: "default-send", useSend: true, locale: "", wantScene: pkgmail.SceneAuthLoginCode, wantLoc: pkgmail.LocaleZHCN},
		{name: "empty-purpose", purpose: PurposeVerification, locale: "zh-CN", wantScene: pkgmail.SceneAuthLoginCode, wantLoc: pkgmail.LocaleZHCN},
		{name: "login", purpose: PurposeLogin, locale: "en-US", wantScene: pkgmail.SceneAuthLoginCode, wantLoc: pkgmail.LocaleENUS},
		{name: "register", purpose: PurposeRegister, locale: "en", wantScene: pkgmail.SceneAuthRegisterCode, wantLoc: pkgmail.LocaleENUS},
		{name: "bind", purpose: PurposeBindEmail, locale: "zh", wantScene: pkgmail.SceneAuthBindEmailCode, wantLoc: pkgmail.LocaleZHCN},
		{name: "enroll-alias", purpose: "enroll", locale: "en-US", wantScene: pkgmail.SceneAuthBindEmailCode, wantLoc: pkgmail.LocaleENUS},
		{name: "bind-source-alias", purpose: "bind_source", locale: "zh-CN", wantScene: pkgmail.SceneAuthBindEmailCode, wantLoc: pkgmail.LocaleZHCN},
		{name: "bind-target-alias", purpose: "bind_target", locale: "en-US", wantScene: pkgmail.SceneAuthBindEmailCode, wantLoc: pkgmail.LocaleENUS},
		{name: "reset-password", purpose: PurposePasswordReset, locale: "en-US", wantScene: pkgmail.SceneAuthResetPasswordCode, wantLoc: pkgmail.LocaleENUS},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &stubMailClient{}
			sender := NewSystemSender(client)

			ctx := tenant.WithTenant(t.Context(), "100001")
			if tc.locale != "" {
				ctx = i18n.WithLocale(ctx, tc.locale)
			}
			// 刻意注入用户 Claims 与出站用户头，验证 SystemSender 强制剥离用户身份。
			ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 42, Account: "alice"})
			ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(
				pkgrpc.MetadataUserID, "42",
				pkgrpc.MetadataAuthorization, "Bearer forged-user-jwt",
			))
			ctx = context.WithValue(ctx, pkgrpc.MetadataRequestID, "req-mail-001")
			ctx = pkgtrace.WithTraceID(ctx, "trace-mail-001")

			var err error
			if tc.useSend {
				err = sender.Send(ctx, "alice@example.test", "482916")
			} else {
				err = sender.SendWithPurpose(ctx, "alice@example.test", "482916", tc.purpose)
			}
			require.NoError(t, err)
			require.Len(t, client.sendCalls, 1)

			call := client.sendCalls[0]
			require.Equal(t, "100001", call.tenantID)
			require.Equal(t, tc.wantLoc, call.locale)
			require.False(t, call.hasClaims, "MACHINE RPC 严禁透传用户 Claims")
			require.False(t, pkgrpc.HasUserIdentityMetadata(call.outgoingMD), "MACHINE RPC 严禁透传用户身份 Metadata")
			require.Empty(t, call.outgoingMD.Get(pkgrpc.MetadataAuthorization), "MACHINE RPC 严禁透传既有 Authorization 头")
			require.Equal(t, "req-mail-001", call.requestID)
			require.Equal(t, "trace-mail-001", call.traceID)
			require.True(t, call.hasBudget)

			req := call.req
			require.Equal(t, "100001", req.GetTenantId())
			require.Equal(t, tc.wantScene, req.GetSceneCode())
			require.Equal(t, tc.wantLoc, req.GetLocale())
			require.Equal(t, "alice@example.test", req.GetTo())
			require.True(t, req.GetEphemeral(), "验证码发信必须强制 ephemeral=true")
			require.Equal(t, map[string]string{
				"code":           "482916",
				"expiresMinutes": "5",
				"email":          "alice@example.test",
			}, req.GetVariables())

			// 校验传递的变量全部符合 pkg/mail 场景白名单且覆盖所有必选变量。
			scene, ok := pkgmail.LookupScene(tc.wantScene)
			require.True(t, ok)
			allowed := make(map[string]bool, len(scene.Variables))
			for _, v := range scene.Variables {
				allowed[v.Name] = true
				if v.Required {
					require.NotEmpty(t, req.GetVariables()[v.Name], "缺少场景必选变量 %s", v.Name)
				}
			}
			for key := range req.GetVariables() {
				require.True(t, allowed[key], "变量 %s 不在场景 %s 白名单内", key, tc.wantScene)
			}
		})
	}
}

// TestSystemSenderValidationAndErrors 验证非法参数、未知场景、未受理响应与上游错误均 Fail-Closed。
func TestSystemSenderValidationAndErrors(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		var nilSender *SystemSender
		require.Error(t, nilSender.Send(t.Context(), "alice@example.test", "123456"))
		require.Error(t, NewSystemSender(nil).SendWithPurpose(t.Context(), "alice@example.test", "123456", PurposeLogin))
	})

	t.Run("invalid inputs rejected before rpc", func(t *testing.T) {
		client := &stubMailClient{}
		sender := NewSystemSender(client)
		ctx := tenant.WithTenant(t.Context(), "100001")

		require.Error(t, sender.SendWithPurpose(ctx, "not-an-email", "123456", PurposeLogin))
		require.Error(t, sender.SendWithPurpose(ctx, "alice@example.test\r\nBcc:evil@example.test", "123456", PurposeLogin))
		require.Error(t, sender.SendWithPurpose(ctx, "Alice <alice@example.test>", "123456", PurposeLogin))
		require.Error(t, sender.SendWithPurpose(ctx, "alice@example.test", "12345", PurposeLogin))
		require.Error(t, sender.SendWithPurpose(ctx, "alice@example.test", "abcdef", PurposeLogin))
		require.Error(t, sender.SendWithPurpose(ctx, "alice@example.test", "123456", "unknown_purpose"))
		require.Error(t, sender.SendWithPurpose(tenant.WithTenant(t.Context(), "bad:tenant"), "alice@example.test", "123456", PurposeLogin))
		require.Empty(t, client.sendCalls, "本地参数校验失败不应发起 RPC 调用")
	})

	t.Run("rpc error fails closed", func(t *testing.T) {
		client := &stubMailClient{sendErr: status.Error(codes.FailedPrecondition, "channel disabled")}
		sender := NewSystemSender(client)
		err := sender.SendWithPurpose(tenant.WithTenant(t.Context(), "100001"), "alice@example.test", "123456", PurposeLogin)
		require.Error(t, err)
		require.ErrorContains(t, err, "FailedPrecondition")
	})

	t.Run("unaccepted response fails closed", func(t *testing.T) {
		client := &stubMailClient{sendResp: &mailv1.SendMailResponse{Accepted: false}}
		sender := NewSystemSender(client)
		err := sender.SendWithPurpose(tenant.WithTenant(t.Context(), "100001"), "alice@example.test", "123456", PurposeRegister)
		require.Error(t, err)
		require.ErrorContains(t, err, "未受理")
	})
}

// TestCheckRuntimeStatus 验证动态就绪探测、用户态剥离与异常 Fail-Closed。
func TestCheckRuntimeStatus(t *testing.T) {
	t.Run("available with stripped user context", func(t *testing.T) {
		client := &stubMailClient{
			statusResp: &mailv1.GetRuntimeStatusResponse{
				Available:       true,
				ChannelMode:     pkgmail.ChannelModeCustom,
				EffectiveSource: pkgmail.SourceCustom,
				Provider:        pkgmail.ProviderResendAPI,
			},
		}
		ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "200002"), &jwt.BladeClaims{TenantID: "200002", UserID: 7})
		ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(pkgrpc.MetadataUserID, "7"))

		ok, err := NewSystemSender(client).RuntimeAvailable(ctx)
		require.NoError(t, err)
		require.True(t, ok)
		require.Len(t, client.statusCalls, 1)
		require.Equal(t, "200002", client.statusCalls[0].req.GetTenantId())
		require.Equal(t, "200002", client.statusCalls[0].tenantID)
		require.False(t, client.statusCalls[0].hasClaims)
		require.False(t, pkgrpc.HasUserIdentityMetadata(client.statusCalls[0].outgoingMD))
		require.True(t, client.statusCalls[0].hasBudget)
	})

	t.Run("unavailable channel", func(t *testing.T) {
		client := &stubMailClient{
			statusResp: &mailv1.GetRuntimeStatusResponse{Available: false, EffectiveSource: pkgmail.SourceUnconfigured},
		}
		ok, err := CheckRuntimeStatus(tenant.WithTenant(t.Context(), "000000"), client)
		require.NoError(t, err)
		require.False(t, ok)
	})

	t.Run("rpc error fails closed", func(t *testing.T) {
		client := &stubMailClient{statusErr: errors.New("connection refused")}
		ok, err := CheckRuntimeStatus(tenant.WithTenant(t.Context(), "000000"), client)
		require.Error(t, err)
		require.False(t, ok)
	})

	t.Run("nil client and invalid tenant", func(t *testing.T) {
		ok, err := CheckRuntimeStatus(t.Context(), nil)
		require.Error(t, err)
		require.False(t, ok)

		client := &stubMailClient{}
		ok, err = CheckRuntimeStatus(tenant.WithTenant(t.Context(), "bad:tenant"), client)
		require.Error(t, err)
		require.False(t, ok)
		require.Empty(t, client.statusCalls)
	})
}

type testMailContractServer struct {
	mailv1.UnimplementedMailServiceServer
	mu            sync.Mutex
	sendAttempts  atomic.Int32
	probeAttempts atomic.Int32
	failFirstSend bool
	failFirstProb bool
	lastCaller    string
	lastTenant    string
	lastLocale    string
	lastReqID     string
	lastSendReq   *mailv1.SendMailRequest
	sawUserMD     bool
	sawClaims     bool
}

func (s *testMailContractServer) SendMail(ctx context.Context, req *mailv1.SendMailRequest) (*mailv1.SendMailResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.mu.Lock()
	s.lastCaller = pkgrpc.MachineCaller(ctx)
	s.lastTenant = tenant.FromTenant(ctx)
	s.lastLocale = i18n.FromLocale(ctx)
	if vals := md.Get(pkgrpc.MetadataRequestID); len(vals) > 0 {
		s.lastReqID = vals[0]
	}
	s.lastSendReq = req
	s.sawUserMD = pkgrpc.HasUserIdentityMetadata(md)
	s.sawClaims = jwt.FromClaims(ctx) != nil
	failFirst := s.failFirstSend
	s.mu.Unlock()

	if s.sendAttempts.Add(1) == 1 && failFirst {
		return nil, status.Error(codes.Unavailable, "transient upstream outage")
	}
	return &mailv1.SendMailResponse{Accepted: true, Provider: pkgmail.ProviderSMTP}, nil
}

func (s *testMailContractServer) GetRuntimeStatus(ctx context.Context, req *mailv1.GetRuntimeStatusRequest) (*mailv1.GetRuntimeStatusResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.mu.Lock()
	s.lastCaller = pkgrpc.MachineCaller(ctx)
	s.lastTenant = tenant.FromTenant(ctx)
	s.sawUserMD = pkgrpc.HasUserIdentityMetadata(md)
	s.sawClaims = jwt.FromClaims(ctx) != nil
	failFirst := s.failFirstProb
	s.mu.Unlock()

	if s.probeAttempts.Add(1) == 1 && failFirst {
		return nil, status.Error(codes.Unavailable, "transient probe outage")
	}
	return &mailv1.GetRuntimeStatusResponse{
		Available:       true,
		ChannelMode:     pkgmail.ChannelModeInheritPlatform,
		EffectiveSource: pkgmail.SourceInheritPlatform,
		Provider:        pkgmail.ProviderResendAPI,
	}, nil
}

// TestSystemSenderWithRealGRPCContractAuth 验证真实 gRPC 链路上机器 JWT（blade.rpc.system.mail-dispatch）、
// 契约鉴权拦截器（MACHINE + callers:["auth"]）、用户上下文剥离及 SendMail 禁重试 / GetRuntimeStatus 可重试契约。
func TestSystemSenderWithRealGRPCContractAuth(t *testing.T) {
	reg, err := contract.Load(mailv1.File_api_proto_mail_v1_mail_proto)
	require.NoError(t, err)
	compiled, err := reg.CompileRPCPolicies(nil)
	require.NoError(t, err)
	rules := rpctest.TestMachineRulesFromContract(compiled)
	issuer := rpctest.NewTestMachineIssuer(t, "auth", "system")

	contractAuth, err := pkgrpc.NewContractAuthInterceptor(pkgrpc.ContractAuthOptions{
		Registry: reg,
		Services: []string{mailv1.MailService_ServiceDesc.ServiceName},
	})
	require.NoError(t, err)

	srvImpl := &testMailContractServer{failFirstProb: true}
	grpcServer := grpc.NewServer(grpc.ChainUnaryInterceptor(
		issuer.ServerInterceptor(t, "system", rules),
		pkgrpc.ServerUnaryInterceptor(),
		contractAuth,
	))
	mailv1.RegisterMailServiceServer(grpcServer, srvImpl)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(
			pkgrpc.ClientUnaryInterceptor(),
			pkgrpc.ClientResilienceInterceptor(pkgrpc.ClientConfig{
				MaxRetries:     2,
				DisableBreaker: true,
			}),
			issuer.ClientInterceptor(t, "auth", "system", rules),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	client := mailv1.NewMailServiceClient(conn)
	sender := NewSystemSender(client)

	// 构造带有用户身份和既有出站用户头的上下文（模拟已登录改绑邮箱请求）。
	userCtx := tenant.WithTenant(t.Context(), "100001")
	userCtx = i18n.WithLocale(userCtx, i18n.LocaleEN)
	userCtx = jwt.WithClaims(userCtx, &jwt.BladeClaims{TenantID: "100001", UserID: 88, Account: "alice"})
	userCtx = metadata.NewOutgoingContext(userCtx, metadata.Pairs(
		pkgrpc.MetadataUserID, "88",
		pkgrpc.MetadataAuthorization, "Bearer leaked-user-token",
	))
	userCtx = context.WithValue(userCtx, pkgrpc.MetadataRequestID, "req-e2e-99")

	// 1. GetRuntimeStatus 允许瞬态重试，首次 Unavailable 后第 2 次成功通过 MACHINE 鉴权。
	ok, err := CheckRuntimeStatus(userCtx, client)
	require.NoError(t, err)
	require.True(t, ok)
	require.EqualValues(t, 2, srvImpl.probeAttempts.Load(), "GetRuntimeStatus 应支持瞬态重试")
	require.Equal(t, "auth", srvImpl.lastCaller)
	require.Equal(t, "100001", srvImpl.lastTenant)
	require.False(t, srvImpl.sawUserMD)
	require.False(t, srvImpl.sawClaims)

	// 2. SendMail 通过 MACHINE 鉴权并完整透传租户、语言、请求 ID 与 ephemeral=true。
	err = sender.SendWithPurpose(userCtx, "bind@example.test", "654321", PurposeBindEmail)
	require.NoError(t, err)
	require.Equal(t, "auth", srvImpl.lastCaller)
	require.Equal(t, "100001", srvImpl.lastTenant)
	require.Equal(t, pkgmail.LocaleENUS, srvImpl.lastLocale)
	require.Equal(t, "req-e2e-99", srvImpl.lastReqID)
	require.False(t, srvImpl.sawUserMD)
	require.False(t, srvImpl.sawClaims)
	require.Equal(t, pkgmail.SceneAuthBindEmailCode, srvImpl.lastSendReq.GetSceneCode())
	require.True(t, srvImpl.lastSendReq.GetEphemeral())

	// 3. SendMail 遇瞬态 Unavailable 不得自动重试，防止重复发信。
	srvImpl.mu.Lock()
	srvImpl.failFirstSend = true
	srvImpl.mu.Unlock()
	srvImpl.sendAttempts.Store(0)

	err = sender.SendWithPurpose(userCtx, "bind@example.test", "654321", PurposeBindEmail)
	require.Error(t, err)
	require.EqualValues(t, 1, srvImpl.sendAttempts.Load(), "SendMail 必须禁用自动重试")
}
