// Package rpc 验证单通道 Nacos 安全装配、环境分级 TLS 策略与进程内 RSA JWK 测试夹具。
package rpc

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
)

// TestConfigureNacosSecurity 验证严格环境（prod/test/空）TLS 强校验与内存装配行为。
func TestConfigureNacosSecurity(t *testing.T) {
	previousTransport := processTransport.Load()
	previousMachine := processMachine.Load()
	t.Cleanup(func() {
		processTransport.Store(previousTransport)
		processMachine.Store(previousMachine)
	})
	ca, cert, key := transportFixtureBytes(t, "service-system", false)
	settings, err := json.Marshal(map[string]any{
		"CA":     string(ca),
		"Issuer": "https://issuer.test/",
		"Policies": []machineRule{{
			Target: "system", Methods: []string{"/system.v1.SystemService/GetUser"},
			Scope: "blade.rpc.system.identity", Callers: []string{"gateway"}, Identity: "user",
		}},
		"Clients": map[string]string{"gateway": "gateway-machine"},
	})
	require.NoError(t, err)
	systemCred, err := json.Marshal(map[string]string{"Certificate": string(cert), "PrivateKey": string(key)})
	require.NoError(t, err)

	// prod 严格模式装配接收端与调用端
	require.NoError(t, ConfigureNacosSecurity(config.ProfileProd, "system", true, settings, systemCred))
	require.NotNil(t, processTransport.Load().server)
	require.Nil(t, processMachine.Load().token)

	// SAN 与服务名不匹配必须拒绝
	require.Error(t, ConfigureNacosSecurity(config.ProfileProd, "desk", true, settings, systemCred))
	// 发起调用的服务缺少 ClientSecret 必须拒绝，且不得覆盖既有进程状态
	require.ErrorContains(t, ConfigureNacosSecurity(config.ProfileProd, "gateway", false, settings, []byte("{}")), "缺少 OAuth2")
	require.Equal(t, "system", processMachine.Load().service)

	// 正常装配调用端
	require.NoError(t, ConfigureNacosSecurity(config.ProfileProd, "gateway", false, settings, []byte(`{"ClientSecret":"fixture"}`)))
	require.Nil(t, processTransport.Load().server)
	require.Equal(t, "gateway-machine", processMachine.Load().token.ClientID())

	// ValidateNacosSecurity 校验通过且不修改进程状态
	require.NoError(t, ValidateNacosSecurity(config.ProfileTest, "system", true, settings, systemCred))
	require.Equal(t, "gateway", processMachine.Load().service)
}

// TestConfigureNacosSecurity_GradedTLSMatrix 验证 prod/test/空/dev 下的分级 TLS 与明文主机边界矩阵。
func TestConfigureNacosSecurity_GradedTLSMatrix(t *testing.T) {
	previousTransport := processTransport.Load()
	previousMachine := processMachine.Load()
	t.Cleanup(func() {
		processTransport.Store(previousTransport)
		processMachine.Store(previousMachine)
	})
	ca, cert, key := transportFixtureBytes(t, "service-system", false)
	policies := []machineRule{{
		Target: "system", Methods: []string{"/system.v1.SystemService/GetUser"},
		Scope: "blade.rpc.system.identity", Callers: []string{"gateway"}, Identity: "user",
	}}
	clients := map[string]string{"gateway": "blade-rpc-gateway"}
	marshalShared := func(caPEM, issuer string) []byte {
		b, err := json.Marshal(map[string]any{
			"CA": caPEM, "Issuer": issuer, "Policies": policies, "Clients": clients,
		})
		require.NoError(t, err)
		return b
	}
	systemCertCred, err := json.Marshal(map[string]string{"Certificate": string(cert), "PrivateKey": string(key)})
	require.NoError(t, err)

	// 1. prod / test / 空 Profile：无证书或 http:// Issuer 一律启动失败
	for _, profile := range []string{"", config.ProfileTest, config.ProfileProd} {
		require.Error(t, ValidateNacosSecurity(profile, "system", true, marshalShared("", "https://hydra.internal/"), []byte("{}")),
			"profile=%q 无 CA 应失败", profile)
		require.Error(t, ValidateNacosSecurity(profile, "system", true, marshalShared(string(ca), "http://127.0.0.1:4444/"), systemCertCred),
			"profile=%q http:// Issuer 应失败", profile)
		require.Error(t, ValidateNacosSecurity(profile, "gateway", false, marshalShared("", "http://127.0.0.1:4444/"), []byte(`{"ClientSecret":"sec"}`)),
			"profile=%q 调用端无 CA 应失败", profile)
	}
	// 非法 Profile 或非法逻辑服务名一律失败（含 dev 免证书模式）
	require.Error(t, ValidateNacosSecurity("staging", "system", true, marshalShared(string(ca), "https://hydra.internal/"), systemCertCred))
	for _, badSvc := range []string{"", "system-api", "../system", "System"} {
		require.Error(t, ValidateNacosSecurity(config.ProfileDev, badSvc, false, marshalShared("", "http://127.0.0.1:4444/"), []byte("{}")),
			"非法逻辑服务名 %q 在 dev 明文模式应被拒绝", badSvc)
	}

	// 2. dev Profile：无证书 + 回环/私有内网 http:// Issuer 可正常装配并启用机器 JWT
	for _, devIssuer := range []string{
		"http://127.0.0.1:4444/",
		"http://localhost:4444/",
		"http://[::1]:4444/",
		"http://10.0.0.8:4444/",
		"http://172.16.0.9:4444/",
		"http://192.168.10.2:4444/",
		"http://[fd00::1]:4444/",
	} {
		shared := marshalShared("", devIssuer)
		require.NoError(t, ValidateNacosSecurity(config.ProfileDev, "system", true, shared, []byte("{}")), "issuer=%s", devIssuer)
		require.NoError(t, ValidateNacosSecurity(config.ProfileDev, "gateway", false, shared, []byte(`{"ClientSecret":"dev-secret"}`)), "issuer=%s", devIssuer)
	}

	// 3. dev Profile：主动提供完整证书与 https:// Issuer 也可正常启用 TLS
	require.NoError(t, ValidateNacosSecurity(config.ProfileDev, "system", true, marshalShared(string(ca), "https://hydra.internal/"), systemCertCred))
	// dev 下提供 CA 但接收端漏配证书仍应失败，不静默退化
	require.Error(t, ValidateNacosSecurity(config.ProfileDev, "system", true, marshalShared(string(ca), "https://hydra.internal/"), []byte("{}")))

	// 4. dev Profile：公网 IP 或非根路径/带 query 的 http:// Issuer 必须拒绝
	for _, badIssuer := range []string{
		"http://8.8.8.8:4444/",
		"http://1.1.1.1/",
		"http://169.254.169.254/",
		"http://127.0.0.1:4444/oauth",
		"http://127.0.0.1:4444/?a=1",
		"http://user:pass@127.0.0.1:4444/",
	} {
		require.Error(t, ValidateNacosSecurity(config.ProfileDev, "gateway", false, marshalShared("", badIssuer), []byte(`{"ClientSecret":"dev-secret"}`)),
			"badIssuer=%s 应被拒绝", badIssuer)
	}
}

// TestDevPlaintextDialUpstream_PrivateOnlyAndJWT 验证 dev 免 TLS 下出站连接强制校验私有目标并自动携带机器 JWT。
func TestDevPlaintextDialUpstream_PrivateOnlyAndJWT(t *testing.T) {
	rules := []TestMachineRule{{
		Target: "system", Methods: []string{"/system.v1.SystemService/GetUser"},
		Scope: "blade.rpc.system.identity", Callers: []string{"gateway"}, Identity: "user",
	}}
	issuer := InstallTestMachineSecurity(t, "gateway", false, rules, "gateway", "system")

	// dev 明文模式仍拒绝非 nacos:///service-* 目标
	_, err := DialUpstream(ClientConfig{Target: "8.8.8.8:9001"})
	require.Error(t, err)

	// 验证对公网 IP 的解析结果在建连阶段直接被 dev 私有网段拨号器拒绝
	pubResolver := manual.NewBuilderWithScheme("nacos")
	pubResolver.InitialState(addressState("8.8.8.8:9001"))
	pubConn, err := DialWithConfig(
		ClientConfig{Target: "nacos:///service-system", Timeout: 500, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithResolvers(pubResolver),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return config.NewDevPrivateDialContext(&net.Dialer{Timeout: 200 * time.Millisecond})(ctx, "tcp", addr)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pubConn.Close() })
	err = checkRPCHealth(t.Context(), pubConn)
	require.Error(t, err)
	require.Equal(t, codes.Unavailable, status.Code(err))

	// 验证 dev 免 TLS 下可通过本地内存 RSA JWK 夹具完成完整机器 JWT 签发、验签、租户及委托身份校验
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			issuer.ServerInterceptor(t, "system", rules),
			ServerUnaryInterceptor(),
		),
	)
	healthv1.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	// 1. 合法用户委托请求通过真实 JWT 验签与授权
	sec := issuer.buildScopedSecurity(t, "system", rules, false)
	validTok := issuer.SignToken(t, "gateway", "service-system", jwt.RPCMachineScope, "blade.rpc.system.identity", jwt.RPCTenantScope("000000"))
	md := metadata.Pairs(authorizationMD, "Bearer "+validTok, MetadataTenantID, "000000", MetadataUserID, "42")
	ctx, err := sec.authorize(metadata.NewIncomingContext(t.Context(), md), "/system.v1.SystemService/GetUser")
	require.NoError(t, err)
	require.Equal(t, "gateway", MachineCaller(ctx))

	// 2. 缺少用户委托头拒绝（identity=user）
	noUserMD := metadata.Pairs(authorizationMD, "Bearer "+validTok, MetadataTenantID, "000000")
	_, err = sec.authorize(metadata.NewIncomingContext(t.Context(), noUserMD), "/system.v1.SystemService/GetUser")
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 租户不匹配拒绝
	wrongTenantMD := metadata.Pairs(authorizationMD, "Bearer "+validTok, MetadataTenantID, "999999", MetadataUserID, "42")
	_, err = sec.authorize(metadata.NewIncomingContext(t.Context(), wrongTenantMD), "/system.v1.SystemService/GetUser")
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 错误受众拒绝
	wrongAudTok := issuer.SignToken(t, "gateway", "service-auth", jwt.RPCMachineScope, "blade.rpc.system.identity", jwt.RPCTenantScope("000000"))
	wrongAudMD := metadata.Pairs(authorizationMD, "Bearer "+wrongAudTok, MetadataTenantID, "000000", MetadataUserID, "42")
	_, err = sec.authorize(metadata.NewIncomingContext(t.Context(), wrongAudMD), "/system.v1.SystemService/GetUser")
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 5. ClientInterceptor 自动从夹具 /oauth2/token 拉取真实 JWT 并透传至 ServerInterceptor
	clientInt := issuer.ClientInterceptor(t, "gateway", "system", rules)
	var capturedCaller string
	callCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "000000"), &jwt.BladeClaims{TenantID: "000000", UserID: 42})
	err = ClientUnaryInterceptor()(callCtx, "/system.v1.SystemService/GetUser", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return clientInt(ctx, method, req, reply, cc,
				func(outCtx context.Context, m string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
					outMD, _ := metadata.FromOutgoingContext(outCtx)
					inCtx, authErr := sec.authorize(metadata.NewIncomingContext(t.Context(), outMD), m)
					if authErr != nil {
						return authErr
					}
					capturedCaller = MachineCaller(inCtx)
					return nil
				}, opts...)
		})
	require.NoError(t, err)
	require.Equal(t, "gateway", capturedCaller)
}
