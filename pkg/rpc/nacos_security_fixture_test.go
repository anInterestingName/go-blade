// Package rpc_test 验证 dev 免 TLS 下内存 RSA JWK 夹具、私有网段拨号边界与 JWT 签发验签闭环。
package rpc_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/go-blade/pkg/config"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
)

// TestDevPlaintextDialUpstream_PrivateOnlyAndJWT 验证 dev 免 TLS 下出站连接强制校验私有目标并自动携带机器 JWT。
func TestDevPlaintextDialUpstream_PrivateOnlyAndJWT(t *testing.T) {
	rules := []rpctest.TestMachineRule{{
		Target: "system", Methods: []string{"/system.v1.SystemService/GetUser"},
		Scope: "blade.rpc.system.identity", Callers: []string{"gateway"}, Identity: "user",
	}}
	issuer := rpctest.InstallTestMachineSecurity(t, "gateway", false, rules, "gateway", "system")

	// dev 明文模式仍拒绝非 nacos:///service-* 目标
	_, err := rpc.DialUpstream(rpc.ClientConfig{Target: "8.8.8.8:9001"})
	require.Error(t, err)

	// 验证对公网 IP 的解析结果在建连阶段直接被 dev 私有网段拨号器拒绝
	pubResolver := manual.NewBuilderWithScheme("nacos")
	pubResolver.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: "8.8.8.8:9001"}}})
	pubConn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: "nacos:///service-system", Timeout: 500, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithResolvers(pubResolver),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return config.NewDevPrivateDialContext(&net.Dialer{Timeout: 200 * time.Millisecond})(ctx, "tcp", addr)
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pubConn.Close() })
	healthCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err = healthv1.NewHealthClient(pubConn).Check(healthCtx, &healthv1.HealthCheckRequest{})
	require.Error(t, err)
	require.Equal(t, codes.Unavailable, status.Code(err))

	// 验证 dev 免 TLS 下可通过本地内存 RSA JWK 夹具完成完整机器 JWT 签发、验签、租户及委托身份校验
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			issuer.ServerInterceptor(t, "system", rules),
			rpc.ServerUnaryInterceptor(),
		),
	)
	healthv1.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	// 1. 合法用户委托请求通过真实 JWT 验签与授权
	sec := issuer.ScopedSecurity(t, "system", rules, false)
	validTok := issuer.SignToken(t, "gateway", "service-system", jwt.RPCMachineScope, "blade.rpc.system.identity", jwt.RPCTenantScope("000000"))
	md := metadata.Pairs(rpc.MetadataAuthorization, "Bearer "+validTok, rpc.MetadataTenantID, "000000", rpc.MetadataUserID, "42")
	ctx, err := sec.Authorize(metadata.NewIncomingContext(t.Context(), md), "/system.v1.SystemService/GetUser")
	require.NoError(t, err)
	require.Equal(t, "gateway", rpc.MachineCaller(ctx))

	// 2. 缺少用户委托头拒绝（identity=user）
	noUserMD := metadata.Pairs(rpc.MetadataAuthorization, "Bearer "+validTok, rpc.MetadataTenantID, "000000")
	_, err = sec.Authorize(metadata.NewIncomingContext(t.Context(), noUserMD), "/system.v1.SystemService/GetUser")
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 租户不匹配拒绝
	wrongTenantMD := metadata.Pairs(rpc.MetadataAuthorization, "Bearer "+validTok, rpc.MetadataTenantID, "999999", rpc.MetadataUserID, "42")
	_, err = sec.Authorize(metadata.NewIncomingContext(t.Context(), wrongTenantMD), "/system.v1.SystemService/GetUser")
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 错误受众拒绝
	wrongAudTok := issuer.SignToken(t, "gateway", "service-auth", jwt.RPCMachineScope, "blade.rpc.system.identity", jwt.RPCTenantScope("000000"))
	wrongAudMD := metadata.Pairs(rpc.MetadataAuthorization, "Bearer "+wrongAudTok, rpc.MetadataTenantID, "000000", rpc.MetadataUserID, "42")
	_, err = sec.Authorize(metadata.NewIncomingContext(t.Context(), wrongAudMD), "/system.v1.SystemService/GetUser")
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 5. ClientInterceptor 自动从夹具 /oauth2/token 拉取真实 JWT 并透传至 ServerInterceptor
	clientInt := issuer.ClientInterceptor(t, "gateway", "system", rules)
	var capturedCaller string
	callCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "000000"), &jwt.BladeClaims{TenantID: "000000", UserID: 42})
	err = rpc.ClientUnaryInterceptor()(callCtx, "/system.v1.SystemService/GetUser", nil, nil, nil,
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
			return clientInt(ctx, method, req, reply, cc,
				func(outCtx context.Context, m string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
					outMD, _ := metadata.FromOutgoingContext(outCtx)
					inCtx, authErr := sec.Authorize(metadata.NewIncomingContext(t.Context(), outMD), m)
					if authErr != nil {
						return authErr
					}
					capturedCaller = rpc.MachineCaller(inCtx)
					return nil
				}, opts...)
		})
	require.NoError(t, err)
	require.Equal(t, "gateway", capturedCaller)
}
