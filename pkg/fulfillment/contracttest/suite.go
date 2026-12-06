// Package contracttest 对交付方的公开 gRPC 接口执行通用履约验收。
package contracttest

import (
	"context"
	"net"
	"sync/atomic"
	"testing"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Fixture 提供隔离的业务数据、交付动作和外部副作用的观测方式。
type Fixture struct {
	// Start 每次创建新的服务实例，复用同一份持久业务数据。
	Start func(t *testing.T) v1.FulfillmentServiceServer
	// Tenant 和 OtherTenant 都已授权，但后者没有本次测试的数据。
	Tenant, OtherTenant string
	// Purchase 使用第一个可开通版本，Rejected 使用不同的履约 ID 且确定不能交付。
	Purchase, Rejected *v1.SubmitFulfillmentRequest
	// OtherBuyer 是同租户另一个买家的规范十进制 ID。
	OtherBuyer string
	// MakeUncertain 推进已受理任务至待核实，例如模拟外部响应丢失。
	MakeUncertain func(t *testing.T)
	// ConfirmDelivery 通过业务核实流程确认原任务已交付。
	ConfirmDelivery func(t *testing.T)
	// StopNewEntitlements 暂停两个已发布版本的新开通。
	StopNewEntitlements func(t *testing.T)
	// Effects 返回交付端观测到的业务副作用次数。
	Effects func() int
}

// Run 使用真实 gRPC 连接与内存 RSA JWK 机器令牌验证目录、鉴权和持久履约语义。
func Run(t *testing.T, f Fixture) {
	t.Helper()
	rules := []rpctest.TestMachineRule{{
		Target:   "vpn",
		Methods:  []string{"/fulfillment.v1.FulfillmentService/*"},
		Scope:    "blade.rpc.vpn.fulfillment",
		Callers:  []string{"commerce"},
		Identity: "machine",
	}}
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "other-service", "vpn")
	var loseResponse atomic.Bool
	start := func() (v1.FulfillmentServiceClient, func()) {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		srv := rpc.NewServer(grpc.ChainUnaryInterceptor(
			issuer.ServerInterceptor(t, "vpn", rules),
			func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				out, err := handler(ctx, req)
				if info.FullMethod == v1.FulfillmentService_SubmitFulfillment_FullMethodName && err == nil && loseResponse.Swap(false) {
					return nil, status.Error(codes.DeadlineExceeded, "测试注入：已受理但响应超时")
				}
				return out, err
			},
		))
		v1.RegisterFulfillmentServiceServer(srv, f.Start(t))
		t.Cleanup(srv.Stop)
		go func() { _ = srv.Serve(listener) }()
		conn, err := rpc.DialWithConfig(
			rpc.ClientConfig{Target: listener.Addr().String(), Timeout: 3000, DisableBreaker: true},
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return v1.NewFulfillmentServiceClient(conn), srv.Stop
	}
	callWithToken := func(tid, tok string) context.Context {
		ctx := tenant.WithTenant(t.Context(), tid)
		if tok != "" {
			return rpctest.WithMachineBearerToken(ctx, tok)
		}
		return ctx
	}
	client, stop := start()
	tenantTok := issuer.SignToken(t, "commerce", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope(f.Tenant))
	otherTenantTok := issuer.SignToken(t, "commerce", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope(f.OtherTenant))
	deniedTenantTok := issuer.SignToken(t, "commerce", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope("denied"))
	unauthorizedCallerTok := issuer.SignToken(t, "other-service", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope(f.Tenant))
	ctx := callWithToken(f.Tenant, tenantTok)
	other := callWithToken(f.OtherTenant, otherTenantTok)
	query := &v1.GetFulfillmentRequest{FulfillmentId: f.Purchase.GetFulfillmentId(), BuyerId: f.Purchase.GetBuyerId()}
	version := &v1.GetEntitlementVersionRequest{VersionId: f.Purchase.GetVersionId()}
	page := &v1.ListEntitlementVersionsRequest{Current: 1, Size: 1}
	methods := []func(context.Context) error{
		func(ctx context.Context) error { _, err := client.ListEntitlementVersions(ctx, page); return err },
		func(ctx context.Context) error { _, err := client.GetEntitlementVersion(ctx, version); return err },
		func(ctx context.Context) error { _, err := client.SubmitFulfillment(ctx, f.Purchase); return err },
		func(ctx context.Context) error { _, err := client.GetFulfillment(ctx, query); return err },
	}
	for _, method := range methods {
		require.Equal(t, codes.Unauthenticated, status.Code(method(callWithToken(f.Tenant, ""))))
		require.Equal(t, codes.PermissionDenied, status.Code(method(callWithToken(f.Tenant, unauthorizedCallerTok))))
		require.Equal(t, codes.PermissionDenied, status.Code(method(callWithToken("denied", deniedTenantTok))))
	}
	_, err := client.GetFulfillment(ctx, query)
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = client.GetEntitlementVersion(other, version)
	require.Equal(t, codes.NotFound, status.Code(err))

	first, err := client.ListEntitlementVersions(ctx, page)
	require.NoError(t, err)
	require.EqualValues(t, 2, first.GetTotal())
	require.EqualValues(t, 1, first.GetCurrent())
	require.EqualValues(t, 1, first.GetSize())
	require.Len(t, first.GetRecords(), 1)
	second, err := client.ListEntitlementVersions(ctx, &v1.ListEntitlementVersionsRequest{Current: 2, Size: 1})
	require.NoError(t, err)
	require.EqualValues(t, 2, second.GetTotal())
	require.EqualValues(t, 2, second.GetCurrent())
	require.EqualValues(t, 1, second.GetSize())
	require.Len(t, second.GetRecords(), 1)
	require.NotEqual(t, first.Records[0].GetVersionId(), second.Records[0].GetVersionId())
	again, err := client.ListEntitlementVersions(ctx, page)
	require.NoError(t, err)
	require.True(t, proto.Equal(first, again))
	for _, row := range []*v1.EntitlementVersion{first.Records[0], second.Records[0]} {
		detail, err := client.GetEntitlementVersion(ctx, &v1.GetEntitlementVersionRequest{VersionId: row.GetVersionId()})
		require.NoError(t, err)
		require.True(t, proto.Equal(row, detail))
	}
	require.Equal(t, f.Purchase.GetVersionId(), first.Records[0].GetVersionId())

	loseResponse.Store(true)
	_, err = client.SubmitFulfillment(ctx, f.Purchase, rpc.WithoutRetry())
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	result, err := client.GetFulfillment(ctx, query)
	require.NoError(t, err)
	require.Equal(t, query.GetFulfillmentId(), result.GetFulfillmentId())
	require.Equal(t, v1.FulfillmentStatus_FULFILLMENT_STATUS_PROCESSING, result.GetStatus())
	replay, err := client.SubmitFulfillment(ctx, f.Purchase)
	require.NoError(t, err)
	require.True(t, proto.Equal(result, replay))
	for _, change := range []func(*v1.SubmitFulfillmentRequest){
		func(req *v1.SubmitFulfillmentRequest) { req.OrderId = "999" },
		func(req *v1.SubmitFulfillmentRequest) { req.BuyerId = f.OtherBuyer },
		func(req *v1.SubmitFulfillmentRequest) { req.VersionId = second.Records[0].GetVersionId() },
		func(req *v1.SubmitFulfillmentRequest) { req.Quantity++ },
	} {
		diff := proto.Clone(f.Purchase).(*v1.SubmitFulfillmentRequest)
		change(diff)
		_, err = client.SubmitFulfillment(ctx, diff)
		require.Equal(t, codes.AlreadyExists, status.Code(err))
	}
	f.MakeUncertain(t)
	result, err = client.GetFulfillment(ctx, query)
	require.NoError(t, err)
	require.Equal(t, v1.FulfillmentStatus_FULFILLMENT_STATUS_UNCERTAIN, result.GetStatus())
	require.Empty(t, result.GetFailureCode())

	rejected, err := client.SubmitFulfillment(ctx, f.Rejected)
	require.NoError(t, err)
	require.Equal(t, v1.FulfillmentStatus_FULFILLMENT_STATUS_NOT_DELIVERED, rejected.GetStatus())
	require.Equal(t, f.Rejected.GetFulfillmentId(), rejected.GetFulfillmentId())
	require.NotEmpty(t, rejected.GetFailureCode())
	require.Empty(t, rejected.GetResourceId())

	stop()
	client, _ = start()
	read, err := client.GetFulfillment(ctx, query)
	require.NoError(t, err)
	require.True(t, proto.Equal(result, read))
	_, err = client.GetFulfillment(other, query)
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = client.GetFulfillment(ctx, &v1.GetFulfillmentRequest{FulfillmentId: query.FulfillmentId, BuyerId: f.OtherBuyer})
	require.Equal(t, codes.NotFound, status.Code(err))

	f.ConfirmDelivery(t)
	delivered, err := client.GetFulfillment(ctx, query)
	require.NoError(t, err)
	require.Equal(t, v1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED, delivered.GetStatus())
	require.Empty(t, delivered.GetFailureCode())

	f.StopNewEntitlements(t)
	empty, err := client.ListEntitlementVersions(ctx, page)
	require.NoError(t, err)
	require.Zero(t, empty.GetTotal())
	require.Empty(t, empty.GetRecords())
	_, err = client.GetEntitlementVersion(ctx, version)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	for _, terminal := range []struct {
		request *v1.SubmitFulfillmentRequest
		result  *v1.FulfillmentResult
	}{{f.Purchase, delivered}, {f.Rejected, rejected}} {
		replayed, err := client.SubmitFulfillment(ctx, terminal.request)
		require.NoError(t, err)
		require.True(t, proto.Equal(terminal.result, replayed))
		read, err := client.GetFulfillment(ctx, &v1.GetFulfillmentRequest{
			FulfillmentId: terminal.request.GetFulfillmentId(), BuyerId: terminal.request.GetBuyerId(),
		})
		require.NoError(t, err)
		require.True(t, proto.Equal(terminal.result, read))
	}
	require.Equal(t, 1, f.Effects())
}
