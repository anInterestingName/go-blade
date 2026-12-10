// Package fulfillment_test 验证共享客户端和服务端的 gRPC 契约与机器 JWT 鉴权边界。
package fulfillment_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var fulfillmentTestRules = []rpctest.TestMachineRule{{
	Target:   "vpn",
	Methods:  []string{"/fulfillment.v1.FulfillmentService/*"},
	Scope:    "blade.rpc.vpn.fulfillment",
	Callers:  []string{"commerce"},
	Identity: "machine",
}}

type testProvider struct {
	v1.UnimplementedFulfillmentServiceServer
	calls atomic.Int32
}

// SubmitFulfillment 检查身份和租户，并模拟可重试的传输错误。
func (p *testProvider) SubmitFulfillment(ctx context.Context, req *v1.SubmitFulfillmentRequest) (*v1.FulfillmentResult, error) {
	p.calls.Add(1)
	if jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != "shop" {
		return nil, status.Error(codes.PermissionDenied, "错误的身份")
	}
	if req.GetFulfillmentId() == "11" {
		return nil, status.Error(codes.Unavailable, "模拟临时故障")
	}
	if req.GetProductId() == "51" && req.GetPurchaseTerms().GetDirectRenewal().GetSubscriptionId() == "61" {
		return &v1.FulfillmentResult{FulfillmentId: req.GetFulfillmentId(), Status: fulfillment.Delivered,
			ResourceId: "61", RenewedExpiresAt: 86410}, nil
	}
	if up := req.GetPurchaseTerms().GetUpgrade(); up != nil {
		res := &v1.FulfillmentResult{
			FulfillmentId:            req.GetFulfillmentId(),
			Status:                   fulfillment.Delivered,
			ResourceId:               "71",
			ChangeType:               "upgrade",
			SupersededSubscriptionId: up.GetSourceSubscriptionId(),
			CancelState:              "none",
		}
		if req.GetFulfillmentId() == "901" {
			res.ChangeType = "downgrade"
		}
		return res, nil
	}
	if req.GetPurchaseTerms().GetDowngrade() != nil {
		return &v1.FulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fulfillment.Delivered,
			ResourceId:    "72",
			ChangeType:    "downgrade",
			CancelState:   "none",
		}, nil
	}
	return &v1.FulfillmentResult{FulfillmentId: req.GetFulfillmentId(), Status: fulfillment.Processing}, nil
}

// GetFulfillment 返回真实终态、未找到或不可信结果。
func (*testProvider) GetFulfillment(_ context.Context, req *v1.GetFulfillmentRequest) (*v1.FulfillmentResult, error) {
	out := &v1.FulfillmentResult{FulfillmentId: req.GetFulfillmentId(), Status: fulfillment.NotDelivered, FailureCode: "buyer_unavailable"}
	switch req.GetFulfillmentId() {
	case "11":
		return nil, status.Error(codes.NotFound, "未找到")
	case "12":
		out.FulfillmentId = "16"
	case "13":
		out.FailureCode = ""
	case "14":
		out.Status = v1.FulfillmentStatus(99)
	case "17":
		out.Reservation = &v1.Reservation{StartsAt: 10, ExpiresAt: 20}
	}
	return out, nil
}

// PreviewPurchase 模拟可信预览和错误的受信版本响应。
func (*testProvider) PreviewPurchase(ctx context.Context, req *v1.PreviewPurchaseRequest) (*v1.PurchasePreview, error) {
	if jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != "shop" {
		return nil, status.Error(codes.PermissionDenied, "错误的身份")
	}
	out := &v1.PurchasePreview{
		Terms:          &v1.PurchaseTerms{Action: "renew", Period: &v1.Reservation{StartsAt: 10, ExpiresAt: 86410}},
		CommittedUntil: 10, DurationDays: 1, Version: &v1.EntitlementVersion{VersionId: "v1", Title: "权益", MaxQuantity: 1},
	}
	if req.GetBuyerId() == "32" {
		out.CommittedUntil = 9
	}
	if req.GetProductId() == "51" {
		out.Terms = &v1.PurchaseTerms{Action: "renew", DirectRenewal: &v1.DirectRenewal{
			SubscriptionId: "61", PreviousExpiresAt: 10, ExpiresAt: 86410,
		}}
	}
	if req.GetProductId() == "52" {
		out.Version.Tier = 2
		out.TargetTier = 2
		out.CurrentTier = 1
		out.CurrentPlanName = "标准版"
		out.Terms = &v1.PurchaseTerms{
			Action: "upgrade",
			Upgrade: &v1.UpgradeTerms{
				SourceSubscriptionId: "61",
				SourceOrderId:        "20",
				SourceTier:           1,
				TargetTier:           2,
				SourceStartsAt:       10,
				SourceExpiresAt:      86410,
				SourceQuotaBytes:     1024,
				SourceUsedBytes:      256,
				PreviewedAt:          100,
			},
		}
	}
	if req.GetProductId() == "53" {
		out.Version.Tier = 1
		out.TargetTier = 1
		out.CurrentTier = 2
		out.CurrentPlanName = "专业版"
		out.CommittedUntil = 86410
		out.DurationDays = 1
		out.Terms = &v1.PurchaseTerms{
			Action: "downgrade",
			Downgrade: &v1.DowngradeTerms{
				SourceSubscriptionId: "62",
				SourceTier:           2,
				TargetTier:           1,
				StartsAt:             86410,
				ExpiresAt:            172810,
			},
		}
	}
	if req.GetProductId() == "54" {
		out.Terms = nil
		out.Reason = "pending_renewals_exist"
		out.PendingRenewalOrderIds = []string{"201", "202"}
		out.PendingDowngradeOrderId = "203"
		out.PendingDowngradeStartsAt = 86410
	}
	return out, nil
}

// PreviewPurchaseBatch 模拟批量购买预览及可核实/篡改响应场景。
func (p *testProvider) PreviewPurchaseBatch(ctx context.Context, req *v1.PreviewPurchaseBatchRequest) (*v1.PreviewPurchaseBatchResponse, error) {
	if jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != "shop" {
		return nil, status.Error(codes.PermissionDenied, "错误的身份")
	}
	results := make([]*v1.PreviewPurchaseBatchResult, 0, len(req.GetItems()))
	for _, item := range req.GetItems() {
		if item.GetProductId() == "55" {
			results = append(results, &v1.PreviewPurchaseBatchResult{
				ProductId: item.GetProductId(),
				VersionId: item.GetVersionId(),
				Reason:    "version_unavailable",
				Eligible:  false,
			})
			continue
		}
		if item.GetProductId() == "56" {
			results = append(results, &v1.PreviewPurchaseBatchResult{
				ProductId: "999",
				VersionId: item.GetVersionId(),
				Reason:    "version_unavailable",
				Eligible:  false,
			})
			continue
		}
		preview, err := p.PreviewPurchase(ctx, &v1.PreviewPurchaseRequest{
			BuyerId:   req.GetBuyerId(),
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Quantity:  item.GetQuantity(),
		})
		if err != nil {
			return nil, err
		}
		reason := preview.GetReason()
		results = append(results, &v1.PreviewPurchaseBatchResult{
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Preview:   preview,
			Reason:    reason,
			Eligible:  reason == "",
		})
	}
	return &v1.PreviewPurchaseBatchResponse{Results: results}, nil
}

// CancelFulfillment 模拟取消履约与拒绝、不可重试故障及异常回包。
func (p *testProvider) CancelFulfillment(ctx context.Context, req *v1.CancelFulfillmentRequest) (*v1.CancelFulfillmentResult, error) {
	p.calls.Add(1)
	if jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != "shop" {
		return nil, status.Error(codes.PermissionDenied, "错误的身份")
	}
	switch req.GetFulfillmentId() {
	case "801":
		return nil, status.Error(codes.Unavailable, "模拟取消临时故障")
	case "802":
		return &v1.CancelFulfillmentResult{FulfillmentId: "999", Status: fulfillment.CancelStatusCancelled}, nil
	case "803":
		return &v1.CancelFulfillmentResult{
			FulfillmentId: req.GetFulfillmentId(),
			Status:        fulfillment.CancelStatusRejected,
			FailureCode:   "cancel_too_late",
		}, nil
	default:
		return &v1.CancelFulfillmentResult{
			FulfillmentId:     req.GetFulfillmentId(),
			Status:            fulfillment.CancelStatusCancelled,
			RefundedExpiresAt: 1700000000,
			CancelAction:      "cancel_downgrade",
		}, nil
	}
}

// GetBuyerFulfillmentActions 模拟批量返回买家履约可取消动作及非法回包。
func (*testProvider) GetBuyerFulfillmentActions(ctx context.Context, req *v1.GetBuyerFulfillmentActionsRequest) (*v1.GetBuyerFulfillmentActionsResponse, error) {
	if jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != "shop" {
		return nil, status.Error(codes.PermissionDenied, "错误的身份")
	}
	if len(req.GetFulfillmentIds()) == 1 && req.GetFulfillmentIds()[0] == "999" {
		return &v1.GetBuyerFulfillmentActionsResponse{
			Actions: []*v1.BuyerFulfillmentAction{{FulfillmentId: "123"}},
		}, nil
	}
	actions := make([]*v1.BuyerFulfillmentAction, 0, len(req.GetFulfillmentIds()))
	for _, fid := range req.GetFulfillmentIds() {
		actions = append(actions, &v1.BuyerFulfillmentAction{
			FulfillmentId: fid,
			ChangeType:    "downgrade",
			Cancelable:    true,
			CancelAction:  "cancel_downgrade",
			StartsAt:      1700000000,
			ExpiresAt:     1702592000,
			CancelState:   "none",
		})
	}
	return &v1.GetBuyerFulfillmentActionsResponse{Actions: actions}, nil
}

// ListEntitlementVersions 返回包含重复版本的模拟响应。
func (*testProvider) ListEntitlementVersions(_ context.Context, req *v1.ListEntitlementVersionsRequest) (*v1.ListEntitlementVersionsResponse, error) {
	version := &v1.EntitlementVersion{VersionId: "v1", Title: "权益", MaxQuantity: 1}
	return &v1.ListEntitlementVersionsResponse{Current: req.GetCurrent(), Size: req.GetSize(), Total: 2,
		Records: []*v1.EntitlementVersion{version, version}}, nil
}

func serve(t *testing.T, server v1.FulfillmentServiceServer, interceptors ...grpc.UnaryServerInterceptor) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := rpc.NewServer(grpc.ChainUnaryInterceptor(interceptors...))
	v1.RegisterFulfillmentServiceServer(grpcServer, server)
	t.Cleanup(grpcServer.Stop)
	go func() { _ = grpcServer.Serve(listener) }()
	return listener.Addr().String()
}

func dialAuthenticated(t *testing.T, issuer *rpctest.TestMachineIssuer, target string, maxRetries int) *grpc.ClientConn {
	t.Helper()
	conn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: target, Timeout: 2000, MaxRetries: maxRetries, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "commerce", "vpn", fulfillmentTestRules)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// TestClient 验证机器 JWT 派发、不自动重试写入及无效响应降级。
func TestClient(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	provider := &testProvider{}
	target := serve(t, fulfillment.NewProviderServer(provider, []string{"shop"}), issuer.ServerInterceptor(t, "vpn", fulfillmentTestRules))
	conn := dialAuthenticated(t, issuer, target, 2)
	client := fulfillment.NewClient(v1.NewFulfillmentServiceClient(conn), []string{"shop"})

	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 17, TenantID: "other"})
	ctx = metadata.AppendToOutgoingContext(ctx, rpc.MetadataTenantID, "other", rpc.MetadataUserID, "17")
	req := &v1.SubmitFulfillmentRequest{FulfillmentId: "11", OrderId: "21", BuyerId: "31", VersionId: "v1", Quantity: 1}
	_, err := client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.EqualValues(t, 1, provider.calls.Load())
	_, err = client.SubmitFulfillment(tenant.WithTenant(ctx, "other"), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	req.BuyerId = "031"
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.EqualValues(t, 1, provider.calls.Load())

	for _, id := range []string{"11", "12", "13", "14", "15"} {
		out, err := client.GetFulfillment(ctx, &v1.GetFulfillmentRequest{FulfillmentId: id, BuyerId: "31"})
		switch id {
		case "11":
			require.Equal(t, codes.NotFound, status.Code(err))
		case "15":
			require.NoError(t, err)
			require.Equal(t, fulfillment.NotDelivered, out.GetStatus())
			require.Equal(t, "buyer_unavailable", out.GetFailureCode())
		default:
			require.Equal(t, codes.Unavailable, status.Code(err))
		}
	}
	_, err = client.ListEntitlementVersions(ctx, 0, 0)
	require.Equal(t, codes.Unavailable, status.Code(err))

	// DialOAuth 未启用进程级机器认证时必须返回 FailedPrecondition
	_, _, err = fulfillment.DialOAuth(rpc.ClientConfig{Target: "nacos:///service-vpn"}, []string{"shop"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

// TestProviderServer 验证鉴权优先、无机器令牌拒绝、伪造用户 Claims 拒绝及结果校验。
func TestProviderServer(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "gateway", "vpn")
	provider := &testProvider{}
	target := serve(t, fulfillment.NewProviderServer(provider, []string{"shop"}), issuer.ServerInterceptor(t, "vpn", fulfillmentTestRules))
	conn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: target, Timeout: 2000, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := v1.NewFulfillmentServiceClient(conn)

	// 1. 无机器令牌调用返回 Unauthenticated
	req := &v1.SubmitFulfillmentRequest{FulfillmentId: "01", OrderId: "21", BuyerId: "31", VersionId: "v1", Quantity: 1}
	_, err = client.SubmitFulfillment(tenant.WithTenant(t.Context(), "shop"), req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 2. 携带伪造用户 Claims 调用机器专用履约接口返回 PermissionDenied
	goodTok := issuer.SignToken(t, "commerce", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope("shop"))
	userCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 17, TenantID: "shop"})
	_, err = client.SubmitFulfillment(rpctest.WithMachineBearerToken(userCtx, goodTok), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 未授权调用方（gateway）拒绝
	gwTok := issuer.SignToken(t, "gateway", "service-vpn", jwt.RPCMachineScope, "blade.rpc.vpn.fulfillment", jwt.RPCTenantScope("shop"))
	_, err = client.SubmitFulfillment(rpctest.WithMachineBearerToken(tenant.WithTenant(t.Context(), "shop"), gwTok), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 合法机器令牌下先校验参数（非法 FulfillmentId 返回 InvalidArgument，不进入业务层）
	machineCtx := rpctest.WithMachineBearerToken(tenant.WithTenant(t.Context(), "shop"), goodTok)
	_, err = client.SubmitFulfillment(machineCtx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Zero(t, provider.calls.Load())

	// 5. 合法请求成功
	req.FulfillmentId = "15"
	out, err := client.SubmitFulfillment(machineCtx, req)
	require.NoError(t, err)
	require.Equal(t, fulfillment.Processing, out.GetStatus())
	_, err = client.GetFulfillment(machineCtx, &v1.GetFulfillmentRequest{FulfillmentId: "13", BuyerId: "31"})
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// TestPurchasePreviewContract 验证购买预览的机器 JWT、租户和响应事实。
func TestPurchasePreviewContract(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	target := serve(t, fulfillment.NewProviderServer(&testProvider{}, []string{"shop"}), issuer.ServerInterceptor(t, "vpn", fulfillmentTestRules))
	rawConn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: target, Timeout: 2000, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawConn.Close() })
	rawStub := v1.NewFulfillmentServiceClient(rawConn)

	authConn := dialAuthenticated(t, issuer, target, 0)
	client := fulfillment.NewClient(v1.NewFulfillmentServiceClient(authConn), []string{"shop"})
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 17, TenantID: "shop"})
	req := &v1.PreviewPurchaseRequest{BuyerId: "31", VersionId: "v1", Quantity: 1}
	_, err = rawStub.PreviewPurchase(ctx, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = client.PreviewPurchase(tenant.WithTenant(ctx, "other"), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	out, err := client.PreviewPurchase(ctx, req)
	require.NoError(t, err)
	require.Equal(t, int64(86410), out.GetTerms().GetPeriod().GetExpiresAt())
	req.BuyerId = "32"
	_, err = client.PreviewPurchase(ctx, req)
	require.Equal(t, codes.Unavailable, status.Code(err))
	_, err = client.GetFulfillment(ctx, &v1.GetFulfillmentRequest{FulfillmentId: "17", BuyerId: "31"})
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// TestPreviewPurchaseBatchContract 验证批量购买预览的机器 JWT、租户、参数校验及响应核验。
func TestPreviewPurchaseBatchContract(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	target := serve(t, fulfillment.NewProviderServer(&testProvider{}, []string{"shop"}), issuer.ServerInterceptor(t, "vpn", fulfillmentTestRules))
	rawConn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: target, Timeout: 2000, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawConn.Close() })
	rawStub := v1.NewFulfillmentServiceClient(rawConn)

	authConn := dialAuthenticated(t, issuer, target, 0)
	client := fulfillment.NewClient(v1.NewFulfillmentServiceClient(authConn), []string{"shop"})
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 17, TenantID: "shop"})

	batchReq := &v1.PreviewPurchaseBatchRequest{
		BuyerId: "31",
		Items: []*v1.PreviewPurchaseBatchItem{
			{ProductId: "51", VersionId: "v1", Quantity: 1},
			{ProductId: "54", VersionId: "v1", Quantity: 1},
			{ProductId: "55", VersionId: "v1", Quantity: 1},
		},
	}
	_, err = rawStub.PreviewPurchaseBatch(ctx, batchReq)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = client.PreviewPurchaseBatch(tenant.WithTenant(ctx, "other"), batchReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	out, err := client.PreviewPurchaseBatch(ctx, batchReq)
	require.NoError(t, err)
	require.Len(t, out.GetResults(), 3)
	require.True(t, out.GetResults()[0].GetEligible())
	require.Equal(t, "61", out.GetResults()[0].GetPreview().GetTerms().GetDirectRenewal().GetSubscriptionId())
	require.False(t, out.GetResults()[1].GetEligible())
	require.Equal(t, "pending_renewals_exist", out.GetResults()[1].GetReason())
	require.False(t, out.GetResults()[2].GetEligible())
	require.Equal(t, "version_unavailable", out.GetResults()[2].GetReason())

	_, err = client.PreviewPurchaseBatch(ctx, &v1.PreviewPurchaseBatchRequest{
		BuyerId: "031",
		Items:   []*v1.PreviewPurchaseBatchItem{{ProductId: "51", VersionId: "v1", Quantity: 1}},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = client.PreviewPurchaseBatch(ctx, &v1.PreviewPurchaseBatchRequest{
		BuyerId: "31",
		Items:   []*v1.PreviewPurchaseBatchItem{{ProductId: "56", VersionId: "v1", Quantity: 1}},
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
}

type purposeProvider struct {
	v1.UnimplementedFulfillmentServiceServer
	purposes chan v1.EntitlementVersionPurpose
}

// GetEntitlementVersion 记录包装器实际转交的查询用途。
func (p purposeProvider) GetEntitlementVersion(_ context.Context, req *v1.GetEntitlementVersionRequest) (*v1.EntitlementVersion, error) {
	p.purposes <- req.GetPurpose()
	return &v1.EntitlementVersion{VersionId: req.GetVersionId(), Title: "权益", MaxQuantity: 1}, nil
}

// TestEntitlementVersionPurpose 验证旧调用用途和草稿用途以及未知枚举不会派发。
func TestEntitlementVersionPurpose(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	recorder := purposeProvider{purposes: make(chan v1.EntitlementVersionPurpose, 4)}
	target := serve(t, fulfillment.NewProviderServer(recorder, []string{"shop"}), issuer.ServerInterceptor(t, "vpn", fulfillmentTestRules))
	conn := dialAuthenticated(t, issuer, target, 0)
	stub := v1.NewFulfillmentServiceClient(conn)
	client := fulfillment.NewClient(stub, []string{"shop"})
	ctx := tenant.WithTenant(t.Context(), "shop")
	_, err := client.GetEntitlementVersion(ctx, "v1")
	require.NoError(t, err)
	require.Equal(t, v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_UNSPECIFIED, <-recorder.purposes)
	_, err = client.GetDraftEntitlementVersion(ctx, "v1")
	require.NoError(t, err)
	require.Equal(t, v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_DRAFT_BINDING, <-recorder.purposes)
	_, err = stub.GetEntitlementVersion(ctx,
		&v1.GetEntitlementVersionRequest{VersionId: "v1", Purpose: v1.EntitlementVersionPurpose(99)})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Empty(t, recorder.purposes)
}

// TestDirectRenewalContract 验证直接续期跨 RPC 往返及请求与结果的一致性。
func TestDirectRenewalContract(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	target := serve(t, fulfillment.NewProviderServer(&testProvider{}, []string{"shop"}), issuer.ServerInterceptor(t, "vpn", fulfillmentTestRules))
	conn := dialAuthenticated(t, issuer, target, 0)
	client := fulfillment.NewClient(v1.NewFulfillmentServiceClient(conn), []string{"shop"})
	ctx := tenant.WithTenant(t.Context(), "shop")
	preview, err := client.PreviewPurchase(ctx, &v1.PreviewPurchaseRequest{
		BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "51",
	})
	require.NoError(t, err)
	terms := preview.GetTerms()
	require.Equal(t, "61", terms.GetDirectRenewal().GetSubscriptionId())
	req := &v1.SubmitFulfillmentRequest{
		FulfillmentId: "16", OrderId: "21", BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "51", PurchaseTerms: terms,
	}
	out, err := client.SubmitFulfillment(ctx, req)
	require.NoError(t, err)
	require.EqualValues(t, 86410, out.GetRenewedExpiresAt())
	terms.DirectRenewal.ExpiresAt++
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.Unavailable, status.Code(err))
	terms.Period = &v1.Reservation{StartsAt: 10, ExpiresAt: 86410}
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	terms.Period = nil
	terms.DirectRenewal.ExpiresAt = 9
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	terms.DirectRenewal.ExpiresAt = 86410
	req.ProductId = "051"
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	req.ProductId = ""
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestUpgradeDowngradeAndCancelContracts 验证升级/降级履约契约以及 CancelFulfillment 与 GetBuyerFulfillmentActions。
func TestUpgradeDowngradeAndCancelContracts(t *testing.T) {
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	provider := &testProvider{}
	target := serve(t, fulfillment.NewProviderServer(provider, []string{"shop"}), issuer.ServerInterceptor(t, "vpn", fulfillmentTestRules))
	conn := dialAuthenticated(t, issuer, target, 2)
	client := fulfillment.NewClient(v1.NewFulfillmentServiceClient(conn), []string{"shop"})
	ctx := tenant.WithTenant(t.Context(), "shop")

	// 1. Upgrade preview + submit
	upPreview, err := client.PreviewPurchase(ctx, &v1.PreviewPurchaseRequest{
		BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "52",
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, upPreview.GetTargetTier())
	require.Equal(t, "upgrade", upPreview.GetTerms().GetAction())
	upRes, err := client.SubmitFulfillment(ctx, &v1.SubmitFulfillmentRequest{
		FulfillmentId: "900", OrderId: "21", BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "52",
		PurchaseTerms: upPreview.GetTerms(),
	})
	require.NoError(t, err)
	require.Equal(t, "upgrade", upRes.GetChangeType())
	require.Equal(t, "61", upRes.GetSupersededSubscriptionId())

	// change_type mismatch rejected
	_, err = client.SubmitFulfillment(ctx, &v1.SubmitFulfillmentRequest{
		FulfillmentId: "901", OrderId: "21", BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "52",
		PurchaseTerms: upPreview.GetTerms(),
	})
	require.Equal(t, codes.Unavailable, status.Code(err))

	// 2. Downgrade preview + submit
	downPreview, err := client.PreviewPurchase(ctx, &v1.PreviewPurchaseRequest{
		BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "53",
	})
	require.NoError(t, err)
	require.Equal(t, "downgrade", downPreview.GetTerms().GetAction())
	downRes, err := client.SubmitFulfillment(ctx, &v1.SubmitFulfillmentRequest{
		FulfillmentId: "902", OrderId: "22", BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "53",
		PurchaseTerms: downPreview.GetTerms(),
	})
	require.NoError(t, err)
	require.Equal(t, "downgrade", downRes.GetChangeType())

	// 3. Blocked preview with pending renewals/downgrade info
	blocked, err := client.PreviewPurchase(ctx, &v1.PreviewPurchaseRequest{
		BuyerId: "31", VersionId: "v1", Quantity: 1, ProductId: "54",
	})
	require.NoError(t, err)
	require.Equal(t, "pending_renewals_exist", blocked.GetReason())
	require.Equal(t, []string{"201", "202"}, blocked.GetPendingRenewalOrderIds())

	// 4. CancelFulfillment: no auto-retry on Unavailable, rejected/success/tampered check
	callsBefore := provider.calls.Load()
	_, err = client.CancelFulfillment(ctx, &v1.CancelFulfillmentRequest{
		FulfillmentId: "801", OrderId: "22", BuyerId: "31", Reason: "buyer_cancel",
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.EqualValues(t, callsBefore+1, provider.calls.Load())

	_, err = client.CancelFulfillment(ctx, &v1.CancelFulfillmentRequest{
		FulfillmentId: "802", OrderId: "22", BuyerId: "31",
	})
	require.Equal(t, codes.Unavailable, status.Code(err))

	rej, err := client.CancelFulfillment(ctx, &v1.CancelFulfillmentRequest{
		FulfillmentId: "803", OrderId: "22", BuyerId: "31",
	})
	require.NoError(t, err)
	require.Equal(t, fulfillment.CancelStatusRejected, rej.GetStatus())
	require.Equal(t, "cancel_too_late", rej.GetFailureCode())

	okCancel, err := client.CancelFulfillment(ctx, &v1.CancelFulfillmentRequest{
		FulfillmentId: "804", OrderId: "22", BuyerId: "31", Reason: "buyer_cancel",
	})
	require.NoError(t, err)
	require.Equal(t, fulfillment.CancelStatusCancelled, okCancel.GetStatus())
	require.Equal(t, "cancel_downgrade", okCancel.GetCancelAction())

	_, err = client.CancelFulfillment(ctx, &v1.CancelFulfillmentRequest{
		FulfillmentId: "0804", OrderId: "22", BuyerId: "31",
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 5. GetBuyerFulfillmentActions
	acts, err := client.GetBuyerFulfillmentActions(ctx, &v1.GetBuyerFulfillmentActionsRequest{
		BuyerId: "31", FulfillmentIds: []string{"701", "702"},
	})
	require.NoError(t, err)
	require.Len(t, acts.GetActions(), 2)
	require.True(t, acts.GetActions()[0].GetCancelable())
	require.Equal(t, "cancel_downgrade", acts.GetActions()[0].GetCancelAction())

	_, err = client.GetBuyerFulfillmentActions(ctx, &v1.GetBuyerFulfillmentActionsRequest{
		BuyerId: "31", FulfillmentIds: []string{"701", "701"},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = client.GetBuyerFulfillmentActions(ctx, &v1.GetBuyerFulfillmentActionsRequest{
		BuyerId: "31", FulfillmentIds: []string{"999"},
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
}
