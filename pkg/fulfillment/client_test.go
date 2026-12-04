// Package fulfillment_test 验证共享客户端和服务端的 gRPC 契约边界。
package fulfillment_test

import (
	"context"
	"encoding/base64"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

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
	return out, nil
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

// TestClient 验证受信凭证派发、不自动重试写入及无效响应降级。
func TestClient(t *testing.T) {
	credential := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	provider := &testProvider{}
	target := serve(t, provider, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if _, err := rpc.AuthorizeServiceCredential(ctx, credential, map[string]struct{}{"shop": {}}); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	})
	secretFile := filepath.Join(t.TempDir(), "credential")
	require.NoError(t, os.WriteFile(secretFile, []byte(credential), 0600))
	client, conn, err := fulfillment.Dial(rpc.ClientConfig{Target: target, Timeout: 2000, MaxRetries: 2, DisableBreaker: true},
		secretFile, []string{"shop"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 17, TenantID: "other"})
	ctx = metadata.AppendToOutgoingContext(ctx, rpc.MetadataTenantID, "other", rpc.MetadataUserID, "17")
	req := &v1.SubmitFulfillmentRequest{FulfillmentId: "11", OrderId: "21", BuyerId: "31", VersionId: "v1", Quantity: 1}
	_, err = client.SubmitFulfillment(ctx, req)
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
}

// TestProviderServer 验证鉴权优先、业务层无调用者用户身份及结果校验。
func TestProviderServer(t *testing.T) {
	provider := &testProvider{}
	target := serve(t, fulfillment.NewProviderServer(provider, "test-credential", []string{"shop"}))
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: target, Timeout: 2000, DisableBreaker: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := v1.NewFulfillmentServiceClient(conn)
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 17, TenantID: "shop"})
	req := &v1.SubmitFulfillmentRequest{FulfillmentId: "01", OrderId: "21", BuyerId: "31", VersionId: "v1", Quantity: 1}
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	ctx = rpc.WithServiceCredential(ctx, "test-credential")
	_, err = client.SubmitFulfillment(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Zero(t, provider.calls.Load())
	req.FulfillmentId = "15"
	out, err := client.SubmitFulfillment(ctx, req)
	require.NoError(t, err)
	require.Equal(t, fulfillment.Processing, out.GetStatus())
	_, err = client.GetFulfillment(ctx, &v1.GetFulfillmentRequest{FulfillmentId: "13", BuyerId: "31"})
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// TestPurchasePreviewContract 验证购买预览的服务凭证、租户和响应事实。
func TestPurchasePreviewContract(t *testing.T) {
	const credential = "test-credential"
	target := serve(t, fulfillment.NewProviderServer(&testProvider{}, credential, []string{"shop"}))
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: target, Timeout: 2000, DisableBreaker: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	stub := v1.NewFulfillmentServiceClient(conn)
	client := fulfillment.NewClient(stub, credential, []string{"shop"})
	ctx := jwt.WithClaims(tenant.WithTenant(t.Context(), "shop"), &jwt.BladeClaims{UserID: 17, TenantID: "shop"})
	req := &v1.PreviewPurchaseRequest{BuyerId: "31", VersionId: "v1", Quantity: 1}
	_, err = stub.PreviewPurchase(ctx, req)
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
	const credential = "test-credential"
	recorder := purposeProvider{purposes: make(chan v1.EntitlementVersionPurpose, 4)}
	target := serve(t, fulfillment.NewProviderServer(recorder, credential, []string{"shop"}))
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: target, Timeout: 1000})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	stub := v1.NewFulfillmentServiceClient(conn)
	client := fulfillment.NewClient(stub, credential, []string{"shop"})
	ctx := tenant.WithTenant(t.Context(), "shop")
	_, err = client.GetEntitlementVersion(ctx, "v1")
	require.NoError(t, err)
	require.Equal(t, v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_UNSPECIFIED, <-recorder.purposes)
	_, err = client.GetDraftEntitlementVersion(ctx, "v1")
	require.NoError(t, err)
	require.Equal(t, v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_DRAFT_BINDING, <-recorder.purposes)
	_, err = stub.GetEntitlementVersion(rpc.WithServiceCredential(ctx, credential),
		&v1.GetEntitlementVersionRequest{VersionId: "v1", Purpose: v1.EntitlementVersionPurpose(99)})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Empty(t, recorder.purposes)
}

// TestDirectRenewalContract 验证直接续期跨 RPC 往返及请求与结果的一致性。
func TestDirectRenewalContract(t *testing.T) {
	const credential = "test-credential"
	target := serve(t, fulfillment.NewProviderServer(&testProvider{}, credential, []string{"shop"}))
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: target, Timeout: 2000, DisableBreaker: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := fulfillment.NewClient(v1.NewFulfillmentServiceClient(conn), credential, []string{"shop"})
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
