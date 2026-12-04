// Package fulfillmentv1_test 验证交付方共享的内网履约契约。
package fulfillmentv1_test

import (
	"context"
	"net"
	"testing"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type exampleProvider struct {
	v1.UnimplementedFulfillmentServiceServer
	version *v1.EntitlementVersion
	saved   *v1.SubmitFulfillmentRequest
}

// ListEntitlementVersions 返回示例交付方的一条可绑定权益。
func (p *exampleProvider) ListEntitlementVersions(_ context.Context, req *v1.ListEntitlementVersionsRequest) (*v1.ListEntitlementVersionsResponse, error) {
	out := &v1.ListEntitlementVersionsResponse{Total: 1, Current: req.Current, Size: req.Size}
	if req.Current == 1 {
		out.Records = []*v1.EntitlementVersion{p.version}
	}
	return out, nil
}

// GetEntitlementVersion 核验示例版本引用。
func (p *exampleProvider) GetEntitlementVersion(_ context.Context, req *v1.GetEntitlementVersionRequest) (*v1.EntitlementVersion, error) {
	if req.VersionId != p.version.VersionId {
		return nil, status.Error(codes.NotFound, "权益版本不存在")
	}
	return p.version, nil
}

// SubmitFulfillment 为示例演示相同请求回放和异参冲突。
func (p *exampleProvider) SubmitFulfillment(ctx context.Context, req *v1.SubmitFulfillmentRequest) (*v1.FulfillmentResult, error) {
	if p.saved != nil && !proto.Equal(p.saved, req) {
		return nil, status.Error(codes.AlreadyExists, "履约请求参数冲突")
	}
	p.saved = req
	return p.GetFulfillment(ctx, &v1.GetFulfillmentRequest{FulfillmentId: req.FulfillmentId, BuyerId: req.BuyerId})
}

// GetFulfillment 为当前买家返回示例交付结果。
func (p *exampleProvider) GetFulfillment(_ context.Context, req *v1.GetFulfillmentRequest) (*v1.FulfillmentResult, error) {
	if p.saved == nil || req.FulfillmentId != p.saved.FulfillmentId || req.BuyerId != p.saved.BuyerId {
		return nil, status.Error(codes.NotFound, "履约不存在")
	}
	return &v1.FulfillmentResult{FulfillmentId: req.FulfillmentId, Status: v1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED, ResourceId: "9007199254740998"}, nil
}

// TestProviderContract 用同一个 gRPC 客户端执行 VPN 与会员的版本和履约用例。
func TestProviderContract(t *testing.T) {
	for _, version := range []*v1.EntitlementVersion{
		{VersionId: "9007199254740993", Title: "VPN 月套餐", DisplayItems: []*v1.DisplayItem{{Label: "期限", Value: "30 天"}, {Label: "流量", Value: "100 GiB"}}, MaxQuantity: 1},
		{VersionId: "gold-v2", Title: "黄金会员", DisplayItems: []*v1.DisplayItem{{Label: "等级", Value: "黄金"}, {Label: "有效期", Value: "90 天"}}, MaxQuantity: 3},
	} {
		t.Run(version.Title, func(t *testing.T) {
			listener := bufconn.Listen(64 << 10)
			server := grpc.NewServer()
			t.Cleanup(server.Stop)
			v1.RegisterFulfillmentServiceServer(server, &exampleProvider{version: version})
			go func() { _ = server.Serve(listener) }()
			conn, err := grpc.NewClient("passthrough:///example",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			client := v1.NewFulfillmentServiceClient(conn)
			ctx := t.Context()
			for _, page := range []int32{1, 2} {
				listed, err := client.ListEntitlementVersions(ctx, &v1.ListEntitlementVersionsRequest{Current: page, Size: 1})
				if err != nil || listed.GetTotal() != 1 || listed.GetCurrent() != page || len(listed.GetRecords()) != int(2-page) {
					t.Fatalf("unexpected page: %v, %v", listed, err)
				}
			}
			got, err := client.GetEntitlementVersion(ctx, &v1.GetEntitlementVersionRequest{VersionId: version.VersionId})
			if err != nil || !proto.Equal(got, version) {
				t.Fatalf("unexpected entitlement: %v, %v", got, err)
			}
			req := &v1.SubmitFulfillmentRequest{
				FulfillmentId: "9007199254740995", OrderId: "9007199254740996",
				BuyerId: "9007199254740997", VersionId: got.VersionId, Quantity: got.MaxQuantity,
			}
			first, err := client.SubmitFulfillment(ctx, req)
			if err != nil || first.GetStatus() != v1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED {
				t.Fatalf("unexpected delivery: %v, %v", first, err)
			}
			replayed, err := client.SubmitFulfillment(ctx, req)
			if err != nil || !proto.Equal(first, replayed) {
				t.Fatalf("unexpected replay: %v, %v", replayed, err)
			}
			query := &v1.GetFulfillmentRequest{FulfillmentId: req.FulfillmentId, BuyerId: req.BuyerId}
			result, err := client.GetFulfillment(ctx, query)
			if err != nil || !proto.Equal(first, result) {
				t.Fatalf("unexpected result: %v, %v", result, err)
			}
			query.BuyerId = "9007199254740999"
			if _, err = client.GetFulfillment(ctx, query); status.Code(err) != codes.NotFound {
				t.Fatalf("unexpected other buyer status: %v", err)
			}
			req.OrderId = "9007199254741000"
			if _, err = client.SubmitFulfillment(ctx, req); status.Code(err) != codes.AlreadyExists {
				t.Fatalf("expected idempotency conflict: %v", err)
			}
		})
	}
}
