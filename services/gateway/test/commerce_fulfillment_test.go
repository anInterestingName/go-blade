// Package test 提供同一兑换入口可直接注册的模拟会员交付方。
package test

import (
	"context"
	"encoding/base64"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/rpc"
	ct "github.com/go-blade/services/commerce/testkit"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type memberDelivery struct {
	fv1.UnimplementedFulfillmentServiceServer
}

// GetEntitlementVersion 返回模拟会员的结构化权益摘要。
func (memberDelivery) GetEntitlementVersion(_ context.Context, r *fv1.GetEntitlementVersionRequest) (*fv1.EntitlementVersion, error) {
	return &fv1.EntitlementVersion{
		VersionId: r.GetVersionId(), Title: "会员月卡", MaxQuantity: 1,
		DisplayItems: []*fv1.DisplayItem{{Label: "会员等级", Value: "黄金"}, {Label: "有效期", Value: "30 天"}},
	}, nil
}

// ListEntitlementVersions 提供模拟会员的唯一发布版本。
func (p memberDelivery) ListEntitlementVersions(ctx context.Context, r *fv1.ListEntitlementVersionsRequest) (*fv1.ListEntitlementVersionsResponse, error) {
	version, err := p.GetEntitlementVersion(ctx, &fv1.GetEntitlementVersionRequest{VersionId: "member-month-v1"})
	return &fv1.ListEntitlementVersionsResponse{Current: r.Current, Size: r.Size, Total: 1, Records: []*fv1.EntitlementVersion{version}}, err
}

// SubmitFulfillment 验证请求经过真实 RPC 后返回模拟已开通结果。
func (memberDelivery) SubmitFulfillment(_ context.Context, r *fv1.SubmitFulfillmentRequest) (*fv1.FulfillmentResult, error) {
	return &fv1.FulfillmentResult{FulfillmentId: r.GetFulfillmentId(), Status: fv1.FulfillmentStatus_FULFILLMENT_STATUS_DELIVERED}, nil
}

func memberRegistration(t *testing.T) map[string]ct.FulfillmentProvider {
	t.Helper()
	credential := base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("t", 32)))
	file := filepath.Join(t.TempDir(), "credential")
	require.NoError(t, os.WriteFile(file, []byte(credential), 0600))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := rpc.NewServer(grpc.ChainUnaryInterceptor(func(ctx context.Context, r any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if _, err := rpc.AuthorizeServiceCredential(ctx, credential, map[string]struct{}{"shop": {}}); err != nil {
			return nil, err
		}
		return next(ctx, r)
	}))
	fv1.RegisterFulfillmentServiceServer(server, memberDelivery{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return map[string]ct.FulfillmentProvider{"member": {
		Name: "模拟会员", RPC: rpc.ClientConfig{Target: listener.Addr().String()}, TenantIDs: []string{"shop"},
		CredentialFile: file, SalesEnabled: true,
	}}
}
