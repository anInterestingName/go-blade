// Package fulfillment 提供通用内网履约客户端及交付方接入能力。
package fulfillment

import (
	"context"
	"slices"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Client 调用受信配置指定的交付方，并校验返回的履约事实。
type Client struct {
	upstream   v1.FulfillmentServiceClient
	credential string
	tenants    []string
}

// NewClient 使用已有的受信连接、服务凭证和允许租户装配履约客户端。
func NewClient(upstream v1.FulfillmentServiceClient, credential string, tenants []string) *Client {
	return &Client{upstream: upstream, credential: credential, tenants: slices.Clone(tenants)}
}

// Dial 从受信配置加载凭证并复用内网 RPC 的发现、超时和治理。连接由调用方关闭。
func Dial(config rpc.ClientConfig, credentialFile string, tenants []string) (*Client, *grpc.ClientConn, error) {
	return DialWithCredential(config, "", credentialFile, tenants)
}

// DialWithCredential 从配置中心或部署文件加载履约凭证并建立连接。
func DialWithCredential(config rpc.ClientConfig, credential, credentialFile string, tenants []string) (*Client, *grpc.ClientConn, error) {
	credential, err := rpc.ResolveServiceCredential(credential, credentialFile)
	if err != nil {
		return nil, nil, err
	}
	conn, err := rpc.DialUpstream(config)
	if err != nil {
		return nil, nil, status.Error(codes.Unavailable, "交付方连接配置无效")
	}
	return NewClient(v1.NewFulfillmentServiceClient(conn), credential, tenants), conn, nil
}

// DialOAuth 建立由公共 RPC 机器令牌保护的交付方连接。
func DialOAuth(config rpc.ClientConfig, tenants []string) (*Client, *grpc.ClientConn, error) {
	if !rpc.MachineAuthenticationEnabled() {
		return nil, nil, status.Error(codes.FailedPrecondition, "履约需要内网 OAuth2")
	}
	conn, err := rpc.DialUpstream(config)
	if err != nil {
		return nil, nil, status.Error(codes.Unavailable, "交付方连接配置无效")
	}
	return NewClient(v1.NewFulfillmentServiceClient(conn), "", tenants), conn, nil
}

func (c *Client) call(ctx context.Context) (context.Context, error) {
	if c == nil || c.upstream == nil || (c.credential == "" && !rpc.MachineAuthenticationEnabled()) {
		return nil, status.Error(codes.Unavailable, "交付方客户端不可用")
	}
	if !slices.Contains(c.tenants, tenant.FromTenant(ctx)) {
		return nil, status.Error(codes.PermissionDenied, "租户无履约授权")
	}
	ctx = metadata.NewOutgoingContext(jwt.WithClaims(ctx, nil), nil)
	if c.credential == "" {
		return ctx, nil
	}
	return rpc.WithServiceCredential(ctx, c.credential), nil
}

// SubmitFulfillment 提交固定的履约请求。传输失败时调用方可按同一标识回查。
func (c *Client) SubmitFulfillment(ctx context.Context, req *v1.SubmitFulfillmentRequest) (*v1.FulfillmentResult, error) {
	if err := checkSubmit(req); err != nil {
		return nil, err
	}
	if req.GetQuantity() < 1 || req.GetQuantity() > 100 {
		return nil, status.Error(codes.InvalidArgument, "履约数量无效")
	}
	ctx, err := c.call(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.upstream.SubmitFulfillment(ctx, req, rpc.WithoutRetry())
	if err != nil {
		return nil, err
	}
	return checkSubmitResult(out, req)
}

// GetFulfillment 按同一履约标识及买家查询结果，保留可触发原参数重投的 NotFound。
func (c *Client) GetFulfillment(ctx context.Context, req *v1.GetFulfillmentRequest) (*v1.FulfillmentResult, error) {
	if err := checkLookup(req); err != nil {
		return nil, err
	}
	ctx, err := c.call(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.upstream.GetFulfillment(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkResult(out, req.GetFulfillmentId())
}

// PreviewPurchase 使用专用服务凭证读取交付方的买家购买资格。
func (c *Client) PreviewPurchase(ctx context.Context, req *v1.PreviewPurchaseRequest) (*v1.PurchasePreview, error) {
	if err := checkPurchaseRequest(req); err != nil {
		return nil, err
	}
	ctx, err := c.call(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.upstream.PreviewPurchase(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkPurchasePreview(out, req)
}

// ListEntitlementVersions 查询当前租户的已发布权益分页。
func (c *Client) ListEntitlementVersions(ctx context.Context, current, size int32) (*v1.ListEntitlementVersionsResponse, error) {
	current, size, err := Page(current, size)
	if err != nil {
		return nil, err
	}
	ctx, err = c.call(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.upstream.ListEntitlementVersions(ctx, &v1.ListEntitlementVersionsRequest{Current: current, Size: size})
	if err != nil {
		return nil, err
	}
	return checkPage(out, current, size)
}

// GetEntitlementVersion 核验指定已发布版本和当前开通资格。
func (c *Client) GetEntitlementVersion(ctx context.Context, id string) (*v1.EntitlementVersion, error) {
	return c.getEntitlementVersion(ctx, id, v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_UNSPECIFIED)
}

// GetDraftEntitlementVersion 核验可以绑定到草稿的版本引用及租户归属。
func (c *Client) GetDraftEntitlementVersion(ctx context.Context, id string) (*v1.EntitlementVersion, error) {
	return c.getEntitlementVersion(ctx, id, v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_DRAFT_BINDING)
}

func (c *Client) getEntitlementVersion(ctx context.Context, id string, purpose v1.EntitlementVersionPurpose) (*v1.EntitlementVersion, error) {
	if err := ValidateVersionRef(id); err != nil {
		return nil, err
	}
	ctx, err := c.call(ctx)
	if err != nil {
		return nil, err
	}
	out, err := c.upstream.GetEntitlementVersion(ctx, &v1.GetEntitlementVersionRequest{VersionId: id, Purpose: purpose})
	if err != nil {
		return nil, err
	}
	return checkVersion(out, id)
}
