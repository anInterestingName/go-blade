// Package fulfillment 提供通用内网履约客户端及交付方接入能力。
package fulfillment

import (
	"context"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ProviderServer 保护交付方的履约方法并校验契约边界。
type ProviderServer struct {
	v1.UnimplementedFulfillmentServiceServer
	backend v1.FulfillmentServiceServer
	tenants map[string]struct{}
}

// NewProviderServer 为提交、回查及目录绑定机器 JWT 身份和受信租户授权。
func NewProviderServer(backend v1.FulfillmentServiceServer, tenants []string) *ProviderServer {
	allowed := make(map[string]struct{}, len(tenants))
	for _, tid := range tenants {
		allowed[tid] = struct{}{}
	}
	return &ProviderServer{backend: backend, tenants: allowed}
}

func (s *ProviderServer) authorize(ctx context.Context) (context.Context, error) {
	if rpc.MachineCaller(ctx) == "" {
		return nil, status.Error(codes.Unauthenticated, "缺少已授权的机器身份")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if jwt.FromClaims(ctx) != nil || rpc.HasUserIdentityMetadata(md) {
		return nil, status.Error(codes.PermissionDenied, "机器专用接口禁止携带用户身份")
	}
	if _, allowed := s.tenants[tenant.FromTenant(ctx)]; !allowed {
		return nil, status.Error(codes.PermissionDenied, "租户无履约授权")
	}
	return ctx, nil
}

// SubmitFulfillment 核验服务身份和标识，再交由业务处理回放、数量及受理。
func (s *ProviderServer) SubmitFulfillment(ctx context.Context, req *v1.SubmitFulfillmentRequest) (*v1.FulfillmentResult, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkSubmit(req); err != nil {
		return nil, err
	}
	// 业务先比较持久请求，再判断数量及当前开通资格。
	out, err := s.backend.SubmitFulfillment(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkSubmitResult(out, req)
}

// GetFulfillment 核验调用身份和标识，按已授权租户查询持久结果。
func (s *ProviderServer) GetFulfillment(ctx context.Context, req *v1.GetFulfillmentRequest) (*v1.FulfillmentResult, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkLookup(req); err != nil {
		return nil, err
	}
	out, err := s.backend.GetFulfillment(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkResult(out, req.GetFulfillmentId())
}

// PreviewPurchase 核验调用方的租户授权并返回买家购买资格。
func (s *ProviderServer) PreviewPurchase(ctx context.Context, req *v1.PreviewPurchaseRequest) (*v1.PurchasePreview, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkPurchaseRequest(req); err != nil {
		return nil, err
	}
	out, err := s.backend.PreviewPurchase(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkPurchasePreview(out, req)
}

// PreviewPurchaseBatch 核验调用方的租户授权并批量返回买家购买资格。
func (s *ProviderServer) PreviewPurchaseBatch(ctx context.Context, req *v1.PreviewPurchaseBatchRequest) (*v1.PreviewPurchaseBatchResponse, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkPurchaseBatchRequest(req); err != nil {
		return nil, err
	}
	out, err := s.backend.PreviewPurchaseBatch(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkPurchaseBatchResponse(out, req)
}

// GetEntitlementVersion 核验版本引用并检查业务模块返回的展示字段。
func (s *ProviderServer) GetEntitlementVersion(ctx context.Context, req *v1.GetEntitlementVersionRequest) (*v1.EntitlementVersion, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	if err := ValidateVersionRef(req.GetVersionId()); err != nil {
		return nil, err
	}
	switch req.GetPurpose() {
	case v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_UNSPECIFIED,
		v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_SALES_ELIGIBILITY,
		v1.EntitlementVersionPurpose_ENTITLEMENT_VERSION_PURPOSE_DRAFT_BINDING:
	default:
		return nil, status.Error(codes.InvalidArgument, "未知权益版本查询用途")
	}
	out, err := s.backend.GetEntitlementVersion(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkVersion(out, req.GetVersionId())
}

// ListEntitlementVersions 在租户授权后应用分页默认值并校验目录响应。
func (s *ProviderServer) ListEntitlementVersions(ctx context.Context, req *v1.ListEntitlementVersionsRequest) (*v1.ListEntitlementVersionsResponse, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	out, err := s.backend.ListEntitlementVersions(ctx, &v1.ListEntitlementVersionsRequest{Current: current, Size: size})
	if err != nil {
		return nil, err
	}
	return checkPage(out, current, size)
}

// CancelFulfillment 核验调用方身份、租户和参数后委派业务执行取消履约。
func (s *ProviderServer) CancelFulfillment(ctx context.Context, req *v1.CancelFulfillmentRequest) (*v1.CancelFulfillmentResult, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkCancelRequest(req); err != nil {
		return nil, err
	}
	out, err := s.backend.CancelFulfillment(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkCancelResult(out, req.GetFulfillmentId())
}

// GetBuyerFulfillmentActions 核验调用方身份、租户和参数后批量返回买家履约动作。
func (s *ProviderServer) GetBuyerFulfillmentActions(ctx context.Context, req *v1.GetBuyerFulfillmentActionsRequest) (*v1.GetBuyerFulfillmentActionsResponse, error) {
	ctx, err := s.authorize(ctx)
	if err != nil {
		return nil, err
	}
	if err := checkBuyerActionsRequest(req); err != nil {
		return nil, err
	}
	out, err := s.backend.GetBuyerFulfillmentActions(ctx, req)
	if err != nil {
		return nil, err
	}
	return checkBuyerActionsResponse(out, req)
}
