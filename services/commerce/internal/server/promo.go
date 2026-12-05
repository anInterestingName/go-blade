package server

import (
	"context"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/promo"
)

// PromoServer 在充值优惠码服务方法上复用商城统一实时授权。
type PromoServer struct {
	v1.UnimplementedCommercePromoServiceServer
	commerce *Server
	promo    promo.Service
}

// NewPromoServer 组合统一商城授权及充值优惠码领域服务。
func NewPromoServer(commerce *Server, service promo.Service) *PromoServer {
	return &PromoServer{commerce: commerce, promo: service}
}

// ListPromoCampaigns 实时校验查看权限并分页返回充值优惠活动。
func (s *PromoServer) ListPromoCampaigns(ctx context.Context, req *v1.ListPromoCampaignsRequest) (*v1.PromoCampaignList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.ListPromoCampaigns(ctx, req)
	return result, domain.PublicError(err)
}

// GetPromoCampaign 实时校验查看权限并返回单个活动详情。
func (s *PromoServer) GetPromoCampaign(ctx context.Context, req *v1.IDRequest) (*v1.PromoCampaign, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.GetPromoCampaign(ctx, req)
	return result, domain.PublicError(err)
}

// SavePromoCampaign 实时校验编辑权限并保存活动规则。
func (s *PromoServer) SavePromoCampaign(ctx context.Context, req *v1.SavePromoCampaignRequest) (*v1.PromoCampaign, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.SavePromoCampaign(ctx, req)
	return result, domain.PublicError(err)
}

// SetPromoCampaignState 实时校验编辑权限并流转活动状态。
func (s *PromoServer) SetPromoCampaignState(ctx context.Context, req *v1.SetPromoCampaignStateRequest) (*v1.PromoCampaign, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.SetPromoCampaignState(ctx, req)
	return result, domain.PublicError(err)
}

// CreatePromoCodes 实时校验发码权限并执行自定义或批量幂等发码。
func (s *PromoServer) CreatePromoCodes(ctx context.Context, req *v1.CreatePromoCodesRequest) (*v1.PromoBatch, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoCodeGenerate, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.CreatePromoCodes(ctx, req)
	return result, domain.PublicError(err)
}

// ListPromoBatches 实时校验查看权限并分页查询发码批次。
func (s *PromoServer) ListPromoBatches(ctx context.Context, req *v1.ListPromoBatchesRequest) (*v1.PromoBatchList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.ListPromoBatches(ctx, req)
	return result, domain.PublicError(err)
}

// RevokePromoBatch 实时校验发码权限并作废整批可用优惠码。
func (s *PromoServer) RevokePromoBatch(ctx context.Context, req *v1.RevokePromoBatchRequest) (*v1.RevokePromoBatchReply, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoCodeGenerate, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.RevokePromoBatch(ctx, req)
	return result, domain.PublicError(err)
}

// ExportPromoBatchCodes 实时校验导出权限并生成批次优惠码 CSV 数据。
func (s *PromoServer) ExportPromoBatchCodes(ctx context.Context, req *v1.ExportPromoBatchCodesRequest) (*v1.ExportPromoBatchCodesReply, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoCodeExport, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.ExportPromoBatchCodes(ctx, req)
	return result, domain.PublicError(err)
}

// ListPromoCodes 实时校验查看权限并分页查询优惠码明细。
func (s *PromoServer) ListPromoCodes(ctx context.Context, req *v1.ListPromoCodesRequest) (*v1.PromoCodeList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.ListPromoCodes(ctx, req)
	return result, domain.PublicError(err)
}

// RevokePromoCode 实时校验发码权限并作废单个优惠码。
func (s *PromoServer) RevokePromoCode(ctx context.Context, req *v1.RevokePromoCodeRequest) (*v1.PromoCode, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoCodeGenerate, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.RevokePromoCode(ctx, req)
	return result, domain.PublicError(err)
}

// ListPromoUsages 实时校验查看权限并分页查询优惠码使用记录。
func (s *PromoServer) ListPromoUsages(ctx context.Context, req *v1.ListPromoUsagesRequest) (*v1.PromoUsageList, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionPromoView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.ListPromoUsages(ctx, req)
	return result, domain.PublicError(err)
}

// PreviewRechargePromo 实时校验买家本人充值权限并执行防枚举优惠试算。
func (s *PromoServer) PreviewRechargePromo(ctx context.Context, req *v1.PreviewRechargePromoRequest) (*v1.RechargePromoPreview, error) {
	ctx, _, err := s.commerce.authorize(ctx, v1.PermissionMyRecharge, "")
	if err != nil {
		return nil, err
	}
	result, err := s.promo.PreviewRechargePromo(ctx, req)
	return result, domain.PublicError(err)
}
