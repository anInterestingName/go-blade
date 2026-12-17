// Package server 授权商城默认须知与展示策略接口。
package server

import (
	"context"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/domain"
)

// GetShopPolicy 返回后台当前租户的默认兑换须知。
func (s *Server) GetShopPolicy(ctx context.Context, _ *v1.Empty) (*v1.ShopPolicy, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionSettingsView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.GetShopPolicy(ctx)
	return result, domain.PublicError(err)
}

// SaveShopPolicy 执行当前租户须知的并发版本更新。
func (s *Server) SaveShopPolicy(ctx context.Context, r *v1.SaveShopPolicyRequest) (*v1.ShopPolicy, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.SaveShopPolicy(ctx, r)
	return result, domain.PublicError(err)
}

// SaveShopStockDisplayPolicy 执行当前租户买家端库存展示策略的并发版本更新。
func (s *Server) SaveShopStockDisplayPolicy(ctx context.Context, r *v1.SaveShopStockDisplayPolicyRequest) (*v1.ShopPolicy, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.SaveShopStockDisplayPolicy(ctx, r)
	return result, domain.PublicError(err)
}

// SaveShopShelfDisplayPolicy 执行当前租户买家端货架展示模式的并发版本更新。
func (s *Server) SaveShopShelfDisplayPolicy(ctx context.Context, r *v1.SaveShopShelfDisplayPolicyRequest) (*v1.ShopPolicy, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionSettingsEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.SaveShopShelfDisplayPolicy(ctx, r)
	return result, domain.PublicError(err)
}

// GetBuyerShopPolicy 读取当前租户的生效默认须知、库存展示与货架展示策略。
func (s *Server) GetBuyerShopPolicy(ctx context.Context, _ *v1.Empty) (*v1.ShopPolicy, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionShopView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.GetShopPolicy(ctx)
	if err != nil {
		return nil, domain.PublicError(err)
	}
	return &v1.ShopPolicy{
		EffectiveExchangeNotice: result.GetEffectiveExchangeNotice(),
		StockDisplayMode:        result.GetStockDisplayMode(),
		LowStockThreshold:       result.GetLowStockThreshold(),
		ShelfDisplayMode:        result.GetShelfDisplayMode(),
	}, nil
}
