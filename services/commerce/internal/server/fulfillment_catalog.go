// Package server 对商城权益目录 RPC 执行实时授权。
package server

import (
	"context"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/services/commerce/internal/domain"
)

// ListFulfillmentProviders 返回当前租户的交付方注册信息。
func (s *Server) ListFulfillmentProviders(ctx context.Context, _ *cv1.Empty) (*cv1.FulfillmentProviders, error) {
	ctx, _, err := s.authorize(ctx, cv1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	return s.catalog.Providers.List(ctx), nil
}

// ListFulfillmentVersions 分页查询授权交付方的可用权益。
func (s *Server) ListFulfillmentVersions(ctx context.Context, r *cv1.FulfillmentVersionsRequest) (*fv1.ListEntitlementVersionsResponse, error) {
	ctx, _, err := s.authorize(ctx, cv1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	out, err := s.catalog.Providers.ListVersions(ctx, r)
	return out, domain.PublicError(err)
}
