// Package server 授权商品一站式保存与复制。
package server

import (
	"context"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/domain"
	"google.golang.org/grpc/status"
)

// SaveProductOneStop 校验商品编辑权限及所请求的独立发布、库存、资料和规格删除权限。
func (s *Server) SaveProductOneStop(ctx context.Context, r *v1.SaveProductOneStopRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	needsInventory := len(r.GetInitialCards()) != 0
	needsFile := r.GetAttachId() != ""
	for _, sku := range r.GetSkus() {
		if len(sku.GetInitialCards()) != 0 {
			needsInventory = true
		}
		if sku.GetAttachId() != "" {
			needsFile = true
		}
	}
	if needsInventory {
		if _, _, err := s.authorize(ctx, v1.PermissionInventoryImport, ""); err != nil {
			return nil, err
		}
	}
	if needsFile {
		if _, _, err := s.authorize(ctx, v1.PermissionCatalogFile, ""); err != nil {
			return nil, err
		}
	}
	if len(r.GetRemovedSkus()) != 0 {
		if _, _, err := s.authorize(ctx, v1.PermissionCatalogDelete, ""); err != nil {
			return nil, err
		}
	}
	publishAuthorized := false
	if r.GetPublish() {
		if _, _, err := s.authorize(ctx, v1.PermissionCatalogPublish, ""); err != nil {
			return nil, err
		}
		publishAuthorized = true
	}
	result, err := s.catalog.SaveProductOneStop(ctx, r, s.inventory, func(ctx context.Context) error {
		if publishAuthorized {
			return nil
		}
		_, _, err := s.authorize(ctx, v1.PermissionCatalogPublish, "")
		return err
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, domain.PublicError(err)
	}
	return result, nil
}

// DuplicateProduct 复制获准访问的商品及其全部有效规格为新草稿。
func (s *Server) DuplicateProduct(ctx context.Context, r *v1.DuplicateProductRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.DuplicateProduct(ctx, r)
	return result, domain.PublicError(err)
}
