// Package catalog 编排商品批量上下架、批量迁移类目及批量逻辑删除操作。
package catalog

import (
	"context"
	"errors"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxBatchProductItems = 50

type parsedBatchItem struct {
	id             snowflake.ID
	rawID          string
	rawLockVersion string
}

func parseBatchItems(items []*v1.BatchVersionedItem) ([]parsedBatchItem, error) {
	if len(items) < 1 || len(items) > maxBatchProductItems {
		return nil, domain.Invalid()
	}
	parsed := make([]parsedBatchItem, 0, len(items))
	seen := make(map[snowflake.ID]bool, len(items))
	for _, item := range items {
		if item == nil {
			return nil, domain.Invalid()
		}
		id, err := domain.ID(item.Id)
		if err != nil {
			return nil, err
		}
		if seen[id] {
			return nil, domain.Invalid()
		}
		if _, err := version(item.LockVersion); err != nil {
			return nil, err
		}
		seen[id] = true
		parsed = append(parsed, parsedBatchItem{
			id:             id,
			rawID:          id.String(),
			rawLockVersion: item.LockVersion,
		})
	}
	return parsed, nil
}

func batchProductFailure(id string, err error) *v1.BatchProductFailure {
	st := status.Convert(domain.PublicError(err))
	if code, msg, ok := xerr.ParseGrpcBizError(st.Message()); ok {
		if msg == "" {
			msg = xerr.MapErrMsg(code)
		}
		return &v1.BatchProductFailure{Id: id, Code: int32(code), Message: msg}
	}
	switch st.Code() {
	case codes.InvalidArgument:
		return &v1.BatchProductFailure{Id: id, Code: xerr.RequestParamError, Message: xerr.MapErrMsg(xerr.RequestParamError)}
	case codes.NotFound:
		return &v1.BatchProductFailure{Id: id, Code: xerr.CommerceNotFound, Message: xerr.MapErrMsg(xerr.CommerceNotFound)}
	case codes.PermissionDenied:
		return &v1.BatchProductFailure{Id: id, Code: xerr.Forbidden, Message: xerr.MapErrMsg(xerr.Forbidden)}
	case codes.Unauthenticated:
		return &v1.BatchProductFailure{Id: id, Code: xerr.Unauthorized, Message: xerr.MapErrMsg(xerr.Unauthorized)}
	default:
		return &v1.BatchProductFailure{Id: id, Code: xerr.ServerCommonError, Message: "商城操作失败，请稍后重试"}
	}
}

// BatchSetProductStatus 在独立事务中逐条校验权限范围、版本与上架条件并批量更新商品状态。
func (c Service) BatchSetProductStatus(ctx context.Context, r *v1.BatchSetProductStatusRequest) (*v1.BatchProductMutationResult, error) {
	if r == nil || (r.Status != int32(model.ProductPublished) && r.Status != int32(model.ProductUnpublished)) {
		return nil, domain.Invalid()
	}
	items, err := parseBatchItems(r.Items)
	if err != nil {
		return nil, err
	}
	if _, err := domain.Open(ctx, c.DB, c.Tenant); err != nil {
		return nil, err
	}
	res := &v1.BatchProductMutationResult{
		SucceededIds: make([]string, 0, len(items)),
		Failures:     make([]*v1.BatchProductFailure, 0),
	}
	for _, item := range items {
		_, err := c.SetProductStatus(ctx, &v1.SetProductStatusRequest{
			Id:          item.rawID,
			Status:      r.Status,
			LockVersion: item.rawLockVersion,
		})
		if err != nil {
			res.FailedCount++
			res.Failures = append(res.Failures, batchProductFailure(item.rawID, err))
			continue
		}
		res.SucceededCount++
		res.SucceededIds = append(res.SucceededIds, item.rawID)
	}
	return res, nil
}

// BatchMoveProductCategory 校验目标类目后逐条在独立事务中执行并发版本校验、类目迁移与修订号推进。
func (c Service) BatchMoveProductCategory(ctx context.Context, r *v1.BatchMoveProductCategoryRequest) (*v1.BatchProductMutationResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	targetCategoryID, err := domain.ID(r.CategoryId)
	if err != nil {
		return nil, err
	}
	items, err := parseBatchItems(r.Items)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	var targetCategory model.Category
	if err := domain.CatalogScope(ctx, s.Live("category")).Where("id = ? AND status = 1", targetCategoryID).Take(&targetCategory).Error; err != nil {
		return nil, err
	}
	res := &v1.BatchProductMutationResult{
		SucceededIds: make([]string, 0, len(items)),
		Failures:     make([]*v1.BatchProductFailure, 0),
	}
	for _, item := range items {
		err := s.Transaction(ctx, func(tx *domain.Session) error {
			var row model.Product
			if err := domain.Lock(domain.CatalogScope(ctx, tx.Live("product")).Where("id = ?", item.id)).Take(&row).Error; err != nil {
				return err
			}
			if err := checkCAS(row.LockVersion, item.rawLockVersion); err != nil {
				return err
			}
			var cat model.Category
			if err := domain.Lock(domain.CatalogScope(ctx, tx.Live("category")).Where("id = ? AND status = 1", targetCategoryID)).Take(&cat).Error; err != nil {
				return err
			}
			row.CategoryID = targetCategoryID
			if err := persistence.New(tx.DB, tx.Tenant).UpdateCatalog(ctx, &row); err != nil {
				return err
			}
			return BumpSKUs(ctx, tx, row.ID)
		})
		if err != nil {
			res.FailedCount++
			res.Failures = append(res.Failures, batchProductFailure(item.rawID, err))
			continue
		}
		res.SucceededCount++
		res.SucceededIds = append(res.SucceededIds, item.rawID)
	}
	return res, nil
}

// BatchDeleteProducts 在独立事务中逐条校验版本、非上架状态与无引用约束并批量逻辑删除商品。
func (c Service) BatchDeleteProducts(ctx context.Context, r *v1.BatchDeleteProductsRequest) (*v1.BatchProductMutationResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	items, err := parseBatchItems(r.Items)
	if err != nil {
		return nil, err
	}
	s, err := domain.Open(ctx, c.DB, c.Tenant)
	if err != nil {
		return nil, err
	}
	res := &v1.BatchProductMutationResult{
		SucceededIds: make([]string, 0, len(items)),
		Failures:     make([]*v1.BatchProductFailure, 0),
	}
	for _, item := range items {
		err := s.Transaction(ctx, func(tx *domain.Session) error {
			var row model.Product
			if err := domain.Lock(domain.CatalogScope(ctx, tx.Live("product")).Where("id = ?", item.id)).Take(&row).Error; err != nil {
				return err
			}
			if err := checkCAS(row.LockVersion, item.rawLockVersion); err != nil {
				return err
			}
			if row.Status == model.ProductPublished {
				return domain.Fail(xerr.CommerceDeleteForbidden)
			}
			err := persistence.New(tx.DB, tx.Tenant).DeleteCatalog(ctx, &model.Product{
				ID:          row.ID,
				TenantID:    tx.Tenant,
				LockVersion: row.LockVersion,
			})
			if errors.Is(err, persistence.ErrReference) {
				return domain.Fail(xerr.CommerceDeleteForbidden)
			}
			return err
		})
		if err != nil {
			res.FailedCount++
			res.Failures = append(res.Failures, batchProductFailure(item.rawID, err))
			continue
		}
		res.SucceededCount++
		res.SucceededIds = append(res.SucceededIds, item.rawID)
	}
	return res, nil
}
