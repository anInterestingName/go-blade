// Package persistence 检查关联对象的租户、删除状态和业务关系。
package persistence

import (
	"context"
	"reflect"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/model"
)

// reference 使用原生 SQL，因此明确添加租户及适用的删除条件；不假定插件保护 Raw。
func (s *Store) reference(ctx context.Context, id snowflake.ID, dest any) error {
	table, ok := tableName(dest)
	if !ok || id <= 0 {
		return ErrReference
	}
	query := "SELECT * FROM " + table + " WHERE tenant_id = ? AND id = ?"
	lock := ""
	switch s.db.Dialector.Name() {
	case database.DriverPostgres:
		lock = " FOR UPDATE"
	}
	if reflect.ValueOf(dest).Elem().FieldByName("IsDeleted").IsValid() {
		query += " AND is_deleted = 0"
	}
	if _, catalog := catalogTable(dest); catalog {
		scope, args, err := catalogScope(ctx, "")
		if err != nil {
			return err
		}
		query += " AND " + scope
		values := append([]any{s.operatingTenant, id}, args...)
		r := s.db.WithContext(ctx).Raw(query+lock, values...).Scan(dest)
		if r.Error != nil {
			return r.Error
		}
		if r.RowsAffected != 1 {
			return ErrReference
		}
		return nil
	}
	r := s.db.WithContext(ctx).Raw(query+lock, s.operatingTenant, id).Scan(dest)
	if r.Error != nil {
		return r.Error
	}
	if r.RowsAffected != 1 {
		return ErrReference
	}
	return nil
}

func (s *Store) skuParent(ctx context.Context, id snowflake.ID) (*model.SKU, *model.Product, error) {
	var sku model.SKU
	// 先无锁定位不可修改的父 ID，再按商品、SKU 的固定顺序加锁。
	if err := s.GetCatalog(ctx, id, &sku); err != nil {
		return nil, nil, err
	}
	var product model.Product
	if err := s.reference(ctx, sku.ProductID, &product); err != nil {
		return nil, nil, err
	}
	if err := s.reference(ctx, id, &sku); err != nil {
		return nil, nil, err
	}
	return &sku, &product, nil
}

func (s *Store) checkReferences(ctx context.Context, entity any) error {
	switch e := entity.(type) {
	case *model.Category:
		if e.ParentID != nil {
			if *e.ParentID == e.ID {
				return ErrReference
			}
			var parent model.Category
			if err := s.reference(ctx, *e.ParentID, &parent); err != nil {
				return err
			}
			if parent.Status != model.CategoryEnabled {
				return ErrReference
			}
		}
	case *model.Product:
		var category model.Category
		if err := s.reference(ctx, e.CategoryID, &category); err != nil {
			return err
		}
		if category.Status != model.CategoryEnabled {
			return ErrReference
		}
	case *model.SKU:
		var parent model.Product
		return s.reference(ctx, e.ProductID, &parent)
	case *model.ProductAsset:
		_, product, err := s.skuParent(ctx, e.SKUID)
		if err != nil {
			return err
		}
		if product.DeliveryType != model.DeliveryFile {
			return ErrReference
		}
	case *model.CardBatch:
		_, product, err := s.skuParent(ctx, e.SKUID)
		if err != nil {
			return err
		}
		if product.DeliveryType != model.DeliveryCard {
			return ErrReference
		}
	case *model.Card:
		_, product, err := s.skuParent(ctx, e.SKUID)
		if err != nil {
			return err
		}
		if product.DeliveryType != model.DeliveryCard {
			return ErrReference
		}
		var batch model.CardBatch
		if err := s.reference(ctx, e.BatchID, &batch); err != nil {
			return err
		}
		if batch.SKUID != e.SKUID {
			return ErrReference
		}
	case *model.Order:
		if e.CreditSourceOrderID != nil {
			var srcOrder model.Order
			if err := s.reference(ctx, *e.CreditSourceOrderID, &srcOrder); err != nil {
				return err
			}
			if srcOrder.BuyerID != e.BuyerID {
				return ErrReference
			}
		}
	case *model.OrderItem:
		var order model.Order
		if err := s.reference(ctx, e.OrderID, &order); err != nil {
			return err
		}
		sku, product, err := s.skuParent(ctx, e.SKUID)
		if err != nil {
			return err
		}
		if sku.ProductID != e.ProductID || product.DeliveryType != e.DeliveryType {
			return ErrReference
		}
		if e.ProductAssetID != nil {
			var asset model.ProductAsset
			if err := s.reference(ctx, *e.ProductAssetID, &asset); err != nil {
				return err
			}
			if asset.SKUID != e.SKUID {
				return ErrReference
			}
		}
	case *model.AssetEntry:
		var account model.AssetAccount
		if err := s.reference(ctx, e.AccountID, &account); err != nil {
			return err
		}
		if e.ReversalOfID != nil {
			var original model.AssetEntry
			if err := s.reference(ctx, *e.ReversalOfID, &original); err != nil {
				return err
			}
			if original.AccountID != e.AccountID || original.SourceType != "MANUAL" {
				return ErrReference
			}
		}
	case *model.Settlement:
		var order model.Order
		if err := s.reference(ctx, e.OrderID, &order); err != nil {
			return err
		}
		if e.AssetEntryID == nil {
			if !(e.Amount == 0 && order.TotalPoints == 0 && order.VPNChangeAction == "upgrade" && order.CreditPoints == order.OriginalPoints && order.OriginalPoints > 0) {
				return ErrReference
			}
			return nil
		}
		if *e.AssetEntryID <= 0 {
			return ErrReference
		}
		// JOIN 每张表都带显式租户；账户仍必须未删除，扣款来源必须对应本订单。
		var count int64
		err := s.db.WithContext(ctx).Raw(`SELECT COUNT(*) FROM blade_commerce_asset_entry e
		JOIN blade_commerce_asset_account a ON a.id = e.account_id AND a.tenant_id = e.tenant_id
		WHERE e.tenant_id = ? AND a.tenant_id = ? AND a.is_deleted = 0 AND e.id = ?
		AND a.owner_id = ? AND e.source_type = 'REDEMPTION' AND e.source_id = ?`, s.operatingTenant, s.operatingTenant, *e.AssetEntryID, order.BuyerID, e.OrderID).Scan(&count).Error
		if err != nil {
			return err
		}
		if count != 1 {
			return ErrReference
		}
	case *model.UpgradeQuote:
		sku, product, err := s.skuParent(ctx, e.SKUID)
		if err != nil {
			return err
		}
		if sku.ProductID != e.ProductID || product.DeliveryType != model.DeliveryService {
			return ErrReference
		}
		if e.SourceOrderID > 0 {
			var srcOrder model.Order
			if err := s.reference(ctx, e.SourceOrderID, &srcOrder); err != nil {
				return err
			}
			if srcOrder.BuyerID != e.BuyerID {
				return ErrReference
			}
		}
		if e.ConsumedOrderID != nil {
			var ord model.Order
			if err := s.reference(ctx, *e.ConsumedOrderID, &ord); err != nil {
				return err
			}
			if ord.BuyerID != e.BuyerID {
				return ErrReference
			}
		}
	case *model.Entitlement:
		var item model.OrderItem
		if err := s.reference(ctx, e.OrderItemID, &item); err != nil {
			return err
		}
		var order model.Order
		if err := s.reference(ctx, item.OrderID, &order); err != nil {
			return err
		}
		if item.DeliveryType != model.DeliveryFile || item.ProductAssetID == nil || *item.ProductAssetID != e.ProductAssetID || order.BuyerID != e.BuyerID || order.BuyerDeptID != e.BuyerDeptID {
			return ErrReference
		}
	case *model.Delivery:
		var item model.OrderItem
		if err := s.reference(ctx, e.OrderItemID, &item); err != nil {
			return err
		}
		if item.DeliveryType != e.DeliveryType {
			return ErrReference
		}
		if e.CardID != nil {
			var card model.Card
			if err := s.reference(ctx, *e.CardID, &card); err != nil {
				return err
			}
			if card.OrderItemID == nil || *card.OrderItemID != e.OrderItemID || card.Status != model.CardSold || card.SKUID != item.SKUID {
				return ErrReference
			}
		}
		if e.EntitlementID != nil {
			var entitlement model.Entitlement
			if err := s.reference(ctx, *e.EntitlementID, &entitlement); err != nil {
				return err
			}
			if entitlement.OrderItemID != e.OrderItemID {
				return ErrReference
			}
		}
	case *model.Request:
		if (e.Operation == "REDEEM" && e.ResultType != "ORDER") || ((e.Operation == "ADJUST" || e.Operation == "REVERSE") && e.ResultType != "ENTRY") || (e.Operation == "IMPORT_CARDS" && e.ResultType != "BATCH") {
			return ErrInvalidWrite
		}
	}
	return nil
}
