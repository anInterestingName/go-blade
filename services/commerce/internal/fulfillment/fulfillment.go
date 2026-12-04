// Package fulfillment 在兑换事务内形成不可变逐份交付，本人读取只使用已分配事实。
package fulfillment

import (
	"context"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
)

// Complete 同事务出售已锁卡密或创建FILE权益，返回失败由外层整体回滚。
func Complete(ctx context.Context, s *domain.Session, o model.Order, item model.OrderItem, cards []model.Card) error {
	if item.DeliveryType == model.DeliveryCard {
		if len(cards) != int(item.Quantity) {
			return domain.Fail(xerr.CommerceStockInsufficient)
		}
		for j, c := range cards {
			if err := inventory.Sell(ctx, s, c, item.ID); err != nil {
				return err
			}
			d := model.Delivery{OrderItemID: item.ID, UnitNo: int32(j + 1), DeliveryType: model.DeliveryCard, CardID: &c.ID}
			if err := s.Insert(ctx, &d); err != nil {
				return err
			}
		}
		return nil
	}
	if item.DeliveryType != model.DeliveryFile || item.ProductAssetID == nil || item.Quantity != 1 {
		return domain.Invalid()
	}
	e := model.Entitlement{ID: snowflake.NextID(), BuyerID: o.BuyerID, BuyerDeptID: o.BuyerDeptID, OrderItemID: item.ID, ProductAssetID: *item.ProductAssetID}
	if err := s.Insert(ctx, &e); err != nil {
		return err
	}
	d := model.Delivery{OrderItemID: item.ID, UnitNo: 1, DeliveryType: model.DeliveryFile, EntitlementID: &e.ID}
	return s.Insert(ctx, &d)
}
