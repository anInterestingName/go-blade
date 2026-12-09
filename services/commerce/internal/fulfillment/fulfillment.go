// Package fulfillment 在兑换事务内形成不可变逐份交付，本人读取只使用已分配事实。
package fulfillment

import (
	"context"

	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
)

// Complete 同事务批量出售已锁卡密或创建FILE权益，返回失败由外层整体回滚。
func Complete(ctx context.Context, s *domain.Session, o model.Order, item model.OrderItem, cards []model.Card) error {
	if item.DeliveryType == model.DeliveryCard {
		if item.Quantity <= 0 {
			return domain.Invalid()
		}
		if len(cards) != int(item.Quantity) {
			return domain.Fail(xerr.CommerceStockInsufficient)
		}
		cardIDs := make([]snowflake.ID, len(cards))
		deliveries := make([]model.Delivery, len(cards))
		for j, c := range cards {
			if c.SKUID != item.SKUID {
				return domain.Fail(xerr.CommerceConflict)
			}
			cardIDs[j] = c.ID
			deliveries[j] = model.Delivery{
				OrderItemID:  item.ID,
				UnitNo:       int32(j + 1),
				DeliveryType: model.DeliveryCard,
				CardID:       &cards[j].ID,
			}
		}
		if err := inventory.SellBatch(ctx, s, cardIDs, item.ID); err != nil {
			return err
		}
		return persistence.New(s.DB, s.Tenant).CreateDeliveries(ctx, deliveries)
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
