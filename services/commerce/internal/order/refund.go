// Package order 从原结算关联的积分账本读取退款结果。
package order

import (
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
)

func refundedOrders(s *domain.Session, ids []snowflake.ID) (map[snowflake.ID]bool, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var refunded []snowflake.ID
	err := s.Table("settlement").Where("order_id IN ?", ids).Where(`(
		(blade_commerce_settlement.amount = 0 AND blade_commerce_settlement.asset_entry_id IS NULL AND EXISTS (
			SELECT 1 FROM blade_commerce_fulfillment_task t
			WHERE t.tenant_id = blade_commerce_settlement.tenant_id AND t.order_id = blade_commerce_settlement.order_id
			AND t.state = 4 AND t.next_attempt IS NULL
		))
		OR EXISTS (
			SELECT 1 FROM blade_commerce_fulfillment_task t
			JOIN blade_commerce_asset_entry e ON e.tenant_id = t.tenant_id AND e.source_id = t.id
			WHERE t.tenant_id = blade_commerce_settlement.tenant_id AND t.order_id = blade_commerce_settlement.order_id
			AND e.source_type = 'REVERSAL' AND e.reversal_of_id = blade_commerce_settlement.asset_entry_id
			AND e.delta = blade_commerce_settlement.amount
		)
	)`).Pluck("order_id", &refunded).Error
	if err != nil {
		return nil, err
	}
	byOrder := make(map[snowflake.ID]bool, len(refunded))
	for _, id := range refunded {
		byOrder[id] = true
	}
	return byOrder, nil
}

func refundStatus(refunded bool) string {
	if refunded {
		return "REFUNDED"
	}
	return "REFUND_PENDING"
}
