// Package settlement 记录与真实积分账本一一对应的不可变结算事实。
package settlement

import (
	"context"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

// Record 在调用者事务内写入POINT单位积分结算，不能单独标记订单已支付。
func Record(ctx context.Context, s *domain.Session, o model.Order, e model.AssetEntry) (*model.Settlement, error) {
	r := model.Settlement{ID: snowflake.NextID(), OrderID: o.ID, Method: model.AssetPoints, Unit: model.UnitPoint, Amount: o.TotalPoints, AssetEntryID: e.ID}
	if err := s.Insert(ctx, &r); err != nil {
		return nil, err
	}
	return &r, nil
}
