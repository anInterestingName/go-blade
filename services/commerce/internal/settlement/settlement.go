// Package settlement 记录与真实积分账本一一对应的不可变结算事实。
package settlement

import (
	"context"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

// Record 在调用者事务内写入POINT单位积分结算，不能单独标记订单已支付。
// 0 元全额折抵升级单时 e 为 nil，写入 Amount=0 且 AssetEntryID=nil。
func Record(ctx context.Context, s *domain.Session, o model.Order, e *model.AssetEntry) (*model.Settlement, error) {
	var entryID *snowflake.ID
	if e != nil && e.ID > 0 {
		id := e.ID
		entryID = &id
	}
	r := model.Settlement{ID: snowflake.NextID(), OrderID: o.ID, Method: model.AssetPoints, Unit: model.UnitPoint, Amount: o.TotalPoints, AssetEntryID: entryID}
	if err := s.Insert(ctx, &r); err != nil {
		return nil, err
	}
	return &r, nil
}
