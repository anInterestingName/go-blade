// Package asset 通过商城账本原路退还确认未交付的兑换积分。
package asset

import (
	"context"
	"errors"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

// RefundFulfillment 为已持有任务租约的后台事务按原扣款整笔退款。
func RefundFulfillment(ctx context.Context, s *domain.Session, task model.FulfillmentTask) error {
	if s.Actor.UserID != 0 || jwt.FromClaims(ctx) != nil || s.Tenant == "" || task.TenantID != s.Tenant || tenant.FromTenant(ctx) != s.Tenant {
		return errors.New("商城积分退款需要同租户系统身份")
	}
	var settled model.Settlement
	if err := s.Table("settlement").Where("order_id = ? AND method = ? AND unit = ?", task.OrderID, model.AssetPoints, model.UnitPoint).Take(&settled).Error; err != nil {
		return err
	}
	if settled.Amount == 0 && settled.AssetEntryID == nil {
		var ord model.Order
		if err := s.Live("order").Select("id, total_points, original_points, credit_points, vpn_change_action").Where("id = ? AND buyer_id = ?", task.OrderID, task.BuyerID).Take(&ord).Error; err != nil {
			return err
		}
		if ord.TotalPoints == 0 && ord.VPNChangeAction == "upgrade" && ord.CreditPoints == ord.OriginalPoints && ord.OriginalPoints > 0 {
			// 0 实付全额折抵升档单无 REDEMPTION 扣款流水，无需写冲正流水。
			return nil
		}
		return errors.New("商城退款的原结算积分无效")
	}
	if settled.Amount <= 0 || settled.AssetEntryID == nil || *settled.AssetEntryID <= 0 {
		return errors.New("商城退款的原结算积分无效")
	}
	var debit model.AssetEntry
	if err := s.Table("asset_entry").Where("id = ? AND source_type = 'REDEMPTION' AND source_id = ? AND delta = ?", *settled.AssetEntryID, task.OrderID, -settled.Amount).Take(&debit).Error; err != nil {
		return err
	}
	var account model.AssetAccount
	if err := domain.Lock(s.Live("asset_account").Where("id = ? AND owner_id = ? AND asset_type = ?", debit.AccountID, task.BuyerID, model.AssetPoints)).Take(&account).Error; err != nil {
		return err
	}
	var reversal model.AssetEntry
	err := s.Table("asset_entry").Where("reversal_of_id = ?", debit.ID).Take(&reversal).Error
	if err == nil {
		if reversal.SourceType == "REVERSAL" && reversal.SourceID == task.ID && reversal.AccountID == account.ID && reversal.Delta == settled.Amount {
			return nil
		}
		return errors.New("商城退款与原扣款的已有冲正冲突")
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	entry := model.AssetEntry{
		ID: snowflake.NextID(), Delta: settled.Amount, SourceType: "REVERSAL", SourceID: task.ID,
		Reason: "兑换履约失败，积分原路退还", ReversalOfID: &debit.ID, TenantID: s.Tenant, CreateTime: domain.Now(),
	}
	_, err = change(ctx, s, &account, entry, func(_ context.Context, e *model.AssetEntry) error {
		return s.DB.Create(e).Error
	})
	return err
}
