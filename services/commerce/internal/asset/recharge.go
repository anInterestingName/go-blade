// Package asset 复用积分账本原子变更新增系统充值分录。
package asset

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
)

// CreditRecharge 在已锁定充值订单的事务中按成交快照增加积分。
func CreditRecharge(ctx context.Context, s *domain.Session, rechargeID, accountID, buyerID snowflake.ID, points int64) (*model.AssetEntry, error) {
	if s.Actor.UserID != 0 || jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != s.Tenant || s.Tenant == "" ||
		rechargeID <= 0 || accountID <= 0 || buyerID <= 0 || points <= 0 {
		return nil, domain.Invalid()
	}
	account, err := lockRechargeAccount(s, accountID, buyerID)
	if err != nil {
		return nil, err
	}
	entry := model.AssetEntry{ID: snowflake.NextID(), Delta: points, SourceType: "RECHARGE", SourceID: rechargeID,
		Reason: "积分充值到账", TenantID: s.Tenant, CreateTime: domain.Now()}
	return change(ctx, s, account, entry, func(_ context.Context, e *model.AssetEntry) error {
		return s.DB.Create(e).Error
	})
}

// CreditDirectPay 在已锁定收款单与直付意图的系统事务内写入 DIRECT_PAY 现金入账分录，并返回最新账户快照。
func CreditDirectPay(ctx context.Context, s *domain.Session, rechargeID, accountID, buyerID snowflake.ID, points int64, productName string) (*model.AssetEntry, *model.AssetAccount, error) {
	if s.Actor.UserID != 0 || jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != s.Tenant || s.Tenant == "" ||
		rechargeID <= 0 || accountID <= 0 || buyerID <= 0 || points <= 0 {
		return nil, nil, domain.Invalid()
	}
	account, err := lockRechargeAccount(s, accountID, buyerID)
	if err != nil {
		return nil, nil, err
	}
	reason := formatDirectPayCreditReason(rechargeID, productName)
	entry := model.AssetEntry{
		ID:         snowflake.NextID(),
		Delta:      points,
		SourceType: model.SourceDirectPay,
		SourceID:   rechargeID,
		Reason:     reason,
		TenantID:   s.Tenant,
		CreateTime: domain.Now(),
	}
	written, err := change(ctx, s, account, entry, func(_ context.Context, e *model.AssetEntry) error {
		return s.DB.Create(e).Error
	})
	if err != nil {
		return nil, nil, err
	}
	return written, account, nil
}

// LockAccountByID 在系统事务中按固定账户与买家归属锁定积分账户。
func LockAccountByID(s *domain.Session, accountID, buyerID snowflake.ID) (*model.AssetAccount, error) {
	return lockRechargeAccount(s, accountID, buyerID)
}

func formatDirectPayCreditReason(rechargeID snowflake.ID, productName string) string {
	clean := strings.TrimSpace(productName)
	if clean == "" || !utf8.ValidString(clean) {
		return fmt.Sprintf("商品直付收款入账（收款单：%s）", rechargeID.String())
	}
	runes := []rune(clean)
	if len(runes) > 60 {
		clean = strings.TrimSpace(string(runes[:60]))
	}
	if clean == "" {
		return fmt.Sprintf("商品直付收款入账（收款单：%s）", rechargeID.String())
	}
	return fmt.Sprintf("商品直付收款入账（%s，收款单：%s）", clean, rechargeID.String())
}

// HoldRechargeRefund 占用整笔充值对应的积分，调用方已锁定原充值单。
func HoldRechargeRefund(ctx context.Context, s *domain.Session, refundID, accountID, buyerID snowflake.ID, points int64) (*model.AssetEntry, error) {
	if points <= 0 || refundID <= 0 {
		return nil, domain.Invalid()
	}
	account, err := lockRechargeAccount(s, accountID, buyerID)
	if err != nil {
		return nil, err
	}
	return Change(ctx, s, account, snowflake.NextID(), -points, "REFUND_HOLD", refundID, "充值原路退款占用", nil)
}

// RestoreRechargeRefund 为已明确失败的渠道退款恢复原占用积分。
func RestoreRechargeRefund(ctx context.Context, s *domain.Session, refundID, holdID, accountID, buyerID snowflake.ID, points int64) (*model.AssetEntry, error) {
	if s.Actor.UserID != 0 || jwt.FromClaims(ctx) != nil || tenant.FromTenant(ctx) != s.Tenant || s.Tenant == "" ||
		refundID <= 0 || holdID <= 0 || accountID <= 0 || buyerID <= 0 || points <= 0 {
		return nil, domain.Invalid()
	}
	account, err := lockRechargeAccount(s, accountID, buyerID)
	if err != nil {
		return nil, err
	}
	var hold model.AssetEntry
	if err := s.Table("asset_entry").Where("id = ? AND account_id = ? AND source_type = 'REFUND_HOLD' AND source_id = ? AND delta = ?",
		holdID, accountID, refundID, -points).Take(&hold).Error; err != nil {
		return nil, err
	}
	entry := model.AssetEntry{ID: snowflake.NextID(), Delta: points, SourceType: "REFUND_RELEASE", SourceID: refundID,
		ReversalOfID: &hold.ID, Reason: "充值原路退款失败，积分恢复", TenantID: s.Tenant, CreateTime: domain.Now()}
	return change(ctx, s, account, entry, func(_ context.Context, e *model.AssetEntry) error {
		return s.DB.Create(e).Error
	})
}

// ReleaseRechargeRefund 为买家撤销或运营驳回的充值退款申请释放原占用积分。
func ReleaseRechargeRefund(ctx context.Context, s *domain.Session, refundID, holdID, accountID, buyerID snowflake.ID, points int64, reason string) (*model.AssetEntry, error) {
	if s.Actor.UserID <= 0 || jwt.FromClaims(ctx) == nil || tenant.FromTenant(ctx) != s.Tenant || s.Tenant == "" ||
		refundID <= 0 || holdID <= 0 || accountID <= 0 || buyerID <= 0 || points <= 0 {
		return nil, domain.Invalid()
	}
	if reason == "" {
		reason = "充值退款申请关闭，释放占用积分"
	}
	account, err := lockRechargeAccount(s, accountID, buyerID)
	if err != nil {
		return nil, err
	}
	var hold model.AssetEntry
	if err := s.Table("asset_entry").Where("id = ? AND account_id = ? AND source_type = 'REFUND_HOLD' AND source_id = ? AND delta = ?",
		holdID, accountID, refundID, -points).Take(&hold).Error; err != nil {
		return nil, err
	}
	entry := model.AssetEntry{
		ID:           snowflake.NextID(),
		Delta:        points,
		SourceType:   "REFUND_RELEASE",
		SourceID:     refundID,
		ReversalOfID: &hold.ID,
		Reason:       reason,
		TenantID:     s.Tenant,
		CreateUser:   snowflake.ID(s.Actor.UserID),
		CreateDept:   snowflake.ID(s.Actor.DeptID),
		CreateTime:   domain.Now(),
	}
	return change(ctx, s, account, entry, func(_ context.Context, e *model.AssetEntry) error {
		return s.DB.Create(e).Error
	})
}

func lockRechargeAccount(s *domain.Session, accountID, buyerID snowflake.ID) (*model.AssetAccount, error) {
	var account model.AssetAccount
	err := domain.Lock(s.Live("asset_account").Where("id = ? AND owner_id = ? AND asset_type = ?", accountID, buyerID, model.AssetPoints)).
		Take(&account).Error
	return &account, err
}
