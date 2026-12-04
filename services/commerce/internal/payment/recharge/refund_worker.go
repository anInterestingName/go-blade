// Package recharge 执行持久退款任务及明确失败后的积分恢复。
package recharge

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/zeromicro/go-zero/core/logx"
	"gorm.io/gorm"
)

func dueRefunds(session *domain.Session) *gorm.DB {
	return session.Table("payment_refund").Where("state IN ('PENDING','UNKNOWN','RESTORE_PENDING')")
}

func refundBackoff(elapsed time.Duration) time.Duration {
	switch {
	case elapsed < 5*time.Minute:
		return checkLeaseDuration
	case elapsed < 30*time.Minute:
		return 2 * time.Minute
	case elapsed < 2*time.Hour:
		return 10 * time.Minute
	case elapsed < 24*time.Hour:
		return 30 * time.Minute
	default:
		return time.Hour
	}
}

func markRefundUnknown(session *domain.Session, id snowflake.ID, lease, createTime time.Time) error {
	checkNow := domain.Now()
	elapsed := time.Duration(0)
	if !createTime.IsZero() {
		elapsed = checkNow.Sub(createTime)
	}
	nextAt := checkNow.Add(refundBackoff(elapsed))
	return session.Table("payment_refund").Where("id = ? AND next_check_at = ?", id, lease).
		Updates(session.Updates(map[string]any{
			"state":         "UNKNOWN",
			"failure_code":  "CHANNEL_UNCONFIRMED",
			"next_check_at": nextAt,
		})).Error
}

func (s Service) runRefundBatch(ctx context.Context, session *domain.Session) {
	var ids []snowflake.ID
	if err := dueRefunds(session).Where("next_check_at <= ?", domain.Now()).
		Order("next_check_at, id").Limit(workBatch).Pluck("id", &ids).Error; err != nil {
		if ctx.Err() == nil {
			logx.WithContext(ctx).Errorw("充值退款待办读取失败", logx.Field("reason", errorCategory(err)))
		}
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if err := s.processRefund(ctx, session, id); err != nil && ctx.Err() == nil {
			logx.WithContext(ctx).Errorw("充值退款待重试", logx.Field("refund_id", id.String()), logx.Field("reason", errorCategory(err)))
		}
	}
}

func (s Service) processRefund(ctx context.Context, session *domain.Session, id snowflake.ID) error {
	now := domain.Now()
	lease := now.Add(checkLeaseDuration)
	q := dueRefunds(session).Where("id = ? AND next_check_at <= ?", id, now).UpdateColumn("next_check_at", lease)
	if q.Error != nil || q.RowsAffected != 1 {
		return q.Error
	}
	var refund refundRow
	if err := session.Table("payment_refund").Where("id = ? AND next_check_at = ?", id, lease).Take(&refund).Error; err != nil {
		return err
	}
	var order orderRow
	if err := orderQuery(session).Where("p.id = ? AND p.merchant_id = ? AND p.state = 'PAID'", refund.PaymentID, refund.MerchantID).
		Take(&order).Error; err != nil {
		return err
	}
	if refund.State == "RESTORE_PENDING" {
		return restoreRefund(ctx, session, order, refund, lease)
	}
	route, err := s.Configuration.ReadMerchantCredential(ctx, session, order.MerchantID, 0)
	if err != nil {
		return err
	}
	adapter, err := s.adapter(route)
	if err != nil {
		return err
	}
	req := channel.RefundRequest{OrderNo: order.MerchantOrderNo, TradeNo: order.ChannelTradeNo,
		RefundNo: refund.MerchantRefundNo, AmountFen: order.AmountFen, Reason: refund.Reason}
	fact, err := adapter.QueryRefund(ctx, req)
	if err == nil && fact.State == channel.RefundNotFound && fact.OrderNo == req.OrderNo && fact.RefundNo == req.RefundNo {
		fact, err = adapter.Refund(ctx, req)
	}
	if err != nil || !validRefundFact(req, fact) {
		if ctx.Err() == nil {
			reasonErr := err
			if reasonErr == nil {
				reasonErr = channel.ErrMismatch
			}
			logx.WithContext(ctx).Errorw("充值退款渠道结果未确认",
				logx.Field("refund_id", id.String()),
				logx.Field("reason", errorCategory(reasonErr)))
		}
		return markRefundUnknown(session, id, lease, refund.CreateTime)
	}
	switch fact.State {
	case channel.RefundSucceeded:
		return completeRefund(ctx, session, order, refund, lease, fact)
	case channel.RefundFailed:
		if refund.HoldEntryID == nil {
			return restoreRefund(ctx, session, order, refund, lease)
		}
		// 先记录渠道的最终失败。后续故障只重试积分恢复，保留短租约以便解冻后尽快恢复积分。
		result := session.Table("payment_refund").Where("id = ? AND next_check_at = ?", id, lease).
			Updates(session.Updates(map[string]any{"state": "RESTORE_PENDING", "failure_code": "CHANNEL_DECLINED"}))
		if result.Error != nil || result.RowsAffected != 1 {
			return result.Error
		}
		return restoreRefund(ctx, session, order, refund, lease)
	case channel.RefundPending:
		return session.Table("payment_refund").Where("id = ? AND next_check_at = ?", id, lease).
			Updates(session.Updates(map[string]any{"state": "PENDING", "failure_code": ""})).Error
	default:
		return markRefundUnknown(session, id, lease, refund.CreateTime)
	}
}

func validRefundFact(req channel.RefundRequest, fact channel.Refund) bool {
	if fact.OrderNo != req.OrderNo || fact.RefundNo != req.RefundNo ||
		(fact.TradeNo != "" && fact.TradeNo != req.TradeNo) ||
		(fact.Currency != "" && fact.Currency != channel.CNY) ||
		(fact.AmountFen != 0 && fact.AmountFen != req.AmountFen) ||
		len(fact.ChannelNumber) > 128 || strings.TrimSpace(fact.ChannelNumber) != fact.ChannelNumber ||
		strings.ContainsRune(fact.ChannelNumber, 0) {
		return false
	}
	return fact.State != channel.RefundSucceeded ||
		(fact.AmountFen == req.AmountFen && fact.Currency == channel.CNY && !fact.RefundedAt.IsZero())
}

func completeRefund(ctx context.Context, session *domain.Session, order orderRow, refund refundRow, lease time.Time, fact channel.Refund) error {
	return session.Transaction(ctx, func(tx *domain.Session) error {
		if err := lockRecharge(ctx, tx, order.ID, false); err != nil {
			return err
		}
		var number *string
		if fact.ChannelNumber != "" {
			number = &fact.ChannelNumber
		}
		result := tx.Table("payment_refund").Where("id = ? AND next_check_at = ? AND state IN ('PENDING','UNKNOWN')", refund.ID, lease).
			Updates(tx.Updates(map[string]any{"state": "SUCCEEDED", "channel_refund_no": number, "failure_code": "", "next_check_at": nil,
				"refunded_at": fact.RefundedAt.UTC().Truncate(time.Millisecond)}))
		if result.Error != nil || result.RowsAffected != 1 {
			return result.Error
		}
		if refund.HoldEntryID != nil {
			return nil
		}
		credit := tx.Live("recharge_order").Where("id = ? AND credit_state = 'REFUND_HELD'", order.ID).
			Updates(tx.Updates(map[string]any{"credit_state": "CANCELLED", "credit_failure_code": "", "next_credit_at": nil}))
		if credit.Error == nil && credit.RowsAffected != 1 {
			return errors.New("充值退款待到账状态已变化")
		}
		return credit.Error
	})
}

func restoreRefund(ctx context.Context, session *domain.Session, order orderRow, refund refundRow, lease time.Time) error {
	return session.Transaction(ctx, func(tx *domain.Session) error {
		if err := lockRecharge(ctx, tx, order.ID, false); err != nil {
			return err
		}
		var pending refundRow
		q := tx.Table("payment_refund").Where("id = ? AND next_check_at = ?", refund.ID, lease)
		if refund.HoldEntryID == nil {
			q = q.Where("hold_entry_id IS NULL AND state IN ('PENDING','UNKNOWN')")
		} else {
			q = q.Where("state = 'RESTORE_PENDING'")
		}
		// 先在充值锁保护下无锁检查状态，再严格按 recharge_order -> asset_account -> payment_refund 加锁。
		if err := q.Session(&gorm.Session{}).Take(&pending).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		var release *snowflake.ID
		if pending.HoldEntryID != nil {
			entry, err := asset.RestoreRechargeRefund(ctx, tx, pending.ID, *pending.HoldEntryID, order.AccountID, order.BuyerID, order.Points)
			if err != nil {
				return err
			}
			release = &entry.ID
		} else {
			credit := tx.Live("recharge_order").Where("id = ? AND credit_state = 'REFUND_HELD'", order.ID).
				Updates(tx.Updates(map[string]any{"credit_state": "PENDING", "credit_failure_code": "", "next_credit_at": domain.Now()}))
			if credit.Error != nil {
				return credit.Error
			}
			if credit.RowsAffected != 1 {
				return errors.New("充值退款待到账状态已变化")
			}
		}
		if err := domain.Lock(q.Session(&gorm.Session{})).Take(&pending).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		return q.Updates(tx.Updates(map[string]any{"state": "FAILED", "failure_code": "CHANNEL_DECLINED", "release_entry_id": release, "next_check_at": nil})).Error
	})
}
