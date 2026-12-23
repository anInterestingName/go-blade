// Package recharge 执行持久退款任务及明确失败后的积分恢复。
package recharge

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/go-blade/api/events"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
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

func (s Service) runRefundBatch(ctx context.Context, session *domain.Session) (bool, error) {
	if isPostgresSession(session) {
		return s.runRefundBatchPG(ctx, session)
	}
	return s.runRefundBatchCAS(ctx, session)
}

func (s Service) runRefundBatchPG(ctx context.Context, session *domain.Session) (bool, error) {
	poll := s.pollSession(ctx, session)
	now := domain.Now()
	lease := now.Add(checkLeaseDuration)
	ids, err := claimDueRefundsPG(poll, now, lease)
	if err != nil {
		if ctx.Err() == nil {
			rechargeWorkerLogger.Error(ctx, "充值退款待办读取失败",
				logger.Event("commerce.refund.worker.scan_failed"),
				logger.String("reason", errorCategory(err)),
			)
		}
		return false, err
	}
	if len(ids) == 0 {
		return false, nil
	}
	var firstErr error
	for _, id := range ids {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		if err := s.processClaimedRefund(ctx, session, id, lease); err != nil && ctx.Err() == nil {
			if firstErr == nil {
				firstErr = err
			}
			rechargeWorkerLogger.Error(ctx, "充值退款待重试",
				logger.Event("commerce.refund.worker.retry_scheduled"),
				logger.String("refund_id", id.String()),
				logger.String("reason", errorCategory(err)),
			)
		}
	}
	return true, firstErr
}

// claimDueRefundsPG 在 PostgreSQL 下一次性原子认领最多 workBatch 条到期退款单并写入 45s 租约，
// 仅更新 next_check_at 而不触碰 state/failure_code，完整保留易支付 V1 UNKNOWN(CHANNEL_SUBMITTED) 防重发屏障；
// 提交释放行锁后再由调用方逐条发起渠道退款或查询。
func claimDueRefundsPG(poll *domain.Session, now, lease time.Time) ([]snowflake.ID, error) {
	var ids []snowflake.ID
	err := poll.DB.Raw(`
WITH candidate AS (
	SELECT id
	FROM blade_commerce_payment_refund
	WHERE tenant_id = ?
	  AND state IN ('PENDING','UNKNOWN','RESTORE_PENDING')
	  AND next_check_at <= ?
	ORDER BY next_check_at, id
	FOR UPDATE SKIP LOCKED
	LIMIT ?
)
UPDATE blade_commerce_payment_refund AS r
SET next_check_at = ?
FROM candidate
WHERE r.id = candidate.id
  AND r.tenant_id = ?
  AND r.state IN ('PENDING','UNKNOWN','RESTORE_PENDING')
RETURNING r.id`,
		poll.Tenant, now, workBatch, lease, poll.Tenant,
	).Scan(&ids).Error
	return ids, err
}

func (s Service) runRefundBatchCAS(ctx context.Context, session *domain.Session) (bool, error) {
	poll := s.pollSession(ctx, session)
	var ids []snowflake.ID
	if err := dueRefunds(poll).Where("next_check_at <= ?", domain.Now()).
		Order("next_check_at, id").Limit(workBatch).Pluck("id", &ids).Error; err != nil {
		if ctx.Err() == nil {
			rechargeWorkerLogger.Error(ctx, "充值退款待办读取失败",
				logger.Event("commerce.refund.worker.scan_failed"),
				logger.String("reason", errorCategory(err)),
			)
		}
		return false, err
	}
	if len(ids) == 0 {
		return false, nil
	}
	var firstErr error
	for _, id := range ids {
		if ctx.Err() != nil {
			return true, ctx.Err()
		}
		if err := s.processRefund(ctx, session, id); err != nil && ctx.Err() == nil {
			if firstErr == nil {
				firstErr = err
			}
			rechargeWorkerLogger.Error(ctx, "充值退款待重试",
				logger.Event("commerce.refund.worker.retry_scheduled"),
				logger.String("refund_id", id.String()),
				logger.String("reason", errorCategory(err)),
			)
		}
	}
	return true, firstErr
}

func (s Service) processRefund(ctx context.Context, session *domain.Session, id snowflake.ID) error {
	now := domain.Now()
	lease := now.Add(checkLeaseDuration)
	q := dueRefunds(session).Where("id = ? AND next_check_at <= ?", id, now).UpdateColumn("next_check_at", lease)
	if q.Error != nil || q.RowsAffected != 1 {
		return q.Error
	}
	return s.processClaimedRefund(ctx, session, id, lease)
}

func (s Service) processClaimedRefund(ctx context.Context, session *domain.Session, id snowflake.ID, lease time.Time) error {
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
	if !channel.SupportsRefundQuery(order.Channel) {
		return s.processRefundWithoutQuery(ctx, session, order, route, refund, lease, adapter, req)
	}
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
			rechargeWorkerLogger.Error(ctx, "充值退款渠道结果未确认",
				logger.Event("commerce.refund.worker.channel_unconfirmed"),
				logger.String("refund_id", id.String()),
				logger.String("reason", errorCategory(reasonErr)),
			)
		}
		return markRefundUnknown(session, id, lease, refund.CreateTime)
	}
	switch fact.State {
	case channel.RefundSucceeded:
		return completeRefundWithPub(ctx, session, order, refund, lease, fact, s.EventPublisher)
	case channel.RefundFailed:
		return declineRefund(ctx, session, order, refund, lease)
	case channel.RefundPending:
		return session.Table("payment_refund").Where("id = ? AND next_check_at = ?", id, lease).
			Updates(session.Updates(map[string]any{"state": "PENDING", "failure_code": ""})).Error
	default:
		return markRefundUnknown(session, id, lease, refund.CreateTime)
	}
}

// processRefundWithoutQuery 为不支持独立退款查询的渠道（如易支付 V1）提供 At-Most-Once 出站防重发屏障。
// 首次提交前先将行条件推进为 UNKNOWN(CHANNEL_SUBMITTED)；任意超时、异常或重启认领到 UNKNOWN 后绝不重发 Refund，
// 仅执行只读 QueryPayment 验证，仍无法确认已退时转入 MANUAL_CONFIRM 等待运营人工核实结案。
func (s Service) processRefundWithoutQuery(
	ctx context.Context,
	session *domain.Session,
	order orderRow,
	route configuration.Route,
	refund refundRow,
	lease time.Time,
	adapter channel.Adapter,
	req channel.RefundRequest,
) error {
	if refund.State == "PENDING" {
		barrier := session.Table("payment_refund").
			Where("id = ? AND state = 'PENDING' AND next_check_at = ?", refund.ID, lease).
			Updates(session.Updates(map[string]any{
				"state":        "UNKNOWN",
				"failure_code": "CHANNEL_SUBMITTED",
			}))
		if barrier.Error != nil {
			return barrier.Error
		}
		if barrier.RowsAffected != 1 {
			return nil
		}
		refund.State = "UNKNOWN"
		refund.FailureCode = "CHANNEL_SUBMITTED"

		fact, err := adapter.Refund(ctx, req)
		if err == nil && validRefundFact(req, fact) {
			switch fact.State {
			case channel.RefundSucceeded:
				return completeRefundWithPub(ctx, session, order, refund, lease, fact, s.EventPublisher)
			case channel.RefundFailed:
				return declineRefund(ctx, session, order, refund, lease)
			}
		}
		if ctx.Err() == nil {
			reasonErr := err
			if reasonErr == nil {
				reasonErr = channel.ErrUnknown
			}
			rechargeWorkerLogger.Error(ctx, "易支付 V1 退款单次提交结果未确认，转只读查单核验",
				logger.Event("commerce.refund.worker.epay_v1_unconfirmed"),
				logger.String("refund_id", refund.ID.String()),
				logger.String("reason", errorCategory(reasonErr)),
			)
		}
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	paymentFact, qErr := adapter.QueryPayment(ctx, order.MerchantOrderNo)
	if qErr == nil &&
		paymentFact.State == channel.PaymentPaid &&
		paymentFact.HasRefund &&
		matchesMerchantIdentity(order, route, paymentFact) &&
		paymentFact.AmountFen == order.AmountFen &&
		paymentFact.Currency == order.Currency &&
		(order.ChannelTradeNo == "" || paymentFact.TradeNo == order.ChannelTradeNo) {
		refundedAt := domain.Now()
		if !paymentFact.PaidAt.IsZero() && paymentFact.PaidAt.After(refundedAt) {
			refundedAt = paymentFact.PaidAt
		}
		fact := channel.Refund{
			OrderNo:    req.OrderNo,
			TradeNo:    order.ChannelTradeNo,
			RefundNo:   req.RefundNo,
			AmountFen:  req.AmountFen,
			Currency:   channel.CNY,
			State:      channel.RefundSucceeded,
			RefundedAt: refundedAt,
		}
		return completeRefundWithPub(ctx, session, order, refund, lease, fact, s.EventPublisher)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if qErr != nil {
		rechargeWorkerLogger.Error(ctx, "易支付 V1 退款异常后只读查单失败，转待人工核实",
			logger.Event("commerce.refund.worker.epay_v1_manual_confirm"),
			logger.String("refund_id", refund.ID.String()),
			logger.String("reason", errorCategory(qErr)),
		)
	}
	res := session.Table("payment_refund").
		Where("id = ? AND state = 'UNKNOWN' AND next_check_at = ?", refund.ID, lease).
		Updates(session.Updates(map[string]any{
			"state":         "MANUAL_CONFIRM",
			"failure_code":  "EPAY_MANUAL_CONFIRM_REQUIRED",
			"next_check_at": nil,
			"revision":      gorm.Expr("revision + 1"),
		}))
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 1 && s.RefundNotifier != nil {
		refund.State = "MANUAL_CONFIRM"
		refund.FailureCode = "EPAY_MANUAL_CONFIRM_REQUIRED"
		refund.NextCheckAt = nil
		refund.Revision++
		view := refund.view(order)
		s.RefundNotifier.NotifyManualConfirmRequired(ctx, refund.ID, order.adminView([]*v1.RechargeRefund{view}), view)
	}
	return nil
}

func declineRefund(ctx context.Context, session *domain.Session, order orderRow, refund refundRow, lease time.Time) error {
	if refund.HoldEntryID == nil {
		return restoreRefund(ctx, session, order, refund, lease)
	}
	// 先记录渠道的最终失败。后续故障只重试积分恢复，保留短租约以便解冻后尽快恢复积分。
	result := session.Table("payment_refund").Where("id = ? AND next_check_at = ?", refund.ID, lease).
		Updates(session.Updates(map[string]any{"state": "RESTORE_PENDING", "failure_code": "CHANNEL_DECLINED"}))
	if result.Error != nil || result.RowsAffected != 1 {
		return result.Error
	}
	return restoreRefund(ctx, session, order, refund, lease)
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
	return completeRefundWithPub(ctx, session, order, refund, lease, fact, nil)
}

func completeRefundWithPub(ctx context.Context, session *domain.Session, order orderRow, refund refundRow, lease time.Time, fact channel.Refund, pub *PaymentEventPublisher) error {
	var pending []paymentUpdatedDispatch
	err := session.Transaction(ctx, func(tx *domain.Session) error {
		pending = nil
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
		if credit.Error != nil {
			return credit.Error
		}
		if dispatch, ok := publishPaymentUpdatedInTx(ctx, pub, tx, events.PaymentUpdatedEvent{
			TenantID:    tx.Tenant,
			BuyerID:     events.ID(order.BuyerID),
			BizType:     PaymentEventBizTypeRecharge,
			BizID:       events.ID(order.ID),
			State:       order.PaymentState,
			CreditState: "CANCELLED",
			UpdatedAt:   domain.Now().UTC().Format(time.RFC3339Nano),
		}); ok {
			pending = append(pending, dispatch)
		}
		return nil
	})
	if err == nil && len(pending) > 0 {
		pub.flushAfterCommit(ctx, pending...)
	}
	return err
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
