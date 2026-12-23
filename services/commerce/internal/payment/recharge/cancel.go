package recharge

import (
	"context"
	"time"

	"github.com/go-blade/api/events"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/promo"
)

// CancelMine 校验买家本人订单归属，先向支付渠道确认未收款并关单，再在本地事务按固定锁序置为 CLOSED/CANCELLED 并释放优惠码预占。
func (s Service) CancelMine(ctx context.Context, rawID string) (*v1.RechargeOrder, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	rechargeID, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}

	var row orderRow
	if err := orderQuery(session).Where("r.id = ? AND r.buyer_id = ? AND r.order_scene = ?", rechargeID, session.Actor.UserID, model.OrderSceneRecharge).Take(&row).Error; err != nil {
		return nil, err
	}
	switch row.PaymentState {
	case "PAID":
		return nil, domain.Fail(xerr.CommerceConflict)
	case "CLOSED":
		// 幂等返回；如仍存在滞留 RESERVED 预占则补做释放。
		if row.PromoUsageID != nil {
			_ = s.closeAndReleaseLocally(ctx, session, rechargeID, session.Actor.UserID)
		}
		return row.view(), nil
	case "CREATED", "UNKNOWN", "PENDING":
	default:
		return nil, domain.Fail(xerr.CommerceConflict)
	}

	// 事务外先调用渠道 QueryPayment 确认未实收；若已实收立即走 confirmPaid 并返回 48205 冲突提示。
	route, err := s.Configuration.ReadMerchantCredential(ctx, session, row.MerchantID, 0)
	if err != nil {
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
	adapter, err := s.adapter(route)
	if err != nil {
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
	fact, err := adapter.QueryPayment(ctx, row.MerchantOrderNo)
	if err != nil {
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
	if fact.OrderNo != "" && fact.OrderNo != row.MerchantOrderNo {
		return nil, domain.Fail(xerr.CommerceUnavailable)
	}
	if fact.State == channel.PaymentPaid {
		sysCtx, sysSession := s.systemSession(ctx)
		_ = s.confirmPaidAndTrigger(sysCtx, sysSession, row, route, fact)
		return nil, domain.Fail(xerr.CommerceConflict)
	}
	// 对支持上游关单的渠道（非易支付 V1；易支付 V2 尝试关单，若网关降级返回 PaymentPending 则返回 48205 冲突）执行上游关单。
	if fact.State == channel.PaymentPending && row.Channel != channel.Epay {
		closeState, closeErr := adapter.ClosePayment(ctx, row.MerchantOrderNo)
		if closeErr != nil {
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
		if closeState != channel.PaymentClosed && closeState != channel.PaymentNotFound {
			return nil, domain.Fail(xerr.CommerceConflict)
		}
	}

	if err := s.closeAndReleaseLocally(ctx, session, rechargeID, session.Actor.UserID); err != nil {
		return nil, err
	}

	var updated orderRow
	if err := orderQuery(session).Where("r.id = ? AND r.buyer_id = ? AND r.order_scene = ?", rechargeID, session.Actor.UserID, model.OrderSceneRecharge).Take(&updated).Error; err != nil {
		return nil, err
	}
	return updated.view(), nil
}

// closeAndReleaseLocally 按固定锁序（recharge_order → payment_order → promo_usage → promo_campaign → promo_code）关闭支付单并释放优惠码预占。
func (s Service) closeAndReleaseLocally(ctx context.Context, session *domain.Session, rechargeID snowflake.ID, buyerID int64) error {
	var pending []paymentUpdatedDispatch
	err := session.Transaction(ctx, func(tx *domain.Session) error {
		pending = nil
		var order struct {
			ID           snowflake.ID
			BuyerID      int64
			CreditState  string
			PromoUsageID *snowflake.ID
		}
		if err := domain.Lock(tx.Live("recharge_order").Where("id = ? AND buyer_id = ?", rechargeID, buyerID)).
			Select("id, buyer_id, credit_state, promo_usage_id").Take(&order).Error; err != nil {
			return err
		}
		var payment struct {
			ID    snowflake.ID
			State string
		}
		if err := domain.Lock(tx.Table("payment_order").Where("recharge_id = ?", order.ID)).
			Select("id, state").Take(&payment).Error; err != nil {
			return err
		}
		if payment.State == "PAID" {
			return domain.Fail(xerr.CommerceConflict)
		}

		now := domain.Now()
		transitioned := false
		if payment.State != "CLOSED" {
			if err := tx.Table("payment_order").Where("id = ?", payment.ID).Updates(map[string]any{
				"state":          "CLOSED",
				"checkout_kind":  nil,
				"checkout_value": nil,
				"next_check_at":  nil,
				"update_time":    now,
			}).Error; err != nil {
				return err
			}
			transitioned = true
		}
		if order.CreditState == "UNPAID" {
			if err := tx.Live("recharge_order").Where("id = ?", order.ID).Updates(tx.Updates(map[string]any{
				"credit_state": "CANCELLED",
			})).Error; err != nil {
				return err
			}
			transitioned = true
		}
		if order.PromoUsageID != nil {
			if _, err := promo.ReleaseUsage(tx, *order.PromoUsageID, promo.ReleaseReasonBuyerCancelled, now); err != nil {
				return err
			}
		}
		if transitioned {
			if dispatch, ok := publishPaymentUpdatedInTx(ctx, s.EventPublisher, tx, events.PaymentUpdatedEvent{
				TenantID:    tx.Tenant,
				BuyerID:     events.ID(order.BuyerID),
				BizType:     PaymentEventBizTypeRecharge,
				BizID:       events.ID(order.ID),
				State:       "CLOSED",
				CreditState: "CANCELLED",
				UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
			}); ok {
				pending = append(pending, dispatch)
			}
		}
		return nil
	})
	if err == nil && len(pending) > 0 {
		s.EventPublisher.flushAfterCommit(ctx, pending...)
	}
	return err
}
