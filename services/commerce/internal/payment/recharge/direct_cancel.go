package recharge

import (
	"context"
	"errors"
	"time"

	"github.com/go-blade/api/events"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"gorm.io/gorm"
)

// CancelMyDirectPurchase 校验买家归属后先向渠道查单确认未实收并尝试关单，再同事务关闭支付单、收款单与直付意图。
func (s Service) CancelMyDirectPurchase(ctx context.Context, rawID string) (*v1.DirectPurchase, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	dpID, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}

	var dp model.DirectPurchase
	if err := session.Live("direct_purchase").
		Where("id = ? AND buyer_id = ?", dpID, session.Actor.UserID).
		Take(&dp).Error; err != nil {
		return nil, err
	}

	var row orderRow
	if err := orderQuery(session).
		Where("r.id = ? AND r.buyer_id = ?", dp.RechargeID, session.Actor.UserID).
		Take(&row).Error; err != nil {
		return nil, err
	}

	if dp.IntentState == model.DirectPurchaseStateClosed && row.PaymentState == "CLOSED" {
		return directPurchaseVO(dp, row.ExpiresAt), nil
	}
	if dp.IntentState != model.DirectPurchaseStateUnpaid || row.PaymentState == "PAID" {
		return nil, domain.Fail(xerr.CommerceConflict)
	}

	if row.PaymentState != "CLOSED" {
		route, routeErr := s.Configuration.ReadMerchantCredential(ctx, session, row.MerchantID, 0)
		if routeErr != nil {
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
		adapter, adapterErr := s.adapter(route)
		clear(route.Fields)
		if adapterErr != nil {
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
		fact, queryErr := adapter.QueryPayment(ctx, row.MerchantOrderNo)
		if queryErr != nil {
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
		if fact.OrderNo != row.MerchantOrderNo {
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
		if fact.State == channel.PaymentPaid {
			sysCtx, sysSession := s.systemSession(ctx)
			_ = s.confirmPaidAndTrigger(sysCtx, sysSession, row, route, fact)
			return nil, domain.Fail(xerr.CommerceConflict)
		}
		// 非 EPAY V1 渠道尝试上游关单；EPAY V1 允许先本地关单，若后续收到迟到实收仍可安全恢复至 PAID_PENDING_FULFILL。
		if fact.State == channel.PaymentPending && row.Channel != channel.Epay {
			closeState, closeErr := adapter.ClosePayment(ctx, row.MerchantOrderNo)
			if closeErr != nil {
				return nil, domain.Fail(xerr.CommerceUnavailable)
			}
			if closeState != channel.PaymentClosed && closeState != channel.PaymentNotFound {
				return nil, domain.Fail(xerr.CommerceConflict)
			}
		}
	}

	var (
		updated model.DirectPurchase
		pending []paymentUpdatedDispatch
	)
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		pending = nil
		// 严格遵循全局锁序：recharge_order -> direct_purchase -> payment_order。
		var rec struct {
			ID          snowflake.ID `gorm:"column:id"`
			CreditState string       `gorm:"column:credit_state"`
		}
		if err := domain.Lock(tx.Live("recharge_order").Where("id = ? AND buyer_id = ?", dp.RechargeID, session.Actor.UserID)).
			Select("id, credit_state").
			Take(&rec).Error; err != nil {
			return err
		}
		var lockedDP model.DirectPurchase
		if err := domain.Lock(tx.Live("direct_purchase").Where("id = ? AND buyer_id = ?", dpID, session.Actor.UserID)).
			Take(&lockedDP).Error; err != nil {
			return err
		}
		var pay struct {
			ID    snowflake.ID `gorm:"column:id"`
			State string       `gorm:"column:state"`
		}
		if err := domain.Lock(tx.Table("payment_order").Where("id = ? AND recharge_id = ?", row.PaymentID, dp.RechargeID)).
			Select("id, state").
			Take(&pay).Error; err != nil {
			return err
		}
		if pay.State == "PAID" {
			return domain.Fail(xerr.CommerceConflict)
		}
		if lockedDP.IntentState == model.DirectPurchaseStateClosed && pay.State == "CLOSED" {
			updated = lockedDP
			return nil
		}
		if lockedDP.IntentState != model.DirectPurchaseStateUnpaid {
			return domain.Fail(xerr.CommerceConflict)
		}

		now := domain.Now()
		if err := tx.Table("payment_order").Where("id = ?", pay.ID).Updates(map[string]any{
			"state":          "CLOSED",
			"next_check_at":  nil,
			"checkout_kind":  nil,
			"checkout_value": nil,
			"update_time":    now,
		}).Error; err != nil {
			return err
		}
		if rec.CreditState == "UNPAID" {
			if err := tx.Live("recharge_order").Where("id = ?", rec.ID).Updates(tx.Updates(map[string]any{
				"credit_state": "CANCELLED",
			})).Error; err != nil {
				return err
			}
		}
		if err := tx.Live("direct_purchase").Where("id = ?", lockedDP.ID).Updates(tx.Updates(map[string]any{
			"intent_state": model.DirectPurchaseStateClosed,
		})).Error; err != nil {
			return err
		}
		if dispatch, ok := publishPaymentUpdatedInTx(ctx, s.EventPublisher, tx, events.PaymentUpdatedEvent{
			TenantID:  tx.Tenant,
			BuyerID:   events.ID(lockedDP.BuyerID),
			BizType:   PaymentEventBizTypeDirectPurchase,
			BizID:     events.ID(lockedDP.ID),
			State:     model.DirectPurchaseStateClosed,
			UpdatedAt: now.UTC().Format(time.RFC3339Nano),
		}); ok {
			pending = append(pending, dispatch)
		}
		if err := tx.Live("direct_purchase").Where("id = ?", lockedDP.ID).Take(&updated).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(pending) > 0 {
		s.EventPublisher.flushAfterCommit(ctx, pending...)
	}
	return directPurchaseVO(updated, row.ExpiresAt), nil
}
