// Package recharge 以原渠道和积分占用管理整笔充值退款。
package recharge

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

type refundRow struct {
	ID, PaymentID, MerchantID             snowflake.ID
	HoldEntryID, ReleaseEntryID           *snowflake.ID
	RequestID, Reason, State, FailureCode string
	MerchantRefundNo, ChannelRefundNo     string
	InitiatorType, HoldMode, ReviewNote   string
	ManualResolutionNote                  string
	Revision                              int64
	ReviewedBy, ManualResolvedBy          *snowflake.ID
	RefundedAt, NextCheckAt               *time.Time
	ReviewedAt, CancelledAt               *time.Time
	ManualResolvedAt                      *time.Time
	CreateTime                            time.Time
}

// Refund 以退款权限限定的数据范围占用积分并持久化原路退款任务。
func (s Service) Refund(ctx context.Context, req *v1.RefundRechargeRequest) (*v1.RechargeRefund, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	id, err := domain.ID(req.GetRechargeId())
	reason := strings.TrimSpace(req.GetReason())
	if err != nil || !requestIDPattern.MatchString(req.GetRequestId()) || !validNote(reason) {
		return nil, domain.Invalid()
	}
	var order orderRow
	var refund refundRow
	var reserved bool
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		order, refund, reserved = orderRow{}, refundRow{}, false
		if err := lockRecharge(ctx, tx, id, true); err != nil {
			return err
		}
		if err := orderQuery(tx).Where("r.id = ?", id).Take(&order).Error; err != nil {
			return err
		}
		if loadRechargeOrderScene(tx, id) == model.OrderSceneDirectPurchase {
			var dp struct {
				IntentState string        `gorm:"column:intent_state"`
				OrderID     *snowflake.ID `gorm:"column:order_id"`
			}
			dpErr := domain.Lock(tx.Live("direct_purchase").Where("recharge_id = ?", id)).
				Select("intent_state, order_id").Take(&dp).Error
			if errors.Is(dpErr, gorm.ErrRecordNotFound) {
				return domain.Fail(xerr.CommerceDirectOrderRefundBlocked)
			}
			if dpErr != nil {
				return dpErr
			}
			if dp.OrderID != nil && *dp.OrderID > 0 {
				var locked bool
				if err := tx.Live("order").Select("upgrade_credit_locked").Where("id = ?", *dp.OrderID).Scan(&locked).Error; err != nil {
					return err
				}
				if locked {
					return domain.Fail(xerr.CommerceUpgradeCreditRefundBlocked)
				}
			}
			if dp.IntentState != model.DirectPurchaseStateFallbackCredited {
				return domain.Fail(xerr.CommerceDirectOrderRefundBlocked)
			}
		}
		if order.PaymentState != "PAID" {
			return domain.Fail(xerr.CommerceConflict)
		}
		q := tx.Table("payment_refund").Where("payment_id = ?", order.PaymentID)
		// 先在充值订单排他锁内无锁读出，确保先锁 asset_account 再锁 payment_refund，杜绝死锁。
		err := q.Session(&gorm.Session{}).Where("request_id = ?", req.RequestId).Take(&refund).Error
		existing := err == nil
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if existing {
			if refund.Reason != reason {
				return domain.Fail(xerr.CommerceRequestConflict)
			}
			if refund.State != "NEEDS_REVIEW" {
				return nil
			}
		}
		if !order.MerchantAllowRefund {
			return domain.Fail(xerr.CommerceRefundDisabled)
		}
		if !existing {
			var count int64
			if err := q.Where("state NOT IN ('FAILED','REJECTED','CANCELLED')").Count(&count).Error; err != nil {
				return err
			}
			if count != 0 {
				return domain.Fail(xerr.CommerceConflict)
			}
			refundID := snowflake.NextID()
			refund = refundRow{
				ID:               refundID,
				PaymentID:        order.PaymentID,
				MerchantID:       order.MerchantID,
				MerchantRefundNo: "R" + refundID.String(),
				Reason:           reason,
				RequestID:        req.RequestId,
				InitiatorType:    "ADMIN",
				HoldMode:         "NONE",
				Revision:         1,
			}
		}
		now := domain.Now()
		refund.HoldMode = "NONE"
		switch order.CreditState {
		case "CREDITED":
			entry, err := asset.HoldRechargeRefund(ctx, tx, refund.ID, order.AccountID, order.BuyerID, order.Points)
			if err != nil {
				var ce *xerr.CodeError
				if !errors.As(err, &ce) {
					return err
				}
				switch ce.Code {
				case xerr.CommercePointsInsufficient:
					refund.FailureCode = "POINTS_INSUFFICIENT"
				case xerr.CommerceAccountFrozen:
					refund.FailureCode = "ACCOUNT_FROZEN"
				default:
					return err
				}
			} else {
				refund.HoldEntryID = &entry.ID
				refund.HoldMode = "POINTS"
				reserved = true
			}
		case "PENDING":
			if err := tx.Live("recharge_order").Where("id = ?", id).Updates(tx.Updates(map[string]any{
				"credit_state": "REFUND_HELD", "next_credit_at": nil,
			})).Error; err != nil {
				return err
			}
			refund.HoldMode = "CREDIT_PAUSE"
			reserved = true
		default:
			return domain.Fail(xerr.CommerceConflict)
		}
		refund.State = "NEEDS_REVIEW"
		if reserved {
			refund.State, refund.FailureCode, refund.NextCheckAt = "PENDING", "", &now
		}
		if existing {
			var lockedRefund refundRow
			if err := domain.Lock(q.Session(&gorm.Session{}).Where("id = ? AND state = 'NEEDS_REVIEW'", refund.ID)).Take(&lockedRefund).Error; err != nil {
				return err
			}
			refund.Revision = lockedRefund.Revision + 1
			values := tx.Updates(map[string]any{
				"state":         refund.State,
				"hold_mode":     refund.HoldMode,
				"failure_code":  refund.FailureCode,
				"next_check_at": refund.NextCheckAt,
				"hold_entry_id": refund.HoldEntryID,
				"revision":      refund.Revision,
			})
			return tx.Table("payment_refund").Where("id = ? AND state = 'NEEDS_REVIEW'", refund.ID).Updates(values).Error
		}
		refund.CreateTime = now
		values := tx.Updates(map[string]any{
			"id":                 refund.ID,
			"tenant_id":          tx.Tenant,
			"payment_id":         refund.PaymentID,
			"merchant_id":        refund.MerchantID,
			"request_id":         refund.RequestID,
			"merchant_refund_no": refund.MerchantRefundNo,
			"reason":             refund.Reason,
			"initiator_type":     refund.InitiatorType,
			"hold_mode":          refund.HoldMode,
			"revision":           refund.Revision,
			"state":              refund.State,
			"failure_code":       refund.FailureCode,
			"next_check_at":      refund.NextCheckAt,
			"hold_entry_id":      refund.HoldEntryID,
			"create_user":        tx.Actor.UserID,
			"create_time":        now,
		})
		return tx.DB.Table("blade_commerce_payment_refund").Create(values).Error
	})
	if err != nil {
		return nil, err
	}
	// 事务提交后由后台任务消费，用户取消或重试不会丢失退款请求。
	return refund.view(order), nil
}

func lockRecharge(ctx context.Context, tx *domain.Session, id snowflake.ID, scoped bool) error {
	q := tx.Live("recharge_order").Select("id").Where("id = ?", id)
	if scoped {
		q = domain.Scope(ctx, q, "buyer_dept_id", "buyer_id")
	}
	var row orderRow
	return domain.Lock(q).Take(&row).Error
}

func validNote(text string) bool {
	return text != "" && utf8.ValidString(text) && utf8.RuneCountInString(text) <= 500 && !strings.ContainsRune(text, 0)
}

func (r refundRow) view(order orderRow) *v1.RechargeRefund {
	initiator := r.InitiatorType
	if initiator == "" {
		initiator = "ADMIN"
	}
	holdMode := r.HoldMode
	if holdMode == "" {
		holdMode = "NONE"
	}
	rev := r.Revision
	if rev <= 0 {
		rev = 1
	}
	out := &v1.RechargeRefund{
		Id:                   r.ID.String(),
		RechargeId:           order.ID.String(),
		State:                r.State,
		AmountFen:            strconv.FormatInt(order.AmountFen, 10),
		HeldPoints:           "0",
		MerchantRefundNo:     r.MerchantRefundNo,
		ChannelRefundNo:      r.ChannelRefundNo,
		FailureCode:          r.FailureCode,
		RequestId:            r.RequestID,
		Reason:               r.Reason,
		InitiatorType:        initiator,
		HoldMode:             holdMode,
		Revision:             strconv.FormatInt(rev, 10),
		ReviewNote:           r.ReviewNote,
		ManualResolutionNote: r.ManualResolutionNote,
	}
	if r.HoldEntryID != nil {
		out.HoldEntryId = r.HoldEntryID.String()
		out.HeldPoints = strconv.FormatInt(order.Points, 10)
	}
	if r.ReleaseEntryID != nil {
		out.ReleaseEntryId = r.ReleaseEntryID.String()
	}
	if r.RefundedAt != nil {
		out.RefundedAt = r.RefundedAt.UTC().Format(time.RFC3339Nano)
	}
	if r.ReviewedBy != nil {
		out.ReviewedBy = r.ReviewedBy.String()
	}
	if r.ReviewedAt != nil {
		out.ReviewedAt = r.ReviewedAt.UTC().Format(time.RFC3339Nano)
	}
	if r.CancelledAt != nil {
		out.CancelledAt = r.CancelledAt.UTC().Format(time.RFC3339Nano)
	}
	if r.ManualResolvedBy != nil {
		out.ManualResolvedBy = r.ManualResolvedBy.String()
	}
	if r.ManualResolvedAt != nil {
		out.ManualResolvedAt = r.ManualResolvedAt.UTC().Format(time.RFC3339Nano)
	}
	if !r.CreateTime.IsZero() {
		out.CreatedAt = r.CreateTime.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func (r refundRow) userTicket() *v1.UserRefundTicket {
	rev := r.Revision
	if rev <= 0 {
		rev = 1
	}
	// 面向买家隐藏内部人工核实状态，统一归入处理中，不暴露渠道异常或内部核实字段。
	state := r.State
	if state == "MANUAL_CONFIRM" {
		state = "PENDING"
	}
	out := &v1.UserRefundTicket{
		Id:         r.ID.String(),
		State:      state,
		Reason:     r.Reason,
		ReviewNote: r.ReviewNote,
		Revision:   strconv.FormatInt(rev, 10),
	}
	if !r.CreateTime.IsZero() {
		out.CreatedAt = r.CreateTime.UTC().Format(time.RFC3339Nano)
	}
	if r.ReviewedAt != nil {
		out.ReviewedAt = r.ReviewedAt.UTC().Format(time.RFC3339Nano)
	}
	if r.RefundedAt != nil {
		out.RefundedAt = r.RefundedAt.UTC().Format(time.RFC3339Nano)
	}
	if r.CancelledAt != nil {
		out.CancelledAt = r.CancelledAt.UTC().Format(time.RFC3339Nano)
	}
	return out
}
