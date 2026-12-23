// Package recharge 实现买家充值退款申请/撤销、运营审核队列与一屏上下文聚合。
package recharge

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/go-blade/api/events"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	pkgfulfillment "github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	userRefundWindow            = 30 * 24 * time.Hour
	pendingCreditGracePeriod    = 60 * time.Second
	maxUserRefundRejectedCount  = 1
	maxUserRefundCancelledCount = 5
	maxReviewPostPaidOrders     = 200
)

// ApplyMyRefund 校验买家自助退款条件并创建待人工审核的退款工单（绝不自动原路退款）。
func (s Service) ApplyMyRefund(ctx context.Context, req *v1.ApplyMyRefundRequest) (*v1.UserRefundTicket, error) {
	return s.ApplyMyRefundScoped(ctx, req, false)
}

// ApplyMyRefundScoped 校验买家自助退款条件并创建待人工审核退款工单；directOnly 为 true 时仅允许操作 DIRECT_PURCHASE 场景订单。
func (s Service) ApplyMyRefundScoped(ctx context.Context, req *v1.ApplyMyRefundRequest, directOnly bool) (*v1.UserRefundTicket, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	rechargeID, err := domain.ID(req.GetRechargeId())
	reason := strings.TrimSpace(req.GetReason())
	if err != nil || !requestIDPattern.MatchString(req.GetRequestId()) || !validNote(reason) {
		return nil, domain.Invalid()
	}

	var order orderRow
	var refund refundRow
	var isReplay bool

	err = session.Transaction(ctx, func(tx *domain.Session) error {
		order, refund, isReplay = orderRow{}, refundRow{}, false

		// 1. 严格遵循全局防死锁加锁顺序：recharge_order -> direct_purchase -> asset_account -> payment_refund。
		if err := lockRechargeByBuyer(tx, rechargeID); err != nil {
			return err
		}
		if err := orderQuery(tx).Where("r.id = ? AND r.buyer_id = ?", rechargeID, tx.Actor.UserID).Take(&order).Error; err != nil {
			return err
		}
		orderScene := loadRechargeOrderScene(tx, rechargeID)
		if directOnly && orderScene != model.OrderSceneDirectPurchase {
			return status.Error(codes.PermissionDenied, "无操作普通充值订单退款的权限")
		}
		if orderScene == model.OrderSceneDirectPurchase {
			var dp struct {
				IntentState string        `gorm:"column:intent_state"`
				OrderID     *snowflake.ID `gorm:"column:order_id"`
			}
			dpErr := domain.Lock(tx.Live("direct_purchase").Where("recharge_id = ? AND buyer_id = ?", rechargeID, tx.Actor.UserID)).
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
		account, err := lockAccountForOrder(tx, order.AccountID, order.BuyerID)
		if err != nil {
			return err
		}
		var existingRefunds []refundRow
		if err := domain.Lock(tx.Table("payment_refund").Where("payment_id = ?", order.PaymentID).Order("create_time DESC, id DESC")).
			Find(&existingRefunds).Error; err != nil {
			return err
		}

		// 2. 幂等重放优先判断。
		for _, item := range existingRefunds {
			if item.RequestID == req.RequestId {
				if item.InitiatorType != "USER" || item.Reason != reason {
					return domain.Fail(xerr.CommerceRequestConflict)
				}
				refund = item
				isReplay = true
				return nil
			}
		}

		// 3. 校验活跃单、驳回/撤销次数上限、支付状态、商户双开关、30天窗口与账户状态。
		var rejectedCount, cancelledCount int
		for _, item := range existingRefunds {
			switch item.State {
			case "FAILED":
			case "REJECTED":
				rejectedCount++
			case "CANCELLED":
				cancelledCount++
			default:
				return domain.Fail(xerr.CommerceConflict)
			}
		}
		if order.PaymentState != "PAID" {
			return domain.Fail(xerr.CommerceConflict)
		}
		if !order.MerchantAllowRefund || !order.MerchantAllowUserRefund {
			return domain.Fail(xerr.CommerceUserRefundDisabled)
		}
		now := domain.Now()
		if order.PaidAt == nil || now.Sub(*order.PaidAt) > userRefundWindow {
			return domain.Fail(xerr.CommerceRefundWindowExpired)
		}
		if rejectedCount >= maxUserRefundRejectedCount || cancelledCount >= maxUserRefundCancelledCount {
			return domain.Fail(xerr.CommerceRefundLimitReached)
		}
		if account.Status != model.AccountActive {
			return domain.Fail(xerr.CommerceAccountFrozen)
		}

		// 4. 每次提交创建全新雪花退款单号，避免账本 source_id 唯一键冲突。
		refundID := snowflake.NextID()
		refund = refundRow{
			ID:               refundID,
			PaymentID:        order.PaymentID,
			MerchantID:       order.MerchantID,
			MerchantRefundNo: "R" + refundID.String(),
			RequestID:        req.RequestId,
			Reason:           reason,
			State:            "PENDING_REVIEW",
			InitiatorType:    "USER",
			HoldMode:         "NONE",
			Revision:         1,
			CreateTime:       now,
		}

		switch order.CreditState {
		case "CREDITED":
			if account.Available >= order.Points {
				entry, err := asset.HoldRechargeRefund(ctx, tx, refund.ID, order.AccountID, order.BuyerID, order.Points)
				if err != nil {
					return err
				}
				refund.HoldEntryID = &entry.ID
				refund.HoldMode = "POINTS"
			}
		case "PENDING":
			if now.Sub(*order.PaidAt) < pendingCreditGracePeriod && order.CreditFailureCode == "" {
				return domain.Fail(xerr.CommerceConflict)
			}
			res := tx.Live("recharge_order").
				Where("id = ? AND credit_state = 'PENDING'", order.ID).
				Updates(tx.Updates(map[string]any{"credit_state": "REFUND_HELD", "next_credit_at": nil}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceConflict)
			}
			refund.HoldMode = "CREDIT_PAUSE"
		default:
			return domain.Fail(xerr.CommerceConflict)
		}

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
			"failure_code":       "",
			"review_note":        "",
			"hold_entry_id":      refund.HoldEntryID,
			"create_user":        tx.Actor.UserID,
			"create_time":        now,
		})
		return tx.DB.Table("blade_commerce_payment_refund").Create(values).Error
	})
	if err != nil {
		return nil, err
	}

	if !isReplay && s.RefundNotifier != nil {
		view := refund.view(order)
		s.RefundNotifier.NotifyRefundPending(ctx, refund.ID, order.adminView([]*v1.RechargeRefund{view}), view)
	}
	return refund.userTicket(), nil
}

// CancelMyRefund 校验买家归属、待审核状态与乐观锁版本，原子撤回申请并释放占用积分或恢复入账。
func (s Service) CancelMyRefund(ctx context.Context, req *v1.CancelMyRefundRequest) (*v1.UserRefundTicket, error) {
	return s.CancelMyRefundScoped(ctx, req, false)
}

// CancelMyRefundScoped 校验买家归属与待审核状态；directOnly 为 true 时仅允许操作 DIRECT_PURCHASE 场景订单。
func (s Service) CancelMyRefundScoped(ctx context.Context, req *v1.CancelMyRefundRequest, directOnly bool) (*v1.UserRefundTicket, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	refundID, err := domain.ID(req.GetId())
	expectedRev, revErr := domain.ParsePositive(req.GetRevision())
	if err != nil || revErr != nil {
		return nil, domain.Invalid()
	}

	rechargeID, err := findRefundRechargeID(session, refundID, true)
	if err != nil {
		return nil, err
	}

	var order orderRow
	var refund refundRow
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		order, refund = orderRow{}, refundRow{}
		if err := lockRechargeByBuyer(tx, rechargeID); err != nil {
			return err
		}
		if err := orderQuery(tx).Where("r.id = ? AND r.buyer_id = ?", rechargeID, tx.Actor.UserID).Take(&order).Error; err != nil {
			return err
		}
		if directOnly && loadRechargeOrderScene(tx, rechargeID) != model.OrderSceneDirectPurchase {
			return status.Error(codes.PermissionDenied, "无权撤销普通充值订单退款申请")
		}
		if _, err := lockAccountForOrder(tx, order.AccountID, order.BuyerID); err != nil {
			return err
		}
		if err := domain.Lock(tx.Table("payment_refund").Where("id = ? AND payment_id = ?", refundID, order.PaymentID)).
			Take(&refund).Error; err != nil {
			return err
		}
		if refund.InitiatorType != "USER" {
			return gorm.ErrRecordNotFound
		}
		if refund.State != "PENDING_REVIEW" || refund.Revision != expectedRev {
			return domain.Fail(xerr.CommerceRefundAlreadyHandled)
		}

		now := domain.Now()
		var releaseEntryID *snowflake.ID
		switch refund.HoldMode {
		case "POINTS":
			if refund.HoldEntryID == nil {
				return domain.Fail(xerr.CommerceConflict)
			}
			entry, err := asset.ReleaseRechargeRefund(ctx, tx, refund.ID, *refund.HoldEntryID, order.AccountID, order.BuyerID, order.Points, "买家撤销充值退款申请，释放占用积分")
			if err != nil {
				return err
			}
			releaseEntryID = &entry.ID
		case "CREDIT_PAUSE":
			res := tx.Live("recharge_order").
				Where("id = ? AND credit_state = 'REFUND_HELD'", order.ID).
				Updates(tx.Updates(map[string]any{"credit_state": "PENDING", "next_credit_at": now}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceConflict)
			}
		case "NONE":
		default:
			return domain.Fail(xerr.CommerceConflict)
		}

		nextRev := expectedRev + 1
		res := tx.Table("payment_refund").
			Where("id = ? AND state = 'PENDING_REVIEW' AND revision = ?", refund.ID, expectedRev).
			Updates(tx.Updates(map[string]any{
				"state":            "CANCELLED",
				"release_entry_id": releaseEntryID,
				"cancelled_at":     now,
				"revision":         nextRev,
			}))
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceRefundAlreadyHandled)
		}
		refund.State = "CANCELLED"
		refund.ReleaseEntryID = releaseEntryID
		refund.CancelledAt = &now
		refund.Revision = nextRev
		return nil
	})
	if err != nil {
		return nil, err
	}

	if s.RefundNotifier != nil {
		s.RefundNotifier.NotifyRefundResolved(ctx, refund.ID, order.ID, order.BuyerID, order.AmountFen, order.Points, "BUYER_CANCELLED", session.Actor.UserID, session.Actor.UserName, "")
	}
	return refund.userTicket(), nil
}

func loadRechargeOrderScene(tx *domain.Session, rechargeID snowflake.ID) string {
	if !isPostgresSession(tx) && !tx.DB.Migrator().HasTable(&model.DirectPurchase{}) {
		return model.OrderSceneRecharge
	}
	var row struct {
		OrderScene string `gorm:"column:order_scene"`
	}
	if err := tx.Live("recharge_order").Select("order_scene").Where("id = ?", rechargeID).Take(&row).Error; err != nil || row.OrderScene == "" {
		return model.OrderSceneRecharge
	}
	return row.OrderScene
}

// ListRefundReviews 按运营数据范围分页查询充值退款审核队列，并返回当前可见的待审核数量。
func (s Service) ListRefundReviews(ctx context.Context, req *v1.RefundReviewListRequest) (*v1.RefundReviewList, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	current, size, err := domain.Page(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	state := req.GetState()
	if state != "" && !validRefundState(state) {
		return nil, domain.Invalid()
	}
	initiatorType := req.GetInitiatorType()
	if initiatorType != "" && initiatorType != "USER" && initiatorType != "ADMIN" {
		return nil, domain.Invalid()
	}
	buyerID, err := domain.OptionalID(req.GetBuyerId())
	if err != nil {
		return nil, err
	}
	merchantOrderNo := req.GetMerchantOrderNo()
	if merchantOrderNo != "" && !merchantOrderPattern.MatchString(merchantOrderNo) {
		return nil, domain.Invalid()
	}

	base := reviewBaseQuery(ctx, session)
	var pendingCount int64
	if err := base.Session(&gorm.Session{}).Where("f.state = 'PENDING_REVIEW'").Count(&pendingCount).Error; err != nil {
		return nil, err
	}
	var manualConfirmCount int64
	if err := base.Session(&gorm.Session{}).Where("f.state = 'MANUAL_CONFIRM'").Count(&manualConfirmCount).Error; err != nil {
		return nil, err
	}

	query := base
	if state != "" {
		query = query.Where("f.state = ?", state)
	}
	if initiatorType != "" {
		query = query.Where("f.initiator_type = ?", initiatorType)
	}
	if buyerID != nil {
		query = query.Where("r.buyer_id = ?", *buyerID)
	}
	if merchantOrderNo != "" {
		query = query.Where("p.merchant_order_no = ?", merchantOrderNo)
	}

	var total int64
	if err := query.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return nil, err
	}

	var pairs []reviewJoinedRow
	if err := query.
		Select(reviewSelectColumns()).
		Order("f.create_time DESC, f.id DESC").
		Offset(int((current - 1) * size)).
		Limit(int(size)).
		Find(&pairs).Error; err != nil {
		return nil, err
	}

	orders := make([]orderRow, 0, len(pairs))
	for _, pair := range pairs {
		orders = append(orders, pair.toOrderRow())
	}
	refundsByPayment, err := adminRefunds(session, orders)
	if err != nil {
		return nil, err
	}

	records := make([]*v1.RefundReviewRecord, 0, len(pairs))
	for i, pair := range pairs {
		ord := orders[i]
		ref := pair.toRefundRow()
		records = append(records, &v1.RefundReviewRecord{
			Refund:   ref.view(ord),
			Recharge: ord.adminView(refundsByPayment[ord.PaymentID]),
		})
	}

	return &v1.RefundReviewList{
		Records:            records,
		Total:              strconv.FormatInt(total, 10),
		Current:            current,
		Size:               size,
		PendingCount:       pendingCount,
		ManualConfirmCount: manualConfirmCount,
	}, nil
}

// GetRefundReviewContext 聚合一屏审核所需的充值单、积分账户余额/缺口及充值后兑换消费留痕（严禁读取卡密密文）。
func (s Service) GetRefundReviewContext(ctx context.Context, rawID string) (*v1.RefundReviewContext, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	refundID, err := domain.ID(rawID)
	if err != nil {
		return nil, err
	}

	var pair reviewJoinedRow
	if err := reviewBaseQuery(ctx, session).
		Select(reviewSelectColumns()).
		Where("f.id = ?", refundID).
		Take(&pair).Error; err != nil {
		return nil, err
	}
	order := pair.toOrderRow()
	refund := pair.toRefundRow()

	refundsByPayment, err := adminRefunds(session, []orderRow{order})
	if err != nil {
		return nil, err
	}

	var account model.AssetAccount
	if err := session.Live("asset_account").
		Where("id = ? AND owner_id = ? AND asset_type = ?", order.AccountID, order.BuyerID, model.AssetPoints).
		Take(&account).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	if account.ID == 0 {
		account.Status = model.AccountActive
	}

	var heldPoints int64
	if refund.HoldMode == "POINTS" && refund.HoldEntryID != nil && refund.ReleaseEntryID == nil {
		heldPoints = order.Points
	}
	var shortfall int64
	if order.CreditState == "CREDITED" {
		if diff := order.Points - heldPoints - account.Available; diff > 0 {
			shortfall = diff
		}
	}

	postPaidOrders, err := loadReviewPostPaidOrders(session, order.BuyerID, order.PaidAt)
	if err != nil {
		return nil, err
	}

	return &v1.RefundReviewContext{
		Refund:   refund.view(order),
		Recharge: order.adminView(refundsByPayment[order.PaymentID]),
		Account: &v1.RefundReviewAccountSnapshot{
			AccountStatus:   int32(account.Status),
			AvailablePoints: strconv.FormatInt(account.Available, 10),
			RequiredPoints:  strconv.FormatInt(order.Points, 10),
			HeldPoints:      strconv.FormatInt(heldPoints, 10),
			ShortfallPoints: strconv.FormatInt(shortfall, 10),
		},
		PostPaidOrders: postPaidOrders,
	}, nil
}

// ApproveRefundReview 校验商户退款权限、积分余额/账户状态硬阻断与并发版本号，将申请推进为 PENDING。
func (s Service) ApproveRefundReview(ctx context.Context, req *v1.ApproveRefundReviewRequest) (*v1.RechargeRefund, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	refundID, err := domain.ID(req.GetId())
	expectedRev, revErr := domain.ParsePositive(req.GetRevision())
	note := strings.TrimSpace(req.GetNote())
	if err != nil || revErr != nil || (note != "" && !validNote(note)) {
		return nil, domain.Invalid()
	}

	rechargeID, err := findRefundRechargeID(session, refundID, false)
	if err != nil {
		return nil, err
	}

	var order orderRow
	var refund refundRow
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		order, refund = orderRow{}, refundRow{}
		if err := lockRecharge(ctx, tx, rechargeID, true); err != nil {
			return err
		}
		if err := orderQuery(tx).Where("r.id = ?", rechargeID).Take(&order).Error; err != nil {
			return err
		}
		account, err := lockAccountForOrder(tx, order.AccountID, order.BuyerID)
		if err != nil {
			return err
		}
		if err := domain.Lock(tx.Table("payment_refund").Where("id = ? AND payment_id = ?", refundID, order.PaymentID)).
			Take(&refund).Error; err != nil {
			return err
		}
		if refund.State != "PENDING_REVIEW" || refund.Revision != expectedRev {
			return domain.Fail(xerr.CommerceRefundAlreadyHandled)
		}
		if !order.MerchantAllowRefund {
			return domain.Fail(xerr.CommerceRefundDisabled)
		}

		now := domain.Now()
		switch refund.HoldMode {
		case "POINTS":
			if refund.HoldEntryID == nil {
				return domain.Fail(xerr.CommerceConflict)
			}
		case "CREDIT_PAUSE":
			if order.CreditState != "REFUND_HELD" {
				return domain.Fail(xerr.CommerceConflict)
			}
		case "NONE":
			if order.CreditState != "CREDITED" {
				return domain.Fail(xerr.CommerceConflict)
			}
			if account.Status != model.AccountActive {
				return domain.Fail(xerr.CommerceAccountFrozen)
			}
			if account.Available < order.Points {
				return domain.Fail(xerr.CommercePointsInsufficient)
			}
			entry, err := asset.HoldRechargeRefund(ctx, tx, refund.ID, order.AccountID, order.BuyerID, order.Points)
			if err != nil {
				return err
			}
			refund.HoldEntryID = &entry.ID
			refund.HoldMode = "POINTS"
		default:
			return domain.Fail(xerr.CommerceConflict)
		}

		reviewer := snowflake.ID(tx.Actor.UserID)
		nextRev := expectedRev + 1
		res := tx.Table("payment_refund").
			Where("id = ? AND state = 'PENDING_REVIEW' AND revision = ?", refund.ID, expectedRev).
			Updates(tx.Updates(map[string]any{
				"state":         "PENDING",
				"hold_mode":     refund.HoldMode,
				"hold_entry_id": refund.HoldEntryID,
				"failure_code":  "",
				"next_check_at": now,
				"reviewed_by":   reviewer,
				"reviewed_at":   now,
				"review_note":   note,
				"revision":      nextRev,
			}))
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceRefundAlreadyHandled)
		}
		refund.State = "PENDING"
		refund.FailureCode = ""
		refund.NextCheckAt = &now
		refund.ReviewedBy = &reviewer
		refund.ReviewedAt = &now
		refund.ReviewNote = note
		refund.Revision = nextRev
		return nil
	})
	if err != nil {
		return nil, err
	}

	if s.RefundNotifier != nil {
		s.RefundNotifier.NotifyRefundResolved(ctx, refund.ID, order.ID, order.BuyerID, order.AmountFen, order.Points, "APPROVED", session.Actor.UserID, session.Actor.UserName, note)
	}
	return refund.view(order), nil
}

// RejectRefundReview 校验必填驳回理由与并发版本号，将申请置为 REJECTED 并原子释放占用积分或恢复入账。
func (s Service) RejectRefundReview(ctx context.Context, req *v1.RejectRefundReviewRequest) (*v1.RechargeRefund, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	refundID, err := domain.ID(req.GetId())
	expectedRev, revErr := domain.ParsePositive(req.GetRevision())
	reason := strings.TrimSpace(req.GetReason())
	if err != nil || revErr != nil || !validNote(reason) {
		return nil, domain.Invalid()
	}

	rechargeID, err := findRefundRechargeID(session, refundID, false)
	if err != nil {
		return nil, err
	}

	var order orderRow
	var refund refundRow
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		order, refund = orderRow{}, refundRow{}
		if err := lockRecharge(ctx, tx, rechargeID, true); err != nil {
			return err
		}
		if err := orderQuery(tx).Where("r.id = ?", rechargeID).Take(&order).Error; err != nil {
			return err
		}
		if _, err := lockAccountForOrder(tx, order.AccountID, order.BuyerID); err != nil {
			return err
		}
		if err := domain.Lock(tx.Table("payment_refund").Where("id = ? AND payment_id = ?", refundID, order.PaymentID)).
			Take(&refund).Error; err != nil {
			return err
		}
		if refund.State != "PENDING_REVIEW" || refund.Revision != expectedRev {
			return domain.Fail(xerr.CommerceRefundAlreadyHandled)
		}

		now := domain.Now()
		var releaseEntryID *snowflake.ID
		switch refund.HoldMode {
		case "POINTS":
			if refund.HoldEntryID == nil {
				return domain.Fail(xerr.CommerceConflict)
			}
			entry, err := asset.ReleaseRechargeRefund(ctx, tx, refund.ID, *refund.HoldEntryID, order.AccountID, order.BuyerID, order.Points, "运营驳回充值退款申请，释放占用积分")
			if err != nil {
				return err
			}
			releaseEntryID = &entry.ID
		case "CREDIT_PAUSE":
			res := tx.Live("recharge_order").
				Where("id = ? AND credit_state = 'REFUND_HELD'", order.ID).
				Updates(tx.Updates(map[string]any{"credit_state": "PENDING", "next_credit_at": now}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceConflict)
			}
		case "NONE":
		default:
			return domain.Fail(xerr.CommerceConflict)
		}

		reviewer := snowflake.ID(tx.Actor.UserID)
		nextRev := expectedRev + 1
		res := tx.Table("payment_refund").
			Where("id = ? AND state = 'PENDING_REVIEW' AND revision = ?", refund.ID, expectedRev).
			Updates(tx.Updates(map[string]any{
				"state":            "REJECTED",
				"release_entry_id": releaseEntryID,
				"failure_code":     "",
				"next_check_at":    nil,
				"reviewed_by":      reviewer,
				"reviewed_at":      now,
				"review_note":      reason,
				"revision":         nextRev,
			}))
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return domain.Fail(xerr.CommerceRefundAlreadyHandled)
		}
		refund.State = "REJECTED"
		refund.ReleaseEntryID = releaseEntryID
		refund.FailureCode = ""
		refund.NextCheckAt = nil
		refund.ReviewedBy = &reviewer
		refund.ReviewedAt = &now
		refund.ReviewNote = reason
		refund.Revision = nextRev
		return nil
	})
	if err != nil {
		return nil, err
	}

	if s.RefundNotifier != nil {
		s.RefundNotifier.NotifyRefundResolved(ctx, refund.ID, order.ID, order.BuyerID, order.AmountFen, order.Points, "REJECTED", session.Actor.UserID, session.Actor.UserName, reason)
	}
	return refund.view(order), nil
}

// ResolveManualRefund 对处于 MANUAL_CONFIRM 状态的退款单执行人工核实结案（确认已退或确认未退），
// 严格遵循全局防死锁加锁顺序与乐观锁版本控制，并在提交后消除待核实待办及通知买家最终结果。
func (s Service) ResolveManualRefund(ctx context.Context, req *v1.ResolveManualRefundRequest) (*v1.RechargeRefund, error) {
	session, err := s.open(ctx)
	if err != nil {
		return nil, err
	}
	refundID, err := domain.ID(req.GetId())
	expectedRev, revErr := domain.ParsePositive(req.GetRevision())
	outcome := req.GetOutcome()
	note := strings.TrimSpace(req.GetNote())
	channelRefundNo := strings.TrimSpace(req.GetChannelRefundNo())
	if err != nil || revErr != nil || !validNote(note) {
		return nil, domain.Invalid()
	}
	switch outcome {
	case "CONFIRMED_SUCCEEDED":
		if channelRefundNo != "" && !validChannelRefundNo(channelRefundNo) {
			return nil, domain.Invalid()
		}
	case "CONFIRMED_FAILED":
		if channelRefundNo != "" {
			return nil, domain.Invalid()
		}
	default:
		return nil, domain.Invalid()
	}

	rechargeID, err := findRefundRechargeID(session, refundID, false)
	if err != nil {
		return nil, err
	}

	var (
		order   orderRow
		refund  refundRow
		pending []paymentUpdatedDispatch
	)
	err = session.Transaction(ctx, func(tx *domain.Session) error {
		order, refund, pending = orderRow{}, refundRow{}, nil
		// 严格遵循全局防死锁加锁顺序：recharge_order -> asset_account -> payment_refund。
		if err := lockRecharge(ctx, tx, rechargeID, true); err != nil {
			return err
		}
		if err := orderQuery(tx).Where("r.id = ?", rechargeID).Take(&order).Error; err != nil {
			return err
		}
		if _, err := lockAccountForOrder(tx, order.AccountID, order.BuyerID); err != nil {
			return err
		}
		if err := domain.Lock(tx.Table("payment_refund").Where("id = ? AND payment_id = ?", refundID, order.PaymentID)).
			Take(&refund).Error; err != nil {
			return err
		}
		if refund.State != "MANUAL_CONFIRM" || refund.Revision != expectedRev {
			return domain.Fail(xerr.CommerceRefundAlreadyHandled)
		}

		now := domain.Now()
		resolver := snowflake.ID(tx.Actor.UserID)
		nextRev := expectedRev + 1

		switch outcome {
		case "CONFIRMED_SUCCEEDED":
			switch refund.HoldMode {
			case "POINTS":
				if refund.HoldEntryID == nil {
					return domain.Fail(xerr.CommerceConflict)
				}
			case "CREDIT_PAUSE":
				res := tx.Live("recharge_order").
					Where("id = ? AND credit_state = 'REFUND_HELD'", order.ID).
					Updates(tx.Updates(map[string]any{
						"credit_state":        "CANCELLED",
						"credit_failure_code": "",
						"next_credit_at":      nil,
					}))
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected != 1 {
					return domain.Fail(xerr.CommerceConflict)
				}
				if dispatch, ok := publishPaymentUpdatedInTx(ctx, s.EventPublisher, tx, events.PaymentUpdatedEvent{
					TenantID:    tx.Tenant,
					BuyerID:     events.ID(order.BuyerID),
					BizType:     PaymentEventBizTypeRecharge,
					BizID:       events.ID(order.ID),
					State:       order.PaymentState,
					CreditState: "CANCELLED",
					UpdatedAt:   now.UTC().Format(time.RFC3339Nano),
				}); ok {
					pending = append(pending, dispatch)
				}
			default:
				return domain.Fail(xerr.CommerceConflict)
			}
			var number *string
			if channelRefundNo != "" {
				number = &channelRefundNo
			}
			res := tx.Table("payment_refund").
				Where("id = ? AND state = 'MANUAL_CONFIRM' AND revision = ?", refund.ID, expectedRev).
				Updates(tx.Updates(map[string]any{
					"state":                  "SUCCEEDED",
					"channel_refund_no":      number,
					"failure_code":           "",
					"next_check_at":          nil,
					"refunded_at":            now,
					"manual_resolved_by":     resolver,
					"manual_resolved_at":     now,
					"manual_resolution_note": note,
					"revision":               nextRev,
				}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceRefundAlreadyHandled)
			}
			refund.State = "SUCCEEDED"
			refund.ChannelRefundNo = channelRefundNo
			refund.FailureCode = ""
			refund.NextCheckAt = nil
			refund.RefundedAt = &now
			refund.ManualResolvedBy = &resolver
			refund.ManualResolvedAt = &now
			refund.ManualResolutionNote = note
			refund.Revision = nextRev
			return nil

		case "CONFIRMED_FAILED":
			var releaseEntryID *snowflake.ID
			switch refund.HoldMode {
			case "POINTS":
				if refund.HoldEntryID == nil {
					return domain.Fail(xerr.CommerceConflict)
				}
				entry, err := asset.ReleaseRechargeRefund(ctx, tx, refund.ID, *refund.HoldEntryID, order.AccountID, order.BuyerID, order.Points, "运营人工核实退款未成功，释放占用积分")
				if err != nil {
					return err
				}
				releaseEntryID = &entry.ID
			case "CREDIT_PAUSE":
				res := tx.Live("recharge_order").
					Where("id = ? AND credit_state = 'REFUND_HELD'", order.ID).
					Updates(tx.Updates(map[string]any{
						"credit_state":        "PENDING",
						"credit_failure_code": "",
						"next_credit_at":      now,
					}))
				if res.Error != nil {
					return res.Error
				}
				if res.RowsAffected != 1 {
					return domain.Fail(xerr.CommerceConflict)
				}
			default:
				return domain.Fail(xerr.CommerceConflict)
			}
			res := tx.Table("payment_refund").
				Where("id = ? AND state = 'MANUAL_CONFIRM' AND revision = ?", refund.ID, expectedRev).
				Updates(tx.Updates(map[string]any{
					"state":                  "FAILED",
					"failure_code":           "MANUAL_CONFIRMED_FAILED",
					"release_entry_id":       releaseEntryID,
					"next_check_at":          nil,
					"manual_resolved_by":     resolver,
					"manual_resolved_at":     now,
					"manual_resolution_note": note,
					"revision":               nextRev,
				}))
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return domain.Fail(xerr.CommerceRefundAlreadyHandled)
			}
			refund.State = "FAILED"
			refund.FailureCode = "MANUAL_CONFIRMED_FAILED"
			refund.ReleaseEntryID = releaseEntryID
			refund.NextCheckAt = nil
			refund.ManualResolvedBy = &resolver
			refund.ManualResolvedAt = &now
			refund.ManualResolutionNote = note
			refund.Revision = nextRev
			return nil
		default:
			return domain.Invalid()
		}
	})
	if err != nil {
		return nil, err
	}
	if len(pending) > 0 {
		s.EventPublisher.flushAfterCommit(ctx, pending...)
	}

	if s.RefundNotifier != nil {
		s.RefundNotifier.NotifyManualRefundResolved(ctx, refund.ID, order.ID, order.BuyerID, order.AmountFen, order.Points, outcome, session.Actor.UserID, session.Actor.UserName)
	}
	return refund.view(order), nil
}

func validChannelRefundNo(s string) bool {
	if s == "" || len(s) > 128 || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func lockRechargeByBuyer(tx *domain.Session, id snowflake.ID) error {
	var row struct {
		ID snowflake.ID
	}
	return domain.Lock(tx.Live("recharge_order").Select("id").Where("id = ? AND buyer_id = ?", id, tx.Actor.UserID)).
		Take(&row).Error
}

func lockAccountForOrder(tx *domain.Session, accountID, buyerID snowflake.ID) (model.AssetAccount, error) {
	var account model.AssetAccount
	err := domain.Lock(tx.Live("asset_account").
		Where("id = ? AND owner_id = ? AND asset_type = ?", accountID, buyerID, model.AssetPoints)).
		Take(&account).Error
	return account, err
}

func findRefundRechargeID(session *domain.Session, refundID snowflake.ID, buyerOnly bool) (snowflake.ID, error) {
	var target struct {
		RechargeID snowflake.ID `gorm:"column:recharge_id"`
	}
	q := session.DB.Table("blade_commerce_payment_refund AS f").
		Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = f.tenant_id AND p.id = f.payment_id AND p.merchant_id = f.merchant_id").
		Joins("JOIN blade_commerce_recharge_order AS r ON r.tenant_id = p.tenant_id AND r.id = p.recharge_id AND r.is_deleted = 0").
		Where("f.tenant_id = ? AND f.id = ?", session.Tenant, refundID)
	if buyerOnly {
		q = q.Where("r.buyer_id = ?", session.Actor.UserID)
	}
	if err := q.Select("r.id AS recharge_id").Take(&target).Error; err != nil {
		return 0, err
	}
	return target.RechargeID, nil
}

func validRefundState(state string) bool {
	switch state {
	case "PENDING_REVIEW", "REJECTED", "CANCELLED", "NEEDS_REVIEW", "PENDING", "UNKNOWN", "MANUAL_CONFIRM", "RESTORE_PENDING", "SUCCEEDED", "FAILED":
		return true
	default:
		return false
	}
}

func reviewJoinedBaseQuery(session *domain.Session) *gorm.DB {
	return session.DB.Table("blade_commerce_payment_refund AS f").
		Joins("JOIN blade_commerce_payment_order AS p ON p.tenant_id = f.tenant_id AND p.id = f.payment_id AND p.merchant_id = f.merchant_id").
		Joins("JOIN blade_commerce_recharge_order AS r ON r.tenant_id = p.tenant_id AND r.id = p.recharge_id AND r.is_deleted = 0").
		Joins("LEFT JOIN blade_commerce_direct_purchase AS dp ON dp.tenant_id = r.tenant_id AND dp.recharge_id = r.id AND dp.is_deleted = 0").
		Joins("LEFT JOIN blade_commerce_payment_merchant AS m ON m.tenant_id = p.tenant_id AND m.id = p.merchant_id AND m.is_deleted = 0").
		Where("f.tenant_id = ?", session.Tenant)
}

func reviewBaseQuery(ctx context.Context, session *domain.Session) *gorm.DB {
	return domain.Scope(ctx, reviewJoinedBaseQuery(session), "r.buyer_dept_id", "r.buyer_id")
}

func reviewSelectColumns() string {
	return `f.id AS refund_id, f.payment_id, f.merchant_id, f.hold_entry_id, f.release_entry_id,
		f.request_id, f.reason, f.state, f.failure_code, f.merchant_refund_no, f.channel_refund_no,
		f.initiator_type, f.hold_mode, f.revision, f.reviewed_by, f.reviewed_at, f.review_note,
		f.manual_resolved_by, f.manual_resolved_at, f.manual_resolution_note,
		f.cancelled_at, f.refunded_at, f.next_check_at, f.create_time AS refund_create_time, f.update_time AS refund_update_time,
		r.id AS recharge_id, r.tenant_id, r.buyer_id, r.account_id, r.pricing_mode, r.package_name,
		r.amount_fen, r.original_amount_fen, r.discount_amount_fen, r.currency, r.points, r.bonus_points,
		r.promo_bonus_points, r.promo_code_snapshot, r.order_scene,
		dp.id AS direct_purchase_id, dp.order_id AS direct_order_id,
		r.credit_state, r.credit_failure_code, r.credit_entry_id, r.create_time AS recharge_create_time,
		p.channel, p.credential_version, p.method, p.terminal, p.merchant_order_no, p.channel_trade_no,
		p.state AS payment_state, p.expires_at, p.paid_at, p.checkout_kind, p.checkout_value,
		COALESCE(m.allow_refund, false) AS merchant_allow_refund,
		COALESCE(m.allow_user_refund, false) AS merchant_allow_user_refund`
}

type reviewJoinedRow struct {
	RefundID                snowflake.ID  `gorm:"column:refund_id"`
	PaymentID               snowflake.ID  `gorm:"column:payment_id"`
	MerchantID              snowflake.ID  `gorm:"column:merchant_id"`
	HoldEntryID             *snowflake.ID `gorm:"column:hold_entry_id"`
	ReleaseEntryID          *snowflake.ID `gorm:"column:release_entry_id"`
	RequestID               string        `gorm:"column:request_id"`
	Reason                  string        `gorm:"column:reason"`
	State                   string        `gorm:"column:state"`
	FailureCode             string        `gorm:"column:failure_code"`
	MerchantRefundNo        string        `gorm:"column:merchant_refund_no"`
	ChannelRefundNo         string        `gorm:"column:channel_refund_no"`
	InitiatorType           string        `gorm:"column:initiator_type"`
	HoldMode                string        `gorm:"column:hold_mode"`
	Revision                int64         `gorm:"column:revision"`
	ReviewedBy              *snowflake.ID `gorm:"column:reviewed_by"`
	ReviewedAt              *time.Time    `gorm:"column:reviewed_at"`
	ReviewNote              string        `gorm:"column:review_note"`
	ManualResolvedBy        *snowflake.ID `gorm:"column:manual_resolved_by"`
	ManualResolvedAt        *time.Time    `gorm:"column:manual_resolved_at"`
	ManualResolutionNote    string        `gorm:"column:manual_resolution_note"`
	CancelledAt             *time.Time    `gorm:"column:cancelled_at"`
	RefundedAt              *time.Time    `gorm:"column:refunded_at"`
	NextCheckAt             *time.Time    `gorm:"column:next_check_at"`
	RefundCreateTime        time.Time     `gorm:"column:refund_create_time"`
	RefundUpdateTime        time.Time     `gorm:"column:refund_update_time"`
	RechargeID              snowflake.ID  `gorm:"column:recharge_id"`
	TenantID                string        `gorm:"column:tenant_id"`
	BuyerID                 snowflake.ID  `gorm:"column:buyer_id"`
	AccountID               snowflake.ID  `gorm:"column:account_id"`
	PricingMode             string        `gorm:"column:pricing_mode"`
	PackageName             string        `gorm:"column:package_name"`
	AmountFen               int64         `gorm:"column:amount_fen"`
	OriginalAmountFen       int64         `gorm:"column:original_amount_fen"`
	DiscountAmountFen       int64         `gorm:"column:discount_amount_fen"`
	Currency                string        `gorm:"column:currency"`
	Points                  int64         `gorm:"column:points"`
	BonusPoints             int64         `gorm:"column:bonus_points"`
	PromoBonusPoints        int64         `gorm:"column:promo_bonus_points"`
	PromoCodeSnapshot       string        `gorm:"column:promo_code_snapshot"`
	OrderScene              string        `gorm:"column:order_scene"`
	DirectPurchaseID        *snowflake.ID `gorm:"column:direct_purchase_id"`
	DirectOrderID           *snowflake.ID `gorm:"column:direct_order_id"`
	CreditState             string        `gorm:"column:credit_state"`
	CreditFailureCode       string        `gorm:"column:credit_failure_code"`
	CreditEntryID           *snowflake.ID `gorm:"column:credit_entry_id"`
	RechargeCreateTime      time.Time     `gorm:"column:recharge_create_time"`
	Channel                 string        `gorm:"column:channel"`
	CredentialVersion       int64         `gorm:"column:credential_version"`
	Method                  string        `gorm:"column:method"`
	Terminal                string        `gorm:"column:terminal"`
	MerchantOrderNo         string        `gorm:"column:merchant_order_no"`
	ChannelTradeNo          string        `gorm:"column:channel_trade_no"`
	PaymentState            string        `gorm:"column:payment_state"`
	ExpiresAt               time.Time     `gorm:"column:expires_at"`
	PaidAt                  *time.Time    `gorm:"column:paid_at"`
	CheckoutKind            string        `gorm:"column:checkout_kind"`
	CheckoutValue           string        `gorm:"column:checkout_value"`
	MerchantAllowRefund     bool          `gorm:"column:merchant_allow_refund"`
	MerchantAllowUserRefund bool          `gorm:"column:merchant_allow_user_refund"`
}

func (r reviewJoinedRow) toOrderRow() orderRow {
	return orderRow{
		ID:                      r.RechargeID,
		BuyerID:                 r.BuyerID,
		AccountID:               r.AccountID,
		PaymentID:               r.PaymentID,
		MerchantID:              r.MerchantID,
		CreditEntryID:           r.CreditEntryID,
		DirectPurchaseID:        r.DirectPurchaseID,
		DirectOrderID:           r.DirectOrderID,
		AmountFen:               r.AmountFen,
		OriginalAmountFen:       r.OriginalAmountFen,
		DiscountAmountFen:       r.DiscountAmountFen,
		Points:                  r.Points,
		BonusPoints:             r.BonusPoints,
		PromoBonusPoints:        r.PromoBonusPoints,
		CredentialVersion:       r.CredentialVersion,
		TenantID:                r.TenantID,
		PricingMode:             r.PricingMode,
		PackageName:             r.PackageName,
		Currency:                r.Currency,
		OrderScene:              r.OrderScene,
		PromoCodeSnapshot:       r.PromoCodeSnapshot,
		Method:                  r.Method,
		Terminal:                r.Terminal,
		Channel:                 r.Channel,
		MerchantOrderNo:         r.MerchantOrderNo,
		PaymentState:            r.PaymentState,
		CreditState:             r.CreditState,
		CreditFailureCode:       r.CreditFailureCode,
		RefundState:             r.State,
		ChannelTradeNo:          r.ChannelTradeNo,
		CheckoutKind:            r.CheckoutKind,
		CheckoutValue:           r.CheckoutValue,
		MerchantAllowRefund:     r.MerchantAllowRefund,
		MerchantAllowUserRefund: r.MerchantAllowUserRefund,
		CreatedAt:               r.RechargeCreateTime,
		ExpiresAt:               r.ExpiresAt,
		PaidAt:                  r.PaidAt,
	}
}

func (r reviewJoinedRow) toRefundRow() refundRow {
	return refundRow{
		ID:                   r.RefundID,
		PaymentID:            r.PaymentID,
		MerchantID:           r.MerchantID,
		HoldEntryID:          r.HoldEntryID,
		ReleaseEntryID:       r.ReleaseEntryID,
		RequestID:            r.RequestID,
		Reason:               r.Reason,
		State:                r.State,
		FailureCode:          r.FailureCode,
		MerchantRefundNo:     r.MerchantRefundNo,
		ChannelRefundNo:      r.ChannelRefundNo,
		InitiatorType:        r.InitiatorType,
		HoldMode:             r.HoldMode,
		Revision:             r.Revision,
		ReviewedBy:           r.ReviewedBy,
		ReviewedAt:           r.ReviewedAt,
		ReviewNote:           r.ReviewNote,
		ManualResolvedBy:     r.ManualResolvedBy,
		ManualResolvedAt:     r.ManualResolvedAt,
		ManualResolutionNote: r.ManualResolutionNote,
		CancelledAt:          r.CancelledAt,
		RefundedAt:           r.RefundedAt,
		NextCheckAt:          r.NextCheckAt,
		CreateTime:           r.RefundCreateTime,
	}
}

func loadReviewPostPaidOrders(session *domain.Session, buyerID snowflake.ID, paidAt *time.Time) ([]*v1.RefundReviewPostPaidOrder, error) {
	if paidAt == nil {
		return []*v1.RefundReviewPostPaidOrder{}, nil
	}
	var orders []model.Order
	if err := session.Live("order").
		Where("status = 1 AND buyer_id = ? AND create_time >= ?", buyerID, *paidAt).
		Order("create_time DESC, id DESC").
		Limit(maxReviewPostPaidOrders).
		Find(&orders).Error; err != nil {
		return nil, err
	}
	if len(orders) == 0 {
		return []*v1.RefundReviewPostPaidOrder{}, nil
	}

	orderIDs := make([]snowflake.ID, 0, len(orders))
	for _, ord := range orders {
		orderIDs = append(orderIDs, ord.ID)
	}

	var items []model.OrderItem
	if err := session.Table("order_item").
		Select("id, order_id, product_name, sku_name, delivery_type, quantity, total_points, refundable").
		Where("order_id IN ?", orderIDs).
		Find(&items).Error; err != nil {
		return nil, err
	}
	itemByOrder := make(map[snowflake.ID]model.OrderItem, len(items))
	var cardItemIDs, fileItemIDs, serviceOrderIDs []snowflake.ID
	for _, item := range items {
		itemByOrder[item.OrderID] = item
		switch item.DeliveryType {
		case model.DeliveryCard:
			cardItemIDs = append(cardItemIDs, item.ID)
		case model.DeliveryFile:
			fileItemIDs = append(fileItemIDs, item.ID)
		case model.DeliveryService:
			serviceOrderIDs = append(serviceOrderIDs, item.OrderID)
		}
	}

	type cardViewSummary struct {
		firstViewedAt   *time.Time
		viewedCardCount int32
	}
	cardViews := make(map[snowflake.ID]cardViewSummary, len(cardItemIDs))
	if len(cardItemIDs) > 0 {
		// 仅读取交付留痕时间戳，绝不读取 blade_commerce_card 表或任何密文列。
		var deliveries []struct {
			OrderItemID   snowflake.ID `gorm:"column:order_item_id"`
			FirstViewedAt *time.Time   `gorm:"column:first_viewed_at"`
		}
		if err := session.Table("delivery").
			Select("order_item_id, first_viewed_at").
			Where("order_item_id IN ? AND delivery_type = ?", cardItemIDs, model.DeliveryCard).
			Find(&deliveries).Error; err != nil {
			return nil, err
		}
		for _, d := range deliveries {
			if d.FirstViewedAt == nil {
				continue
			}
			cur := cardViews[d.OrderItemID]
			cur.viewedCardCount++
			if cur.firstViewedAt == nil || d.FirstViewedAt.Before(*cur.firstViewedAt) {
				t := d.FirstViewedAt.UTC()
				cur.firstViewedAt = &t
			}
			cardViews[d.OrderItemID] = cur
		}
	}

	entByItem := make(map[snowflake.ID]model.Entitlement, len(fileItemIDs))
	if len(fileItemIDs) > 0 {
		var ents []model.Entitlement
		if err := session.Live("entitlement").
			Select("order_item_id, status, first_downloaded_at, download_count").
			Where("order_item_id IN ?", fileItemIDs).
			Find(&ents).Error; err != nil {
			return nil, err
		}
		for _, e := range ents {
			entByItem[e.OrderItemID] = e
		}
	}

	taskByOrder := make(map[snowflake.ID]model.FulfillmentTask, len(serviceOrderIDs))
	refundedByOrder := make(map[snowflake.ID]bool)
	if len(serviceOrderIDs) > 0 {
		var tasks []model.FulfillmentTask
		if err := session.Table("fulfillment_task").
			Select("order_id, state").
			Where("order_id IN ? AND buyer_id = ?", serviceOrderIDs, buyerID).
			Find(&tasks).Error; err != nil {
			return nil, err
		}
		var failedIDs []snowflake.ID
		for _, task := range tasks {
			taskByOrder[task.OrderID] = task
			if task.State == int32(pkgfulfillment.NotDelivered) {
				failedIDs = append(failedIDs, task.OrderID)
			}
		}
		if len(failedIDs) > 0 {
			var refunded []snowflake.ID
			if err := session.Table("settlement").Where("order_id IN ?", failedIDs).Where(`(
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
			)`).Pluck("order_id", &refunded).Error; err != nil {
				return nil, err
			}
			for _, id := range refunded {
				refundedByOrder[id] = true
			}
		}
	}

	out := make([]*v1.RefundReviewPostPaidOrder, 0, len(orders))
	for _, ord := range orders {
		row := &v1.RefundReviewPostPaidOrder{
			OrderId:           ord.ID.String(),
			OrderNo:           ord.OrderNo,
			TotalPoints:       strconv.FormatInt(ord.TotalPoints, 10),
			CompletedTime:     ord.CompletedTime.UTC().Format(time.RFC3339Nano),
			SettlementStatus:  "SETTLED",
			FulfillmentStatus: "DELIVERED",
		}
		if item, ok := itemByOrder[ord.ID]; ok {
			row.ProductName = item.ProductName
			row.SkuName = item.SKUName
			row.DeliveryType = item.DeliveryType
			row.Quantity = item.Quantity
			row.Refundable = item.Refundable
			switch item.DeliveryType {
			case model.DeliveryCard:
				if cv, exists := cardViews[item.ID]; exists {
					row.ViewedCardCount = cv.viewedCardCount
					if cv.firstViewedAt != nil {
						row.FirstViewedAt = cv.firstViewedAt.UTC().Format(time.RFC3339Nano)
					}
				}
			case model.DeliveryFile:
				if ent, exists := entByItem[item.ID]; exists {
					row.EntitlementStatus = int32(ent.Status)
					row.DownloadCount = ent.DownloadCount
					if ent.FirstDownloadedAt != nil {
						row.FirstDownloadedAt = ent.FirstDownloadedAt.UTC().Format(time.RFC3339Nano)
					}
				}
			case model.DeliveryService:
				if task, exists := taskByOrder[ord.ID]; exists {
					row.FulfillmentStatus = fulfillmentTaskStatus(task.State)
					if task.State == int32(pkgfulfillment.NotDelivered) {
						if refundedByOrder[ord.ID] {
							row.SettlementStatus = "REFUNDED"
						} else {
							row.SettlementStatus = "REFUND_PENDING"
						}
					}
				}
			}
		}
		out = append(out, row)
	}
	return out, nil
}

func fulfillmentTaskStatus(state int32) string {
	switch fv1.FulfillmentStatus(state) {
	case 0:
		return "DISPATCH_PENDING"
	case pkgfulfillment.Processing:
		return "PROCESSING"
	case pkgfulfillment.Delivered:
		return "DELIVERED"
	case pkgfulfillment.NotDelivered:
		return "NOT_DELIVERED"
	default:
		return "UNCERTAIN"
	}
}
