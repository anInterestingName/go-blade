package order

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	pkgfulfillment "github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"gorm.io/gorm"
)

const buyerCancelledFailureCode = "buyer_cancelled"

// CancelMyVPNOrder 校验本人 VPN 订单与防折抵锁定状态，调用 VPN 撤销未生效续期/待生效降档后单事务退回站内余额。
func (o Service) CancelMyVPNOrder(ctx context.Context, r *v1.CancelMyVPNOrderRequest) (*v1.CancelMyVPNOrderResult, error) {
	if r == nil {
		return nil, domain.Invalid()
	}
	orderID, err := domain.ID(r.GetOrderId())
	if err != nil {
		return nil, err
	}
	if r.GetRequestId() != "" {
		if err := domain.RequestID(r.GetRequestId()); err != nil {
			return nil, err
		}
	}
	s, err := domain.Open(ctx, o.DB, o.Tenant)
	if err != nil {
		return nil, err
	}

	var ord model.Order
	if err := VisibleOrders(ctx, s, true).Where("id = ?", orderID).Take(&ord).Error; err != nil {
		return nil, err
	}
	var item model.OrderItem
	if err := s.Table("order_item").Select("id, delivery_type").Where("order_id = ?", orderID).Take(&item).Error; err != nil {
		return nil, err
	}
	if item.DeliveryType != model.DeliveryService {
		return nil, domain.Fail(xerr.CommerceConflict)
	}
	var task model.FulfillmentTask
	if err := s.Table("fulfillment_task").Where("order_id = ? AND buyer_id = ?", orderID, ord.BuyerID).Take(&task).Error; err != nil {
		return nil, err
	}
	if task.ProviderCode != config.VPNProviderCode {
		return nil, domain.Fail(xerr.CommerceConflict)
	}
	if ord.UpgradeCreditLocked {
		return nil, domain.Fail(xerr.CommerceUpgradeCreditRefundBlocked)
	}

	needRefundOnly := false
	if task.State == int32(pkgfulfillment.NotDelivered) {
		if task.FailureCode != buyerCancelledFailureCode {
			return nil, domain.Fail(xerr.CommerceConflict)
		}
		refunded, refErr := refundedOrders(s, []snowflake.ID{orderID})
		if refErr != nil {
			return nil, refErr
		}
		if refunded[orderID] || task.NextAttempt == nil {
			return &v1.CancelMyVPNOrderResult{
				OrderId:          orderID.String(),
				CancelStatus:     "CANCELLED",
				SettlementStatus: "REFUNDED",
				RefundPoints:     strconv.FormatInt(ord.TotalPoints, 10),
			}, nil
		}
		needRefundOnly = true
	}

	writeCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	if !needRefundOnly {
		callCtx, cancel := context.WithTimeout(rpc.WithRetryDisabled(ctx), 10*time.Second)
		res, cancelErr := o.Catalog.Providers.CancelVPNFulfillment(callCtx, task.ID.String(), ord.ID.String(), ord.BuyerID.String(), buyerCancelledFailureCode)
		cancel()
		if cancelErr != nil {
			return nil, cancelErr
		}
		switch res.GetStatus() {
		case pkgfulfillment.CancelStatusRejected:
			return nil, mapVPNCancelRejection(res.GetFailureCode())
		case pkgfulfillment.CancelStatusCancelling:
			nextCheck := domain.Now().Add(5 * time.Second)
			if txErr := s.Transaction(writeCtx, func(tx *domain.Session) error {
				var lockedTask model.FulfillmentTask
				if err := domain.Lock(tx.Table("fulfillment_task").Where("id = ? AND order_id = ? AND buyer_id = ?", task.ID, orderID, ord.BuyerID)).Take(&lockedTask).Error; err != nil {
					return err
				}
				if lockedTask.State == int32(pkgfulfillment.NotDelivered) {
					return nil
				}
				return tx.Table("fulfillment_task").
					Where("id = ? AND order_id = ? AND buyer_id = ?", lockedTask.ID, orderID, ord.BuyerID).
					Updates(map[string]any{
						"state":        int32(pkgfulfillment.Processing),
						"resource_id":  "",
						"next_attempt": nextCheck,
						"update_time":  domain.Now(),
					}).Error
			}); txErr != nil {
				return nil, txErr
			}
			return &v1.CancelMyVPNOrderResult{
				OrderId:          orderID.String(),
				CancelStatus:     "CANCELLING",
				SettlementStatus: "REFUND_PENDING",
				RefundPoints:     strconv.FormatInt(ord.TotalPoints, 10),
				FailureCode:      res.GetFailureCode(),
			}, nil
		case pkgfulfillment.CancelStatusCancelled:
		default:
			return nil, domain.Fail(xerr.CommerceUnavailable)
		}
	}

	var refundPoints int64
	err = s.Transaction(writeCtx, func(tx *domain.Session) error {
		// 严格锁序：fulfillment_task -> order -> source_order -> settlement -> asset_account
		var lockedTask model.FulfillmentTask
		if err := domain.Lock(tx.Table("fulfillment_task").Where("id = ? AND order_id = ? AND buyer_id = ?", task.ID, orderID, ord.BuyerID)).Take(&lockedTask).Error; err != nil {
			return err
		}
		var lockedOrd model.Order
		if err := domain.Lock(tx.Live("order").Where("id = ? AND buyer_id = ? AND status = 1", orderID, ord.BuyerID)).Take(&lockedOrd).Error; err != nil {
			return err
		}
		if lockedOrd.UpgradeCreditLocked {
			return domain.Fail(xerr.CommerceUpgradeCreditRefundBlocked)
		}
		if err := unlockUpgradeSourceOrderTx(tx, lockedOrd); err != nil {
			return err
		}
		var settled model.Settlement
		if err := domain.Lock(tx.Table("settlement").Where("order_id = ? AND method = ? AND unit = ?", orderID, model.AssetPoints, model.UnitPoint)).Take(&settled).Error; err != nil {
			return err
		}
		refundPoints = lockedOrd.TotalPoints

		now := domain.Now()
		if err := tx.Table("fulfillment_task").
			Where("id = ? AND order_id = ? AND buyer_id = ?", lockedTask.ID, orderID, ord.BuyerID).
			Updates(map[string]any{
				"state":        int32(pkgfulfillment.NotDelivered),
				"failure_code": buyerCancelledFailureCode,
				"resource_id":  "",
				"next_attempt": nil,
				"update_time":  now,
			}).Error; err != nil {
			return err
		}
		lockedTask.State = int32(pkgfulfillment.NotDelivered)
		lockedTask.FailureCode = buyerCancelledFailureCode
		lockedTask.ResourceID = ""
		lockedTask.NextAttempt = nil

		sysCtx := jwt.WithClaims(tenant.WithTenant(ctx, tx.Tenant), nil)
		sysTx := &domain.Session{DB: tx.DB, Tenant: tx.Tenant}
		return asset.RefundFulfillment(sysCtx, sysTx, lockedTask)
	})
	if err != nil {
		return nil, err
	}
	return &v1.CancelMyVPNOrderResult{
		OrderId:          orderID.String(),
		CancelStatus:     "CANCELLED",
		SettlementStatus: "REFUNDED",
		RefundPoints:     strconv.FormatInt(refundPoints, 10),
	}, nil
}

func unlockUpgradeSourceOrderTx(tx *domain.Session, ord model.Order) error {
	if ord.VPNChangeAction != "upgrade" || ord.CreditSourceOrderID == nil || *ord.CreditSourceOrderID <= 0 {
		return nil
	}
	var src model.Order
	if err := domain.Lock(tx.Live("order").Where("id = ? AND buyer_id = ?", *ord.CreditSourceOrderID, ord.BuyerID)).
		Select("id, upgrade_credit_locked").Take(&src).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		return err
	}
	if !src.UpgradeCreditLocked {
		return nil
	}
	var activeCount int64
	if err := tx.Live("order").
		Where("id <> ? AND buyer_id = ? AND status = 1 AND vpn_change_action = 'upgrade' AND credit_source_order_id = ?", ord.ID, ord.BuyerID, src.ID).
		Where("NOT EXISTS (SELECT 1 FROM blade_commerce_fulfillment_task t WHERE t.tenant_id = blade_commerce_order.tenant_id AND t.order_id = blade_commerce_order.id AND t.state = ?)", int32(pkgfulfillment.NotDelivered)).
		Count(&activeCount).Error; err != nil {
		return err
	}
	if activeCount > 0 {
		return nil
	}
	return tx.Live("order").Where("id = ? AND upgrade_credit_locked = true", src.ID).
		Updates(map[string]any{"upgrade_credit_locked": false, "update_time": domain.Now()}).Error
}

func mapVPNCancelRejection(code string) error {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "lifo_required", "must_cancel_latest_renewal_first", "must_cancel_latest_first":
		return domain.Fail(xerr.CommerceVPNLIFORequired)
	case "cancel_downgrade_first", "downgrade_pending":
		return domain.Fail(xerr.CommerceVPNCancelDowngradeFirst)
	case "pending_renewals_must_refund":
		return domain.Fail(xerr.CommerceVPNPendingRenewalsRequired)
	case "upgrade_credit_locked", "upgrade_credit_refund_blocked":
		return domain.Fail(xerr.CommerceUpgradeCreditRefundBlocked)
	case "account_deleted", "admin_account_deleted":
		return domain.Fail(xerr.CommerceVPNAccountDeleted)
	case "account_pending":
		return domain.Fail(xerr.CommerceConflict)
	default:
		return domain.Fail(xerr.CommerceVPNCancelTooLate)
	}
}
