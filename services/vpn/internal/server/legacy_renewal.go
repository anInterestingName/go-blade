// Package server 实现 VPN 业务和内网履约服务。
package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"gorm.io/gorm"
)

// RenewalAudit 是指定租户买家的归属核对与预约检查结果。
type RenewalAudit struct {
	// SubscriptionID 是当前已生效订阅。
	SubscriptionID string `json:"subscription_id,omitempty"`
	// ProductID 是已核对的商城商品。
	ProductID string `json:"product_id,omitempty"`
	// ServiceExpiresAt 是当前已确认的服务到期时间。
	ServiceExpiresAt int64 `json:"service_expires_at,omitempty"`
	// ConvertibleUntil 是本次核对得到的最长连续范围。
	ConvertibleUntil int64 `json:"convertible_until,omitempty"`
	// Staged 是已排入现有 VPN Worker 的原履约 ID。
	Staged string `json:"staged,omitempty"`
	// Reason 是不能继续的原因。
	Reason string `json:"reason,omitempty"`
	// Reservations 列出仍待执行的原预约及核对结果。
	Reservations []RenewalAuditRow `json:"reservations,omitempty"`
}

// RenewalAuditRow 记录原预约的计划时段与核对结果。
type RenewalAuditRow struct {
	// FulfillmentID 是原履约 ID。
	FulfillmentID string `json:"fulfillment_id"`
	// StartsAt 是原定开始时间。
	StartsAt int64 `json:"starts_at"`
	// ExpiresAt 是原定到期时间。
	ExpiresAt int64 `json:"expires_at"`
	// Reason 是该记录不能转换的原因，空值表示符合转换条件。
	Reason string `json:"reason,omitempty"`
}

// AuditLegacyRenewal 核对商城导出的证据，可按账户锁补齐归属并排入首笔连续预约。
func AuditLegacyRenewal(ctx context.Context, db *gorm.DB, buyer snowflake.ID, proofs []fulfillment.SettledPurchase, apply bool) (RenewalAudit, error) {
	var out RenewalAudit
	tid := tenant.FromTenant(ctx)
	byFulfillment := make(map[string]fulfillment.SettledPurchase, len(proofs))
	for _, proof := range proofs {
		if proof.TenantID != tid || proof.BuyerID != buyer.String() || fulfillment.ParseID(proof.FulfillmentID) == 0 ||
			fulfillment.ParseID(proof.ProductID) == 0 || byFulfillment[proof.FulfillmentID].FulfillmentID != "" {
			return out, errors.New("成交凭据与指定租户或买家不一致")
		}
		byFulfillment[proof.FulfillmentID] = proof
	}
	options := &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	if apply {
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	hasLifecycleCols := hasSubscriptionLifecycleCols(db)
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if apply {
			if err := lockAccountOwner(ctx, tx, buyer); err != nil {
				return err
			}
		}
		var acct accountBinding
		err := ownerAccounts(ctx, tx, buyer).Where("status = 1").Take(&acct).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			out.Reason = "account_unavailable"
			return nil
		}
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		var root subscription
		rootQuery := subscriptionRows(ctx, tx).
			Where("owner_user_id = ? AND vpn_account_id = ? AND renewal_subscription_id IS NULL AND GREATEST(expires_at, service_expires_at) > ?",
				buyer, acct.ID, now.Unix()).
			Where("(status = ? OR (status = ? AND holds_slot = ? AND starts_at > 0))",
				subscriptionDelivered, subscriptionQueued, subscriptionSlotFree).
			Where("status = ? AND starts_at <= ? AND panel_key = ?", subscriptionDelivered, now.Unix(), acct.PanelKey)
		if hasLifecycleCols {
			rootQuery = rootQuery.Where("cancel_state = 0 AND superseded_by_id IS NULL")
		}
		err = rootQuery.Order("starts_at DESC, id DESC").Take(&root).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			out.Reason = "no_current_subscription"
			return nil
		}
		if err != nil {
			return err
		}
		out.SubscriptionID, out.ServiceExpiresAt = root.ID.String(), root.serviceExpiry()
		rootProof := byFulfillment[root.RequestID]
		product := snowflake.ID(fulfillment.ParseID(rootProof.ProductID))
		if !matchesPurchaseProof(root, rootProof) || rootProof.ResourceID != root.ID.String() ||
			acct.RemoteCreatedAt == "" || acct.RemoteCreatedAt != root.RemoteCreatedAt ||
			(root.ProductID != 0 && root.ProductID != product) {
			out.Reason = "product_unknown"
			return nil
		}
		out.ProductID, out.ConvertibleUntil = product.String(), out.ServiceExpiresAt
		var queue []subscription
		err = subscriptionRows(ctx, tx).Where("owner_user_id = ? AND vpn_account_id = ? AND status BETWEEN ? AND ? AND renewal_subscription_id IS NULL",
			buyer, acct.ID, subscriptionQueued, subscriptionConfirming).Order("starts_at, id").Find(&queue).Error
		if err != nil {
			return err
		}
		var idle, pending bool
		if hasLifecycleCols {
			idle, err = renewalAccountIdle(ctx, tx, root)
			if err != nil {
				return err
			}
			pending, err = accountRenewalPending(ctx, tx, root, time.Now().UTC())
			if err != nil {
				return err
			}
		} else {
			var writing int64
			if err := exactVPNTenant(tx.WithContext(ctx).Model(&accountOperation{}), "tenant_id", root.TenantID).
				Where("account_id = ? AND status IN (1, 2, 3) AND is_deleted = 0", root.VPNAccountID).Count(&writing).Error; err != nil {
				return err
			}
			if writing == 0 {
				if err := subscriptionRows(ctx, tx).Where("vpn_account_id = ? AND id <> ? AND status BETWEEN ? AND ?",
					root.VPNAccountID, root.ID, subscriptionSending, subscriptionConfirming).Count(&writing).Error; err != nil {
					return err
				}
			}
			idle = writing == 0
			var count int64
			if err := subscriptionRows(ctx, tx).Where(`owner_user_id = ? AND vpn_account_id = ? AND renewal_subscription_id IS NOT NULL
				AND (status BETWEEN ? AND ? OR traffic_state = ?)`,
				root.OwnerUserID, root.VPNAccountID, subscriptionQueued, subscriptionConfirming, trafficPrepared).Count(&count).Error; err != nil {
				return err
			}
			pending = count > 0
		}
		if !idle || pending {
			out.Reason = "account_pending"
		}
		var first subscription
		for index, row := range queue {
			item := RenewalAuditRow{FulfillmentID: row.RequestID, StartsAt: row.StartsAt, ExpiresAt: row.ExpiresAt}
			switch {
			case out.Reason != "":
				item.Reason = out.Reason
			default:
				item.Reason = legacyReservationReason(root, row, byFulfillment[row.RequestID], product, out.ConvertibleUntil, now.Unix())
			}
			if item.Reason == "" && index+1 < len(queue) && queue[index+1].StartsAt < row.ExpiresAt {
				item.Reason = "later_reservation_overlaps"
			}
			if item.Reason == "" {
				out.ConvertibleUntil = row.ExpiresAt
				if first.ID == 0 {
					first = row
				}
			} else if out.Reason == "" {
				out.Reason = item.Reason
			}
			out.Reservations = append(out.Reservations, item)
		}
		if !apply || !idle || pending {
			return nil
		}
		audit := map[string]any{"product_id": product, "update_time": now, "update_user": 0}
		if root.ProductID == 0 {
			if err := subscriptionRows(ctx, tx).Where("id = ? AND product_id = 0", root.ID).Updates(audit).Error; err != nil {
				return err
			}
		}
		if first.ID == 0 {
			return nil
		}
		audit["renewal_subscription_id"], audit["renewal_conversion"], audit["next_attempt"] = root.ID, true, now
		audit["remote_created_at"] = acct.RemoteCreatedAt
		result := subscriptionRows(ctx, tx).Where("id = ? AND status = ? AND lease_token = 0 AND renewal_subscription_id IS NULL",
			first.ID, subscriptionQueued).Updates(audit)
		if result.RowsAffected == 1 {
			out.Staged = first.RequestID
		}
		return result.Error
	}, options)
	return out, err
}

func matchesPurchaseProof(row subscription, proof fulfillment.SettledPurchase) bool {
	return row.Source == subscriptionCommerce && row.RequestID == proof.FulfillmentID &&
		row.OrderID.String() == proof.OrderID && row.OwnerUserID.String() == proof.BuyerID &&
		row.VersionID.String() == proof.VersionID && row.TenantID == proof.TenantID
}

func legacyReservationReason(root, row subscription, proof fulfillment.SettledPurchase, product snowflake.ID, start, now int64) string {
	switch {
	case row.Status != subscriptionQueued || row.LeaseToken != 0 || row.HoldsSlot != subscriptionSlotFree || row.StartsAt <= now ||
		row.NextAttempt == nil || row.NextAttempt.Unix() <= now:
		return "reservation_in_progress"
	case row.PlanID != root.PlanID || row.PanelID != root.PanelID || row.PanelKey != root.PanelKey:
		return "plan_conflict"
	case !matchesPurchaseProof(row, proof) || proof.Reservation == nil || proof.ResourceID != "" ||
		proof.Reservation.GetStartsAt() != row.StartsAt || proof.Reservation.GetExpiresAt() != row.ExpiresAt:
		return "reservation_unverified"
	case proof.ProductID != product.String() || row.ProductID != 0 && row.ProductID != product:
		return "product_conflict"
	case row.StartsAt != start || row.DurationDays <= 0 || row.ExpiresAt-start != int64(row.DurationDays)*86400 ||
		row.ExpiresAt > maxAccountExpiry:
		return "reservation_not_contiguous"
	default:
		return ""
	}
}
