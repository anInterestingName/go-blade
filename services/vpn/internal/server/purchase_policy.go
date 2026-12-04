// Package server 实现 VPN 业务和内网履约服务。
package server

import (
	"context"
	"errors"
	"time"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"gorm.io/gorm"
)

func evaluateCommercePeriod(ctx context.Context, tx *gorm.DB, row subscription, routeFailure string, now time.Time) (*v1.PurchasePreview, error) {
	if routeFailure != "" && routeFailure != "account_panel_mismatch" {
		return &v1.PurchasePreview{Reason: routeFailure}, nil
	}
	out, err := commercePurchasePeriod(ctx, tx, row, now)
	if err == nil && out.Reason == "" && routeFailure != "" {
		out.Reason, out.Terms = routeFailure, nil
	}
	return out, err
}

// commercePurchasePeriod 读取同一买家当前已承诺的周期和待核实的占位。
func commercePurchasePeriod(ctx context.Context, tx *gorm.DB, row subscription, now time.Time) (*v1.PurchasePreview, error) {
	out := &v1.PurchasePreview{}
	var pending int64
	if err := subscriptionRows(ctx, tx).Where("owner_user_id = ? AND (holds_slot = ? OR renewal_subscription_id IS NOT NULL) AND status BETWEEN ? AND ?",
		row.OwnerUserID, subscriptionSlotHeld, subscriptionQueued, subscriptionConfirming).Count(&pending).Error; err != nil {
		return nil, err
	}
	if pending > 0 {
		out.Reason = "subscription_pending"
		return out, nil
	}
	if row.VPNAccountID != nil {
		busy, err := accountRenewalPending(ctx, tx, row)
		if err != nil {
			return nil, err
		}
		if busy {
			out.Reason = "account_pending"
			return out, nil
		}
		if row.ProductID != 0 {
			return directPurchasePeriod(ctx, tx, row, now)
		}
		var periods []subscription
		if err := committedSubscriptionPeriods(ctx, tx, row, now).Select("plan_id", "expires_at", "service_expires_at").Find(&periods).Error; err != nil {
			return nil, err
		}
		different := false
		for _, period := range periods {
			out.CommittedUntil = max(out.CommittedUntil, period.serviceExpiry())
			different = different || period.PlanID != row.PlanID
			if period.PlanID != periods[0].PlanID {
				out.Reason = "plan_change_scheduled"
			}
		}
		if out.Reason != "" {
			return out, nil
		}
		if different {
			out.Reason = "plan_conflict"
			return out, nil
		}
	}
	if out.CommittedUntil == 0 {
		out.Terms = &v1.PurchaseTerms{Action: "activate"}
		return out, nil
	}
	expiry := out.CommittedUntil + int64(row.DurationDays)*86400
	if expiry > maxAccountExpiry {
		out.Reason = "schedule_limit"
		return out, nil
	}
	out.Terms = &v1.PurchaseTerms{Action: "renew", Period: &v1.Reservation{StartsAt: out.CommittedUntil, ExpiresAt: expiry}}
	return out, nil
}

func directPurchasePeriod(ctx context.Context, tx *gorm.DB, row subscription, now time.Time) (*v1.PurchasePreview, error) {
	out := &v1.PurchasePreview{}
	rows := committedSubscriptionPeriods(ctx, tx, row, now).Session(&gorm.Session{})
	var current subscription
	err := rows.Where("status = ? AND starts_at <= ?", subscriptionDelivered, now.Unix()).
		Order("starts_at DESC, id DESC").Take(&current).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	out.CommittedUntil = current.serviceExpiry()
	var reserved subscription
	err = rows.Where("status = ?", subscriptionQueued).Order("starts_at, id").Take(&reserved).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	switch {
	case reserved.ID != 0:
		out.Reason = "reservation_pending"
		if reserved.PlanID != row.PlanID {
			out.Reason = "plan_change_scheduled"
		}
	case current.ID == 0:
		out.Terms = &v1.PurchaseTerms{Action: "activate"}
	case current.PlanID != row.PlanID:
		out.Reason = "plan_conflict"
	case current.ProductID == 0:
		out.Reason = "product_unknown"
	case current.ProductID != row.ProductID:
		out.Reason = "product_conflict"
	default:
		expiry := current.serviceExpiry() + int64(row.DurationDays)*86400
		if expiry > maxAccountExpiry {
			out.Reason = "schedule_limit"
		} else {
			out.Terms = &v1.PurchaseTerms{Action: "renew", DirectRenewal: &v1.DirectRenewal{
				SubscriptionId: current.ID.String(), PreviousExpiresAt: current.serviceExpiry(), ExpiresAt: expiry,
			}}
		}
	}
	return out, nil
}

func accountRenewalPending(ctx context.Context, db *gorm.DB, row subscription) (bool, error) {
	if row.VPNAccountID == nil {
		return false, nil
	}
	var count int64
	err := subscriptionRows(ctx, db).Where(`owner_user_id = ? AND vpn_account_id = ? AND renewal_subscription_id IS NOT NULL
		AND (status BETWEEN ? AND ? OR traffic_state = ?)`,
		row.OwnerUserID, row.VPNAccountID, subscriptionQueued, subscriptionConfirming, trafficPrepared).Count(&count).Error
	return count > 0, err
}

func committedSubscriptionPeriods(ctx context.Context, db *gorm.DB, row subscription, now time.Time) *gorm.DB {
	return subscriptionRows(ctx, db).Where("owner_user_id = ? AND vpn_account_id = ? AND renewal_subscription_id IS NULL AND GREATEST(expires_at, service_expires_at) > ?",
		row.OwnerUserID, row.VPNAccountID, now.Unix()).
		Where("(status = ? OR (status = ? AND holds_slot = ? AND starts_at > 0))",
			subscriptionDelivered, subscriptionQueued, subscriptionSlotFree)
}
