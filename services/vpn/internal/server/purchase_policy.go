// Package server 实现 VPN 业务和内网履约服务。
package server

import (
	"context"
	"errors"
	"time"

	v1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/snowflake"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
)

type commerceBuyerPeriodState struct {
	hasPending            bool
	accountRenewalPending bool
	pendingDown           subscription
	periods               []subscription
	current               subscription
	reserved              subscription
	pendingRenewals       []subscription
	sourceCycle           subscription
}

func loadCommerceBuyerPeriodState(
	ctx context.Context,
	tx *gorm.DB,
	owner snowflake.ID,
	accountID *snowflake.ID,
	now time.Time,
	includeUpgrade bool,
) (commerceBuyerPeriodState, error) {
	var state commerceBuyerPeriodState
	var pending int64
	if err := subscriptionRows(ctx, tx).Where(`owner_user_id = ? AND (
		((holds_slot = ? OR renewal_subscription_id IS NOT NULL OR change_type = ?) AND status BETWEEN ? AND ?)
		OR cancel_state = ? OR reset_state = ?
	)`, owner, subscriptionSlotHeld, "upgrade", subscriptionQueued, subscriptionConfirming, cancelCancelling, resetPending).Count(&pending).Error; err != nil {
		return state, err
	}
	if pending > 0 {
		state.hasPending = true
		return state, nil
	}
	if accountID != nil {
		busy, err := accountRenewalPending(ctx, tx, subscription{OwnerUserID: owner, VPNAccountID: accountID}, now)
		if err != nil {
			return state, err
		}
		if busy {
			state.accountRenewalPending = true
			return state, nil
		}
	}
	err := subscriptionRows(ctx, tx).
		Where("owner_user_id = ? AND change_type = ? AND cancel_state = 0 AND status = ? AND expires_at > ?",
			owner, "downgrade", subscriptionQueued, now.Unix()).
		Order("starts_at ASC, id ASC").Take(&state.pendingDown).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return state, err
	}
	if state.pendingDown.ID != 0 || accountID == nil {
		return state, nil
	}
	if err := committedSubscriptionPeriods(ctx, tx, subscription{OwnerUserID: owner, VPNAccountID: accountID}, now).
		Order("starts_at ASC, id ASC").Find(&state.periods).Error; err != nil {
		return state, err
	}
	nowUnix := now.Unix()
	for _, period := range state.periods {
		if period.Status == subscriptionDelivered && period.StartsAt <= nowUnix {
			state.current = period
		} else if period.Status == subscriptionQueued && state.reserved.ID == 0 {
			state.reserved = period
		}
	}
	if includeUpgrade && state.reserved.ID == 0 && state.current.ID != 0 {
		if err := subscriptionRows(ctx, tx).
			Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ? AND starts_at > ?",
				state.current.ID, subscriptionDelivered, trafficPending, nowUnix).
			Order("starts_at DESC, id DESC").Find(&state.pendingRenewals).Error; err != nil {
			return state, err
		}
		if len(state.pendingRenewals) == 0 {
			state.sourceCycle = state.current
			cycle, err := currentRenewalTraffic(ctx, tx, state.current)
			if err != nil {
				return state, err
			}
			if cycle.ID != 0 {
				state.sourceCycle = cycle
			}
		}
	}
	return state, nil
}

func evaluateCommercePeriod(ctx context.Context, tx *gorm.DB, row subscription, routeFailure string, now time.Time) (*v1.PurchasePreview, subscription, error) {
	if routeFailure != "" && routeFailure != "account_panel_mismatch" {
		return &v1.PurchasePreview{Reason: routeFailure}, subscription{}, nil
	}
	out, sourceCycle, err := commercePurchasePeriod(ctx, tx, row, now)
	if err == nil && out.Reason == "" && routeFailure != "" {
		out.Reason, out.Terms = routeFailure, nil
	}
	return out, sourceCycle, err
}

func evaluateCommercePeriodFromState(state commerceBuyerPeriodState, row subscription, routeFailure string, now time.Time) (*v1.PurchasePreview, subscription) {
	if routeFailure != "" && routeFailure != "account_panel_mismatch" {
		return &v1.PurchasePreview{Reason: routeFailure}, subscription{}
	}
	out, sourceCycle := commercePurchasePeriodFromState(state, row, now)
	if out.Reason == "" && routeFailure != "" {
		out.Reason, out.Terms = routeFailure, nil
	}
	return out, sourceCycle
}

// commercePurchasePeriod 读取同一买家当前已承诺的周期、待核实占位与升降档资格。
func commercePurchasePeriod(ctx context.Context, tx *gorm.DB, row subscription, now time.Time) (*v1.PurchasePreview, subscription, error) {
	out := &v1.PurchasePreview{TargetTier: row.PlanTier}
	var pending int64
	if err := subscriptionRows(ctx, tx).Where(`owner_user_id = ? AND (
		((holds_slot = ? OR renewal_subscription_id IS NOT NULL OR change_type = ?) AND status BETWEEN ? AND ?)
		OR cancel_state = ? OR reset_state = ?
	)`, row.OwnerUserID, subscriptionSlotHeld, "upgrade", subscriptionQueued, subscriptionConfirming, cancelCancelling, resetPending).Count(&pending).Error; err != nil {
		return nil, subscription{}, err
	}
	if pending > 0 {
		out.Reason = "subscription_pending"
		return out, subscription{}, nil
	}
	if row.VPNAccountID != nil {
		busy, err := accountRenewalPending(ctx, tx, row, now)
		if err != nil {
			return nil, subscription{}, err
		}
		if busy {
			out.Reason = "account_pending"
			return out, subscription{}, nil
		}
	}
	var pendingDown subscription
	err := subscriptionRows(ctx, tx).
		Where("owner_user_id = ? AND change_type = ? AND cancel_state = 0 AND status = ? AND expires_at > ?",
			row.OwnerUserID, "downgrade", subscriptionQueued, now.Unix()).
		Order("starts_at ASC, id ASC").Take(&pendingDown).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, subscription{}, err
	}
	if pendingDown.ID != 0 {
		return downgradePendingPreview(out, pendingDown), subscription{}, nil
	}
	if row.VPNAccountID != nil {
		if row.ProductID != 0 {
			return directPurchasePeriod(ctx, tx, row, now)
		}
		var periods []subscription
		if err := committedSubscriptionPeriods(ctx, tx, row, now).Order("starts_at ASC, id ASC").Find(&periods).Error; err != nil {
			return nil, subscription{}, err
		}
		state := commerceBuyerPeriodState{periods: periods}
		var current, reserved subscription
		different := false
		for _, period := range periods {
			out.CommittedUntil = max(out.CommittedUntil, period.serviceExpiry())
			different = different || period.PlanID != row.PlanID
			if period.PlanID != periods[0].PlanID {
				out.Reason = "plan_change_scheduled"
			}
			if period.Status == subscriptionDelivered && period.StartsAt <= now.Unix() {
				current = period
			} else if period.Status == subscriptionQueued && reserved.ID == 0 {
				reserved = period
			}
		}
		state.current, state.reserved = current, reserved
		if current.ID != 0 {
			out.CurrentTier = current.PlanTier
			out.CurrentPlanName = current.PlanName
		}
		if out.Reason != "" {
			return out, subscription{}, nil
		}
		if reserved.ID == 0 && current.ID != 0 && current.PlanID != row.PlanID {
			if current.PlanTier > 0 && row.PlanTier > 0 && current.PlanTier != row.PlanTier {
				return evaluateCrossPlanChange(ctx, tx, row, current, now, out)
			}
			out.Reason = "plan_conflict"
			return out, subscription{}, nil
		}
		if different {
			out.Reason = "plan_conflict"
			return out, subscription{}, nil
		}
	}
	return finalizePeriodPreview(out, row), subscription{}, nil
}

func commercePurchasePeriodFromState(state commerceBuyerPeriodState, row subscription, now time.Time) (*v1.PurchasePreview, subscription) {
	out := &v1.PurchasePreview{TargetTier: row.PlanTier}
	if state.hasPending {
		out.Reason = "subscription_pending"
		return out, subscription{}
	}
	if row.VPNAccountID != nil && state.accountRenewalPending {
		out.Reason = "account_pending"
		return out, subscription{}
	}
	if state.pendingDown.ID != 0 {
		return downgradePendingPreview(out, state.pendingDown), subscription{}
	}
	if row.VPNAccountID != nil {
		if row.ProductID != 0 {
			return directPurchasePeriodFromState(state, row, now)
		}
		var current, reserved subscription
		different := false
		for _, period := range state.periods {
			out.CommittedUntil = max(out.CommittedUntil, period.serviceExpiry())
			different = different || period.PlanID != row.PlanID
			if period.PlanID != state.periods[0].PlanID {
				out.Reason = "plan_change_scheduled"
			}
			if period.Status == subscriptionDelivered && period.StartsAt <= now.Unix() {
				current = period
			} else if period.Status == subscriptionQueued && reserved.ID == 0 {
				reserved = period
			}
		}
		if current.ID != 0 {
			out.CurrentTier = current.PlanTier
			out.CurrentPlanName = current.PlanName
		}
		if out.Reason != "" {
			return out, subscription{}
		}
		if reserved.ID == 0 && current.ID != 0 && current.PlanID != row.PlanID {
			if current.PlanTier > 0 && row.PlanTier > 0 && current.PlanTier != row.PlanTier {
				return evaluateCrossPlanChangeFromState(state, row, current, now, out)
			}
			out.Reason = "plan_conflict"
			return out, subscription{}
		}
		if different {
			out.Reason = "plan_conflict"
			return out, subscription{}
		}
	}
	return finalizePeriodPreview(out, row), subscription{}
}

func downgradePendingPreview(out *v1.PurchasePreview, pendingDown subscription) *v1.PurchasePreview {
	out.Reason = "downgrade_pending"
	out.CommittedUntil = pendingDown.ExpiresAt
	if pendingDown.OrderID > 0 {
		out.PendingDowngradeOrderId = pendingDown.OrderID.String()
	}
	out.PendingDowngradeStartsAt = pendingDown.StartsAt
	return out
}

func finalizePeriodPreview(out *v1.PurchasePreview, row subscription) *v1.PurchasePreview {
	if out.CommittedUntil == 0 {
		out.Terms = &v1.PurchaseTerms{Action: "activate"}
		return out
	}
	expiry := out.CommittedUntil + int64(row.DurationDays)*86400
	if expiry > maxAccountExpiry {
		out.Reason = "schedule_limit"
		return out
	}
	out.Terms = &v1.PurchaseTerms{Action: "renew", Period: &v1.Reservation{StartsAt: out.CommittedUntil, ExpiresAt: expiry}}
	return out
}

func directPurchasePeriod(ctx context.Context, tx *gorm.DB, row subscription, now time.Time) (*v1.PurchasePreview, subscription, error) {
	out := &v1.PurchasePreview{TargetTier: row.PlanTier}
	rows := committedSubscriptionPeriods(ctx, tx, row, now).Session(&gorm.Session{})
	var current subscription
	err := rows.Where("status = ? AND starts_at <= ?", subscriptionDelivered, now.Unix()).
		Order("starts_at DESC, id DESC").Take(&current).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, subscription{}, err
	}
	var reserved subscription
	err = rows.Where("status = ?", subscriptionQueued).Order("starts_at, id").Take(&reserved).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, subscription{}, err
	}
	if reserved.ID == 0 && current.ID != 0 && current.PlanID != row.PlanID {
		out.CommittedUntil = current.serviceExpiry()
		out.CurrentTier = current.PlanTier
		out.CurrentPlanName = current.PlanName
		return evaluateCrossPlanChange(ctx, tx, row, current, now, out)
	}
	preview, sourceCycle := directPurchasePeriodFromState(commerceBuyerPeriodState{
		current:  current,
		reserved: reserved,
	}, row, now)
	return preview, sourceCycle, nil
}

func directPurchasePeriodFromState(state commerceBuyerPeriodState, row subscription, now time.Time) (*v1.PurchasePreview, subscription) {
	out := &v1.PurchasePreview{TargetTier: row.PlanTier}
	current, reserved := state.current, state.reserved
	out.CommittedUntil = current.serviceExpiry()
	if current.ID != 0 {
		out.CurrentTier = current.PlanTier
		out.CurrentPlanName = current.PlanName
	}
	switch {
	case reserved.ID != 0:
		out.CommittedUntil = max(out.CommittedUntil, reserved.serviceExpiry())
		out.Reason = "reservation_pending"
		if reserved.PlanID != row.PlanID {
			out.Reason = "plan_change_scheduled"
		}
	case current.ID == 0:
		out.Terms = &v1.PurchaseTerms{Action: "activate"}
	case current.PlanID != row.PlanID:
		return evaluateCrossPlanChangeFromState(state, row, current, now, out)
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
	return out, subscription{}
}

func evaluateCrossPlanChange(ctx context.Context, tx *gorm.DB, row, current subscription, now time.Time, out *v1.PurchasePreview) (*v1.PurchasePreview, subscription, error) {
	var state commerceBuyerPeriodState
	if current.PlanTier > 0 && row.PlanTier > current.PlanTier {
		if err := subscriptionRows(ctx, tx).
			Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ? AND starts_at > ?",
				current.ID, subscriptionDelivered, trafficPending, now.Unix()).
			Order("starts_at DESC, id DESC").Find(&state.pendingRenewals).Error; err != nil {
			return nil, subscription{}, err
		}
		if len(state.pendingRenewals) == 0 {
			state.sourceCycle = current
			cycle, err := currentRenewalTraffic(ctx, tx, current)
			if err != nil {
				return nil, subscription{}, err
			}
			if cycle.ID != 0 {
				state.sourceCycle = cycle
			}
		}
	}
	preview, sourceCycle := evaluateCrossPlanChangeFromState(state, row, current, now, out)
	return preview, sourceCycle, nil
}

func evaluateCrossPlanChangeFromState(state commerceBuyerPeriodState, row, current subscription, now time.Time, out *v1.PurchasePreview) (*v1.PurchasePreview, subscription) {
	currentTier := current.PlanTier
	targetTier := row.PlanTier
	out.CurrentTier = currentTier
	out.CurrentPlanName = current.PlanName
	out.TargetTier = targetTier
	out.CommittedUntil = current.serviceExpiry()
	if currentTier <= 0 || targetTier <= 0 || targetTier == currentTier {
		out.Reason = "plan_conflict"
		return out, subscription{}
	}
	if targetTier > currentTier {
		if len(state.pendingRenewals) > 0 {
			out.Reason = "pending_renewals_must_refund"
			for _, r := range state.pendingRenewals {
				if r.OrderID > 0 {
					out.PendingRenewalOrderIds = append(out.PendingRenewalOrderIds, r.OrderID.String())
				}
			}
			return out, subscription{}
		}
		sourceCycle := state.sourceCycle
		if sourceCycle.ID == 0 {
			sourceCycle = current
		}
		if sourceCycle.StartsAt <= 0 || sourceCycle.ExpiresAt <= sourceCycle.StartsAt {
			out.Reason = "plan_conflict"
			return out, subscription{}
		}
		sourceOrderID := ""
		if sourceCycle.OrderID > 0 {
			sourceOrderID = sourceCycle.OrderID.String()
		}
		out.Terms = &v1.PurchaseTerms{
			Action: "upgrade",
			Upgrade: &v1.UpgradeTerms{
				SourceSubscriptionId: current.ID.String(),
				SourceOrderId:        sourceOrderID,
				SourceTier:           currentTier,
				TargetTier:           targetTier,
				SourceStartsAt:       sourceCycle.StartsAt,
				SourceExpiresAt:      sourceCycle.ExpiresAt,
				SourceQuotaBytes:     sourceCycle.QuotaBytes,
				SourceUsedBytes:      0,
				PreviewedAt:          now.Unix(),
			},
		}
		return out, sourceCycle
	}
	startsAt := current.serviceExpiry()
	expiresAt := startsAt + int64(row.DurationDays)*86400
	if expiresAt > maxAccountExpiry {
		out.Reason = "schedule_limit"
		return out, subscription{}
	}
	out.Terms = &v1.PurchaseTerms{
		Action: "downgrade",
		Downgrade: &v1.DowngradeTerms{
			SourceSubscriptionId: current.ID.String(),
			SourceTier:           currentTier,
			TargetTier:           targetTier,
			StartsAt:             startsAt,
			ExpiresAt:            expiresAt,
		},
	}
	return out, subscription{}
}

func samePurchaseTerms(submitted, expected *v1.PurchaseTerms) bool {
	if submitted == nil || expected == nil {
		return submitted == nil && expected == nil
	}
	if submitted.GetAction() == "upgrade" && expected.GetAction() == "upgrade" {
		su, eu := submitted.GetUpgrade(), expected.GetUpgrade()
		if su == nil || eu == nil {
			return false
		}
		return su.GetSourceSubscriptionId() == eu.GetSourceSubscriptionId() &&
			sameOptionalOrderID(su.GetSourceOrderId(), eu.GetSourceOrderId()) &&
			su.GetSourceTier() == eu.GetSourceTier() &&
			su.GetTargetTier() == eu.GetTargetTier() &&
			su.GetSourceStartsAt() == eu.GetSourceStartsAt() &&
			su.GetSourceExpiresAt() == eu.GetSourceExpiresAt() &&
			su.GetSourceQuotaBytes() == eu.GetSourceQuotaBytes()
	}
	return proto.Equal(submitted, expected)
}

func sameOptionalOrderID(a, b string) bool {
	if a == "" {
		a = "0"
	}
	if b == "" {
		b = "0"
	}
	return a == b
}

func accountRenewalPending(ctx context.Context, db *gorm.DB, row subscription, now time.Time) (bool, error) {
	if row.VPNAccountID == nil {
		return false, nil
	}
	nowUnix := now.Unix()
	var count int64
	err := subscriptionRows(ctx, db).Where(`owner_user_id = ? AND vpn_account_id = ? AND
		((renewal_subscription_id IS NOT NULL AND cancel_state = 0 AND
			(status BETWEEN ? AND ?
			OR traffic_state = ?
			OR (status = ? AND traffic_state = ? AND starts_at <= ? AND expires_at > ?)))
		OR (change_type = ? AND cancel_state = 0 AND status BETWEEN ? AND ?)
		OR cancel_state = ? OR reset_state = ?)`,
		row.OwnerUserID, row.VPNAccountID,
		subscriptionQueued, subscriptionConfirming,
		trafficPrepared,
		subscriptionDelivered, trafficPending, nowUnix, nowUnix,
		"upgrade", subscriptionQueued, subscriptionConfirming,
		cancelCancelling, resetPending).Count(&count).Error
	return count > 0, err
}

func committedSubscriptionPeriods(ctx context.Context, db *gorm.DB, row subscription, now time.Time) *gorm.DB {
	return subscriptionRows(ctx, db).Where("owner_user_id = ? AND vpn_account_id = ? AND renewal_subscription_id IS NULL AND cancel_state = 0 AND superseded_by_id IS NULL AND GREATEST(expires_at, service_expires_at) > ?",
		row.OwnerUserID, row.VPNAccountID, now.Unix()).
		Where("(status = ? OR (status = ? AND holds_slot = ? AND starts_at > 0))",
			subscriptionDelivered, subscriptionQueued, subscriptionSlotFree)
}
