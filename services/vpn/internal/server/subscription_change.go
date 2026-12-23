package server

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/go-blade/services/vpn/internal/marzban"
	"gorm.io/gorm"
)

func (s *Server) processUpgradeSubscription(ctx context.Context, row subscription, panelID int64, panel Panel, writer AccountWriter) error {
	if row.CancelState != cancelNone {
		return nil
	}
	switch row.Status {
	case subscriptionQueued:
		version, err := s.cachedPanelVersion(ctx, panelID, panel)
		if err != nil {
			logVPNSubscriptionError(ctx, row, "panel_version", err)
			return err
		}
		if version != "0.8.4" && version != "v0.8.4" {
			logVPNSubscriptionReason(ctx, row, "panel_version", "unsupported_panel_version")
			s.rejectSubscription(ctx, row, "unsupported_panel_version")
			return nil
		}
		if allowed, err := s.checkQueuedSubscriptionInbounds(ctx, panel, row); !allowed || err != nil {
			return err
		}
		s.dispatchUpgradeSubscription(ctx, row, panel, writer)
		return nil
	case subscriptionSending, subscriptionUncertain:
		s.applyUpgradeSubscription(ctx, row, panel, writer, false, nil)
		return nil
	}
	return nil
}

func (s *Server) dispatchUpgradeSubscription(ctx context.Context, row subscription, panel Panel, writer AccountWriter) {
	now := time.Now().UTC()
	if row.CancelState != cancelNone {
		return
	}
	if row.ExpiresAt != 0 && row.ExpiresAt <= now.Unix() {
		s.rejectSubscription(ctx, row, "cycle_elapsed")
		return
	}
	if row.SourceSubscriptionID == nil {
		s.rejectSubscription(ctx, row, "source_subscription_unavailable")
		return
	}
	account, err := s.subscriptionAccount(ctx, row)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		s.rejectSubscription(ctx, row, "account_unavailable")
	}
	if err != nil {
		return
	}
	if account.isFrozen() {
		s.rejectSubscription(ctx, row, "account_frozen")
		return
	}
	snapshot, err := panel.Account(ctx, account.Username)
	if errors.Is(err, marzban.ErrNotFound) || (err == nil &&
		(snapshot.CreatedAt != account.RemoteCreatedAt || snapshot.Status == "on_hold")) {
		s.rejectSubscription(ctx, row, "account_unavailable")
		return
	}
	if err == nil && snapshot.Status == "disabled" {
		s.rejectSubscription(ctx, row, "account_frozen")
		return
	}
	if err != nil {
		return
	}
	if row.InboundTags != nil && !subscriptionAccountMatches(row, account, snapshot) {
		s.rejectSubscription(ctx, row, "account_identity_changed")
		return
	}
	resetState, resetPreOffset, ok := prepareResetFields(snapshot)
	if !ok || *snapshot.UsedBytes > math.MaxInt64-row.QuotaBytes {
		s.rejectSubscription(ctx, row, "account_unavailable")
		return
	}
	row.ResetState, row.ResetPreOffset, row.UsageBaseline = resetState, resetPreOffset, 0

	var started bool
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		var freshAcct accountBinding
		if err := ownerAccounts(ctx, tx, row.OwnerUserID).Where("id = ?", *row.VPNAccountID).Take(&freshAcct).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return s.transitionSubscription(ctx, tx, row, subscriptionRejected, rejectionFields("account_unavailable")).Error
			}
			return err
		}
		if freshAcct.isFrozen() {
			return s.transitionSubscription(ctx, tx, row, subscriptionRejected, rejectionFields("account_frozen")).Error
		}
		var src subscription
		err := subscriptionRows(ctx, tx).
			Where("id = ? AND owner_user_id = ? AND status = ? AND holds_slot = ? AND superseded_by_id IS NULL AND cancel_state = 0",
				*row.SourceSubscriptionID, row.OwnerUserID, subscriptionDelivered, subscriptionSlotHeld).
			Take(&src).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return s.transitionSubscription(ctx, tx, row, subscriptionRejected, rejectionFields("source_subscription_unavailable")).Error
		}
		if err != nil {
			return err
		}
		var pendingRenewals int64
		if err := subscriptionRows(ctx, tx).
			Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ? AND starts_at > ?",
				src.ID, subscriptionDelivered, trafficPending, now.Unix()).
			Count(&pendingRenewals).Error; err != nil {
			return err
		}
		if pendingRenewals > 0 {
			return s.transitionSubscription(ctx, tx, row, subscriptionRejected, rejectionFields("pending_renewals_must_refund")).Error
		}
		var pendingDown int64
		if err := subscriptionRows(ctx, tx).
			Where("owner_user_id = ? AND change_type = ? AND cancel_state = 0 AND status = ? AND expires_at > ?",
				row.OwnerUserID, "downgrade", subscriptionQueued, now.Unix()).
			Count(&pendingDown).Error; err != nil {
			return err
		}
		if pendingDown > 0 {
			return s.transitionSubscription(ctx, tx, row, subscriptionRejected, rejectionFields("downgrade_pending")).Error
		}
		ready, err := renewalAccountIdle(ctx, tx, row)
		if err != nil || !ready {
			return err
		}
		var pendingTraffic int64
		if err := subscriptionRows(ctx, tx).Where(
			"vpn_account_id = ? AND cancel_state = 0 AND (traffic_state = ? OR (renewal_subscription_id IS NOT NULL AND status = ? AND traffic_state = ? AND starts_at <= ? AND expires_at > ?))",
			row.VPNAccountID, trafficPrepared, subscriptionDelivered, trafficPending, now.Unix(), now.Unix(),
		).Count(&pendingTraffic).Error; err != nil || pendingTraffic > 0 {
			return err
		}
		target, err := s.lockPanelTarget(ctx, tx, row.PanelKey, false)
		if err != nil {
			return err
		}
		if target.ID != row.PanelID || target.Status != 1 {
			return s.transitionSubscription(ctx, tx, row, subscriptionRejected, rejectionFields("panel_unavailable")).Error
		}
		res := s.transitionSubscription(ctx, tx, row, subscriptionSending, map[string]any{
			"reset_state":      row.ResetState,
			"reset_pre_offset": row.ResetPreOffset,
			"usage_baseline":   0,
		})
		started = res.RowsAffected == 1
		return res.Error
	})
	if err != nil || !started {
		return
	}
	row.Status = subscriptionSending
	s.applyUpgradeSubscription(ctx, row, panel, writer, true, &snapshot)
}

func (s *Server) applyUpgradeSubscription(ctx context.Context, row subscription, panel Panel, writer AccountWriter, fresh bool, snapOpt *marzban.AccountSnapshot) {
	if row.SourceSubscriptionID == nil {
		return
	}
	account, err := s.subscriptionAccount(ctx, row)
	if err != nil {
		if row.InboundTags != nil && errors.Is(err, gorm.ErrRecordNotFound) {
			s.markScopedSubscriptionUncertain(ctx, row, errSubscriptionAccountChanged)
		}
		return
	}
	quota := row.QuotaBytes
	change := marzban.AccountChange{QuotaBytes: &quota, ExpiresAt: &row.ExpiresAt, DisableAutomaticReset: true, Inbounds: row.inboundTarget()}
	if account.isFrozen() {
		if !s.verifyFrozenSubscriptionApplied(ctx, &row, panel, account, fresh, change) {
			return
		}
	} else if row.ExpiresAt > time.Now().Unix() {
		if row.InboundTags != nil {
			err = s.applyScopedPeriod(ctx, &row, panel, writer, account, change, snapOpt)
		} else {
			if row.ResetState == resetPending {
				snapOpt, err = s.executeResetTraffic(ctx, &row, panel, writer, account, snapOpt)
			}
			if err == nil && (snapOpt == nil || !change.Matches(*snapOpt)) {
				_, err = writer.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change)
			}
		}
	} else {
		snapshot, readErr := panel.Account(ctx, account.Username)
		if row.InboundTags != nil && !s.verifyElapsedScopedPeriod(ctx, row, account, change, snapshot, readErr) {
			return
		}
		if readErr != nil || snapshot.CreatedAt != account.RemoteCreatedAt || !change.Matches(snapshot) {
			return
		}
		if row.ResetState == resetPending {
			applied, resetErr := isResetApplied(snapshot, row.ResetPreOffset)
			if resetErr != nil || !applied {
				return
			}
			row.ResetState = resetDone
		}
	}

	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if err != nil {
		if row.InboundTags != nil {
			s.handleScopedPeriodWriteError(save, row, fresh, err)
			return
		}
		if fresh && !errors.Is(err, marzban.ErrWriteNotSent) && (errors.Is(err, marzban.ErrWriteRejected) ||
			err == marzban.ErrUnsafeChange || errors.Is(err, marzban.ErrNotFound)) {
			s.rejectSubscription(save, row, "panel_rejected")
			return
		}
		if row.Status == subscriptionSending {
			s.transitionSubscription(save, s.db, row, subscriptionUncertain, nil)
		}
		return
	}

	now := time.Now().UTC()
	txErr := s.db.WithContext(save).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(save, tx, row.OwnerUserID); err != nil {
			return err
		}
		// 必须先释放旧主订阅 holds_slot=0，再交付新升档订阅 holds_slot=1，避免冲突 uk_vpn_sub_active_owner 索引。
		resOld := subscriptionRows(save, tx).
			Where("id = ? AND owner_user_id = ? AND holds_slot = ? AND superseded_by_id IS NULL",
				*row.SourceSubscriptionID, row.OwnerUserID, subscriptionSlotHeld).
			Updates(map[string]any{
				"holds_slot":         subscriptionSlotFree,
				"superseded_by_id":   row.ID,
				"superseded_at":      row.StartsAt,
				"service_expires_at": row.StartsAt,
				"update_user":        0,
				"update_time":        now,
			})
		if resOld.Error != nil {
			return resOld.Error
		}
		if resOld.RowsAffected != 1 {
			return gorm.ErrRecordNotFound
		}
		resNew := s.transitionSubscription(save, tx, row, subscriptionDelivered, map[string]any{
			"holds_slot":         subscriptionSlotHeld,
			"service_expires_at": row.ExpiresAt,
			"remote_created_at":  account.RemoteCreatedAt,
			"reset_state":        row.ResetState,
			"failure_code":       "",
			"next_attempt":       nil,
			"lease_token":        0,
		})
		if resNew.Error != nil {
			return resNew.Error
		}
		if resNew.RowsAffected != 1 {
			return gorm.ErrRecordNotFound
		}
		return nil
	})
	if txErr != nil {
		logVPNSubscriptionError(save, row, "upgrade_commit", txErr)
		if row.Status == subscriptionSending {
			s.transitionSubscription(save, s.db, row, subscriptionUncertain, nil)
		}
		return
	}
	if row.VPNAccountID != nil {
		s.invalidateSubLink(save, row.TenantID, row.PanelKey, *row.VPNAccountID, *row.SourceSubscriptionID)
		s.invalidateSubLink(save, row.TenantID, row.PanelKey, *row.VPNAccountID, row.ID)
	}
}
