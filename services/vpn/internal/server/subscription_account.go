package server

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/go-blade/services/vpn/internal/marzban"
	"gorm.io/gorm"
)

var (
	errSubscriptionAccountChanged = errors.New("VPN 订阅的远端账户身份已变化")
	errSubscriptionInboundMissing = errors.New("VPN 订阅的目标节点已缺失")
)

func periodVerificationFailure(err error) string {
	switch {
	case errors.Is(err, errSubscriptionAccountChanged), errors.Is(err, marzban.ErrNotFound):
		return "account_identity_changed"
	case errors.Is(err, errSubscriptionInboundMissing):
		return "inbound_unavailable"
	case errors.Is(err, marzban.ErrInboundMismatch):
		return "inbound_readback_mismatch"
	default:
		return "inbound_check_unavailable"
	}
}

func subscriptionAccountMatches(row subscription, account accountBinding, snapshot marzban.AccountSnapshot) bool {
	return row.RemoteCreatedAt != "" && row.RemoteCreatedAt == account.RemoteCreatedAt &&
		snapshot.CreatedAt == account.RemoteCreatedAt && snapshot.Username == account.Username
}

// applyScopedPeriod 在原账户收敛整组授权，并从独立读回确认实际状态。
func (s *Server) applyScopedPeriod(ctx context.Context, row *subscription, panel Panel, writer AccountWriter,
	account accountBinding, change marzban.AccountChange, snapshot *marzban.AccountSnapshot) error {
	if snapshot == nil {
		current, err := panel.Account(ctx, account.Username)
		if errors.Is(err, marzban.ErrNotFound) {
			return errSubscriptionAccountChanged
		}
		if err != nil {
			return err
		}
		snapshot = &current
	}
	if !subscriptionAccountMatches(*row, account, *snapshot) {
		return errSubscriptionAccountChanged
	}
	if _, ok := snapshot.Inbounds[row.Protocol]; !ok || len(snapshot.Inbounds) != 1 {
		return marzban.ErrUnsafeChange
	}
	if change.Matches(*snapshot) && row.ResetState != resetPending {
		return nil
	}
	if err := s.checkPublishedSubscriptionInbounds(ctx, *row); err != nil {
		if errors.Is(err, marzban.ErrInboundMismatch) {
			return errSubscriptionInboundMissing
		}
		return err
	}
	if err := checkRemoteInboundTarget(ctx, panel, *row); err != nil {
		if errors.Is(err, marzban.ErrInboundMismatch) {
			return errSubscriptionInboundMissing
		}
		return err
	}
	if row.ResetState == resetPending {
		var err error
		snapshot, err = s.executeResetTraffic(ctx, row, panel, writer, account, snapshot)
		if err != nil {
			return err
		}
	}
	if !change.Matches(*snapshot) {
		if _, err := writer.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change); err != nil {
			return err
		}
	}
	confirmed, err := panel.Account(ctx, account.Username)
	if errors.Is(err, marzban.ErrNotFound) {
		return errSubscriptionAccountChanged
	}
	if err != nil {
		return err
	}
	if !subscriptionAccountMatches(*row, account, confirmed) {
		return errSubscriptionAccountChanged
	}
	if !change.Matches(confirmed) {
		return marzban.ErrInboundMismatch
	}
	return nil
}

func (s *Server) subscriptionAccount(ctx context.Context, row subscription) (accountBinding, error) {
	var account accountBinding
	if row.VPNAccountID == nil {
		return account, gorm.ErrRecordNotFound
	}
	err := ownerAccounts(ctx, s.db, row.OwnerUserID).Where("id = ? AND panel_key = ? AND status = 1",
		*row.VPNAccountID, row.PanelKey).Take(&account).Error
	return account, err
}

func (s *Server) dispatchSubscriptionToAccount(ctx context.Context, row subscription, panel Panel, writer AccountWriter) {
	now := time.Now().UTC()
	if row.CancelState != cancelNone {
		return
	}
	if row.ExpiresAt != 0 && row.ExpiresAt <= now.Unix() {
		s.rejectSubscription(ctx, row, "cycle_elapsed")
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
	if err == nil && snapshot.Status == "disabled" && !isRemoteExpiredOrLimited(snapshot, now.Unix()) {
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
	if row.StartsAt == 0 {
		row.StartsAt = time.Now().Unix()
		row.ExpiresAt = row.StartsAt + int64(row.DurationDays)*86400
	}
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
		ready, err := canDispatchSubscriptionToAccount(ctx, tx, row, now)
		if err != nil || !ready {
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
			"reset_state": row.ResetState, "reset_pre_offset": row.ResetPreOffset,
			"usage_baseline": 0, "starts_at": row.StartsAt, "expires_at": row.ExpiresAt,
			"holds_slot": subscriptionSlotHeld,
		})
		started = res.RowsAffected == 1
		return res.Error
	})
	if err != nil || !started {
		return
	}
	row.Status = subscriptionSending
	s.applySubscriptionToAccount(ctx, row, panel, writer, true, &snapshot)
}

func canDispatchSubscriptionToAccount(ctx context.Context, tx *gorm.DB, row subscription, now time.Time) (bool, error) {
	pending, err := accountRenewalPending(ctx, tx, row, now)
	if err != nil || pending {
		return false, err
	}
	var count int64
	if err := tx.WithContext(ctx).Model(&accountOperation{}).
		Where("tenant_id = ? AND account_id = ? AND status IN (1, 2, 3) AND is_deleted = 0", row.TenantID, *row.VPNAccountID).Count(&count).Error; err != nil || count > 0 {
		return false, err
	}
	if row.HoldsSlot == subscriptionSlotHeld {
		return true, nil
	}
	if err := releaseExpiredSubscription(ctx, tx, row.OwnerUserID, now); err != nil {
		return false, err
	}
	err = subscriptionRows(ctx, tx).Where(`((holds_slot = 1 AND is_deleted = 0 AND owner_user_id = ?) OR
		(vpn_account_id = ? AND id <> ? AND cancel_state = 0 AND starts_at < ? AND status BETWEEN ? AND ?))`,
		row.OwnerUserID, *row.VPNAccountID, row.ID, row.StartsAt, subscriptionQueued, subscriptionConfirming).Count(&count).Error
	return count == 0, err
}

// verifyFrozenSubscriptionApplied 在账户处于冻结态时处理在途变更：首次发送直接拒单，重试先回读远端核对是否已生效。
func (s *Server) verifyFrozenSubscriptionApplied(
	ctx context.Context,
	row *subscription,
	panel Panel,
	account accountBinding,
	fresh bool,
	baseChange marzban.AccountChange,
) bool {
	if fresh {
		s.rejectSubscription(ctx, *row, "account_frozen")
		return false
	}
	snapshot, readErr := panel.Account(ctx, account.Username)
	if readErr != nil {
		if row.InboundTags != nil {
			s.markScopedSubscriptionUncertain(ctx, *row, readErr)
		}
		return false
	}
	if row.InboundTags != nil && !subscriptionAccountMatches(*row, account, snapshot) {
		s.markScopedSubscriptionUncertain(ctx, *row, errSubscriptionAccountChanged)
		return false
	}
	if snapshot.CreatedAt != account.RemoteCreatedAt || !baseChange.Matches(snapshot) {
		if row.InboundTags != nil {
			s.markScopedSubscriptionUncertain(ctx, *row, marzban.ErrInboundMismatch)
			return false
		}
		s.rejectSubscription(ctx, *row, "account_frozen")
		return false
	}
	if row.ResetState == resetPending {
		applied, resetErr := isResetApplied(snapshot, row.ResetPreOffset)
		if resetErr != nil {
			return false
		}
		if !applied {
			s.rejectSubscription(ctx, *row, "account_frozen")
			return false
		}
		row.ResetState = resetDone
	}
	return true
}

func (s *Server) applySubscriptionToAccount(ctx context.Context, row subscription, panel Panel, writer AccountWriter, fresh bool, snapOpt *marzban.AccountSnapshot) {
	account, err := s.subscriptionAccount(ctx, row)
	if err != nil {
		if row.InboundTags != nil && errors.Is(err, gorm.ErrRecordNotFound) {
			s.markScopedSubscriptionUncertain(ctx, row, errSubscriptionAccountChanged)
		}
		return
	}
	quota := row.QuotaBytes
	// 干净配额与重置状态在发送前已落库。重试先由面板读回核对，已生效的 /reset 或配额变更无需再发。
	baseChange := marzban.AccountChange{
		QuotaBytes: &quota, ExpiresAt: &row.ExpiresAt, DisableAutomaticReset: true, Inbounds: row.inboundTarget(),
	}
	if account.isFrozen() {
		if !s.verifyFrozenSubscriptionApplied(ctx, &row, panel, account, fresh, baseChange) {
			return
		}
	} else {
		change := baseChange
		if row.ExpiresAt > time.Now().Unix() {
			if snapOpt == nil && !fresh {
				snap, readErr := panel.Account(ctx, account.Username)
				if readErr != nil {
					if row.InboundTags != nil {
						s.markScopedSubscriptionUncertain(ctx, row, readErr)
					}
					return
				}
				snapOpt = &snap
			}
			if snapOpt != nil && snapOpt.Status == "disabled" {
				enable := true
				change.Enabled = &enable
			}
			if row.InboundTags != nil {
				err = s.applyScopedPeriod(ctx, &row, panel, writer, account, change, snapOpt)
			} else if row.ResetState == resetPending {
				snapOpt, err = s.executeResetTraffic(ctx, &row, panel, writer, account, snapOpt)
			}
			if err == nil && row.InboundTags == nil {
				_, err = writer.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change)
			}
		} else {
			snapshot, readErr := panel.Account(ctx, account.Username)
			if row.InboundTags != nil && !s.verifyElapsedScopedPeriod(ctx, row, account, baseChange, snapshot, readErr) {
				return
			}
			if readErr != nil || snapshot.CreatedAt != account.RemoteCreatedAt || !baseChange.Matches(snapshot) {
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
	}
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if err == nil {
		res := s.transitionSubscription(save, s.db, row, subscriptionDelivered, map[string]any{
			"remote_created_at": account.RemoteCreatedAt,
			"reset_state":       row.ResetState,
			"failure_code":      "",
			"next_attempt":      nil,
			"lease_token":       0,
		})
		if res.Error == nil && res.RowsAffected == 1 {
			s.invalidateSubLinksForAccount(save, row.TenantID, account.PanelKey, account.ID)
		}
		return
	}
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
}

func (s *Server) verifyElapsedScopedPeriod(ctx context.Context, row subscription, account accountBinding,
	change marzban.AccountChange, snapshot marzban.AccountSnapshot, readErr error) bool {
	if readErr == nil {
		switch {
		case !subscriptionAccountMatches(row, account, snapshot):
			readErr = errSubscriptionAccountChanged
		case !change.Matches(snapshot):
			readErr = marzban.ErrInboundMismatch
		}
	}
	if readErr != nil {
		s.markScopedSubscriptionUncertain(ctx, row, readErr)
	}
	return readErr == nil
}

func (s *Server) handleScopedPeriodWriteError(ctx context.Context, row subscription, fresh bool, err error) {
	if fresh && errors.Is(err, errSubscriptionInboundMissing) {
		s.rejectSubscription(ctx, row, "inbound_unavailable")
		return
	}
	if fresh && !errors.Is(err, marzban.ErrWriteNotSent) && (errors.Is(err, marzban.ErrWriteRejected) || err == marzban.ErrUnsafeChange) {
		s.rejectSubscription(ctx, row, "panel_rejected")
		return
	}
	s.markScopedSubscriptionUncertain(ctx, row, err)
}

func (s *Server) markScopedSubscriptionUncertain(ctx context.Context, row subscription, reason error) {
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if err := s.transitionSubscription(save, s.db, row, subscriptionUncertain,
		map[string]any{"failure_code": periodVerificationFailure(reason)}).Error; err != nil {
		logVPNSubscriptionError(ctx, row, "record_inbound_verification", err)
	}
}
