// Package server 实现 VPN 业务和内网履约服务。
package server

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/services/vpn/internal/marzban"
	"gorm.io/gorm"
)

var (
	vpnColCacheMu sync.RWMutex
	vpnColCache   = make(map[any]struct{})
)

func vpnDBCacheKey(db *gorm.DB) any {
	if db.Config != nil && db.Config.ConnPool != nil && reflect.TypeOf(db.Config.ConnPool).Comparable() {
		return db.Config.ConnPool
	}
	return db
}

func hasSubscriptionLifecycleCols(db *gorm.DB) bool {
	if db == nil || db.Dialector == nil || db.Dialector.Name() != database.DriverPostgres {
		return true
	}
	m := db.Migrator()
	if m == nil {
		return true
	}
	key := vpnDBCacheKey(db)
	vpnColCacheMu.RLock()
	_, hit := vpnColCache[key]
	vpnColCacheMu.RUnlock()
	if hit {
		return true
	}
	if !m.HasColumn(&subscription{}, "cancel_state") {
		return false
	}
	vpnColCacheMu.Lock()
	if len(vpnColCache) >= 4096 {
		clear(vpnColCache)
	}
	vpnColCache[key] = struct{}{}
	vpnColCacheMu.Unlock()
	return true
}

func renewalRoot(ctx context.Context, db *gorm.DB, row subscription) (subscription, error) {
	var root subscription
	query := subscriptionRows(ctx, db).Where(`id = ? AND owner_user_id = ? AND vpn_account_id = ?
		AND panel_id = ? AND panel_key = ? AND product_id = ? AND plan_id = ?
		AND status = ? AND renewal_subscription_id IS NULL`, row.RenewalSubscriptionID,
		row.OwnerUserID, row.VPNAccountID, row.PanelID, row.PanelKey, row.ProductID, row.PlanID,
		subscriptionDelivered)
	if hasSubscriptionLifecycleCols(db) {
		query = query.Where("cancel_state = 0 AND superseded_by_id IS NULL")
	}
	err := query.Take(&root).Error
	return root, err
}

func (s *Server) processDirectRenewal(ctx context.Context, row subscription, panelID int64, panel Panel, writer AccountWriter) {
	fresh := row.Status == subscriptionQueued
	if fresh {
		version, err := s.cachedPanelVersion(ctx, panelID, panel)
		if err != nil {
			return
		}
		if version != "0.8.4" && version != "v0.8.4" {
			s.rejectDirectRenewal(ctx, row, "unsupported_panel_version")
			return
		}
	}
	account, err := s.subscriptionAccount(ctx, row)
	if err != nil {
		if fresh && errors.Is(err, gorm.ErrRecordNotFound) {
			s.rejectDirectRenewal(ctx, row, "account_unavailable")
		} else if row.InboundTags != nil && errors.Is(err, gorm.ErrRecordNotFound) {
			s.markScopedSubscriptionUncertain(ctx, row, errSubscriptionAccountChanged)
		}
		return
	}
	if fresh && account.isFrozen() {
		s.rejectDirectRenewal(ctx, row, "account_frozen")
		return
	}
	if row.RemoteCreatedAt == "" || row.RemoteCreatedAt != account.RemoteCreatedAt {
		if fresh {
			s.rejectDirectRenewal(ctx, row, "account_unavailable")
		} else if row.InboundTags != nil {
			s.markScopedSubscriptionUncertain(ctx, row, errSubscriptionAccountChanged)
		}
		return
	}
	snapshot, err := panel.Account(ctx, account.Username)
	if err != nil || snapshot.CreatedAt != account.RemoteCreatedAt || snapshot.Username != account.Username ||
		snapshot.Status == "on_hold" || snapshot.ExpiresAt == nil {
		if fresh && (err == nil || errors.Is(err, marzban.ErrNotFound)) {
			s.rejectDirectRenewal(ctx, row, "account_unavailable")
		} else if row.InboundTags != nil && !fresh && (err == nil || errors.Is(err, marzban.ErrNotFound)) {
			s.markScopedSubscriptionUncertain(ctx, row, errSubscriptionAccountChanged)
		}
		return
	}
	change := marzban.AccountChange{ExpiresAt: &row.ExpiresAt, PreviousExpiry: &row.StartsAt}
	if !fresh && change.Matches(snapshot) {
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		s.confirmDirectRenewal(save, row)
		return
	}
	if account.isFrozen() || snapshot.Status == "disabled" {
		if row.InboundTags != nil && !fresh {
			s.markScopedSubscriptionUncertain(ctx, row, marzban.ErrUnavailable)
			return
		}
		s.rejectDirectRenewal(ctx, row, "account_frozen")
		return
	}
	if fresh {
		if *snapshot.ExpiresAt != row.StartsAt || row.StartsAt <= time.Now().Unix() {
			s.rejectDirectRenewal(ctx, row, "purchase_terms_changed")
			return
		}
		if !s.beginDirectRenewal(ctx, row) {
			return
		}
		row.Status = subscriptionSending
	}
	if !change.Matches(snapshot) {
		if *snapshot.ExpiresAt != row.StartsAt || row.ExpiresAt <= time.Now().Unix() {
			return
		}
		snapshot, err = writer.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change)
	}
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	switch {
	case err == nil && change.Matches(snapshot) && snapshot.CreatedAt == account.RemoteCreatedAt &&
		snapshot.Username == account.Username:
		s.confirmDirectRenewal(save, row)
	case fresh && errors.Is(err, marzban.ErrWriteNotSent):
		s.transitionSubscription(save, s.db, row, subscriptionQueued, nil)
	case fresh && (errors.Is(err, marzban.ErrWriteRejected) || err == marzban.ErrUnsafeChange):
		s.rejectDirectRenewal(save, row, "panel_rejected")
	case row.Status == subscriptionSending:
		s.transitionSubscription(save, s.db, row, subscriptionUncertain, nil)
	}
}

func (s *Server) beginDirectRenewal(ctx context.Context, row subscription) bool {
	var started bool
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		var freshAcct accountBinding
		if err := ownerAccounts(ctx, tx, row.OwnerUserID).Where("id = ?", *row.VPNAccountID).Take(&freshAcct).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return s.rejectDirectRenewalIn(ctx, tx, row, "account_unavailable")
			}
			return err
		}
		root, err := renewalRoot(ctx, tx, row)
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if root.serviceExpiry() != row.StartsAt || row.StartsAt <= time.Now().Unix() {
			return s.rejectDirectRenewalIn(ctx, tx, row, "purchase_terms_changed")
		}
		target, err := s.lockPanelTarget(ctx, tx, row.PanelKey, false)
		if err != nil {
			return err
		}
		if target.ID != row.PanelID || target.Status != 1 {
			return s.rejectDirectRenewalIn(ctx, tx, row, "panel_unavailable")
		}
		ready, err := renewalAccountIdle(ctx, tx, row)
		if err != nil || !ready {
			return err
		}
		var writing int64
		err = subscriptionRows(ctx, tx).Where("vpn_account_id = ? AND id <> ? AND traffic_state = ?",
			row.VPNAccountID, row.ID, trafficPrepared).Count(&writing).Error
		if err != nil || writing != 0 {
			return err
		}
		res := s.transitionSubscription(ctx, tx, row, subscriptionSending, nil)
		started = res.RowsAffected == 1
		return res.Error
	})
	return err == nil && started
}

func renewalAccountIdle(ctx context.Context, tx *gorm.DB, row subscription) (bool, error) {
	var writing int64
	err := exactVPNTenant(tx.WithContext(ctx).Model(&accountOperation{}), "tenant_id", row.TenantID).
		Where("account_id = ? AND status IN (1, 2, 3) AND is_deleted = 0", row.VPNAccountID).Count(&writing).Error
	if err != nil || writing != 0 {
		return false, err
	}
	err = subscriptionRows(ctx, tx).Where("vpn_account_id = ? AND id <> ? AND (status BETWEEN ? AND ? OR cancel_state = ? OR reset_state = ?)",
		row.VPNAccountID, row.ID, subscriptionSending, subscriptionConfirming, cancelCancelling, resetPending).Count(&writing).Error
	return writing == 0, err
}

func (s *Server) confirmDirectRenewal(ctx context.Context, row subscription) {
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		var freshAcct accountBinding
		if err := ownerAccounts(ctx, tx, row.OwnerUserID).Where("id = ?", *row.VPNAccountID).Take(&freshAcct).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return s.rejectDirectRenewalIn(ctx, tx, row, "account_unavailable")
			}
			return err
		}
		root, err := renewalRoot(ctx, tx, row)
		if err != nil {
			return err
		}
		if root.serviceExpiry() != row.StartsAt {
			return gorm.ErrRecordNotFound
		}
		res := s.transitionSubscription(ctx, tx, row, subscriptionDelivered, map[string]any{
			"next_attempt": nil, "lease_token": 0, "traffic_next_attempt": time.Unix(row.StartsAt, 0).UTC(), "failure_code": "",
		})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return gorm.ErrRecordNotFound
		}
		return subscriptionRows(ctx, tx).Where("id = ?", root.ID).Updates(map[string]any{
			"service_expires_at": row.ExpiresAt, "update_time": time.Now().UTC(), "update_user": 0,
		}).Error
	})
	if err == nil && row.VPNAccountID != nil && row.RenewalSubscriptionID != nil {
		s.invalidateSubLink(ctx, row.TenantID, row.PanelKey, *row.VPNAccountID, *row.RenewalSubscriptionID)
	}
}

func (s *Server) rejectDirectRenewal(ctx context.Context, row subscription, reason string) {
	_ = s.rejectDirectRenewalIn(ctx, s.db, row, reason)
}

func (s *Server) rejectDirectRenewalIn(ctx context.Context, db *gorm.DB, row subscription, reason string) error {
	if row.RenewalConversion && reason != "account_frozen" {
		return s.transitionSubscription(ctx, db, row, subscriptionQueued, map[string]any{
			"renewal_subscription_id": nil, "renewal_conversion": false, "lease_token": 0,
			"next_attempt": time.Unix(row.StartsAt, 0).UTC(),
		}).Error
	}
	return s.transitionSubscription(ctx, db, row, subscriptionRejected, rejectionFields(reason)).Error
}
