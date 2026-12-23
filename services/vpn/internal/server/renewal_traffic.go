// Package server 实现 VPN 业务和内网履约服务。
package server

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"gorm.io/gorm"
)

const (
	trafficPending int16 = iota
	trafficPrepared
	trafficApplied
	trafficElapsed
)

func (s *Server) processDueTraffic(ctx context.Context) (bool, error) {
	if s.isPostgres() {
		return s.processDueTrafficPG(ctx)
	}
	return s.processDueTrafficCAS(ctx)
}

func (s *Server) processDueTrafficPG(ctx context.Context) (bool, error) {
	var worked bool
	var errMu sync.Mutex
	var firstErr error
	sem := make(chan struct{}, subscriptionPGDispatchConcurrency)
	var wg sync.WaitGroup

	for range subscriptionBatchLimit {
		if ctx.Err() != nil {
			wg.Wait()
			errMu.Lock()
			retErr := firstErr
			errMu.Unlock()
			if retErr == nil {
				retErr = ctx.Err()
			}
			return worked, retErr
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			errMu.Lock()
			retErr := firstErr
			errMu.Unlock()
			if retErr == nil {
				retErr = ctx.Err()
			}
			return worked, retErr
		}
		now := time.Now().UTC()
		token := snowflake.NextID()
		claimed, ok, err := s.claimNextTrafficPG(ctx, token, now)
		if err != nil {
			<-sem
			if !errors.Is(ctx.Err(), context.Canceled) {
				logVPNWorkerError(ctx, "VPN 流量周期任务认领失败", 0, "", "", "claim_traffic", vpnWorkerErrorCategory(err))
			}
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
			break
		}
		if !ok {
			<-sem
			break
		}
		worked = true
		item := claimed
		leaseToken := token
		claimedAt := now
		wg.Add(1)
		go runPGWorkerTask(ctx, sem, &wg, &errMu, &firstErr, item, "process_traffic", func() error {
			return s.processClaimedTrafficPeriod(tenant.WithTenant(ctx, item.TenantID), item.ID, leaseToken, claimedAt)
		})
	}
	wg.Wait()
	return worked, firstErr
}

// claimNextTrafficPG 在 PostgreSQL 下使用 FOR UPDATE SKIP LOCKED 原子认领一条到期流量周期任务并立即提交 45s 租约，
// 释放行锁后再由调用方发起外部面板请求；原生 SQL 显式保留 tenant_id 与 is_deleted = 0 隔离条件。
func (s *Server) claimNextTrafficPG(ctx context.Context, token snowflake.ID, now time.Time) (subscription, bool, error) {
	claimCtx := database.WithSkipTracing(database.WithSensitiveSQL(ctx))
	leaseUntil := now.Add(subscriptionLease)
	var rows []subscription
	err := s.pollDB().WithContext(claimCtx).Raw(`
WITH candidate AS (
	SELECT id, tenant_id
	FROM blade_vpn_subscription
	WHERE is_deleted = 0
	  AND tenant_id <> ''
	  AND traffic_next_attempt <= ?
	  AND status = ?
	ORDER BY traffic_next_attempt, id
	FOR UPDATE SKIP LOCKED
	LIMIT 1
)
UPDATE blade_vpn_subscription AS s
SET lease_token = ?, traffic_next_attempt = ?, update_time = ?, update_user = 0
FROM candidate
WHERE s.id = candidate.id
  AND s.tenant_id = candidate.tenant_id
  AND s.tenant_id COLLATE "C" = candidate.tenant_id
  AND s.is_deleted = 0
RETURNING s.id, s.tenant_id, s.lease_token`,
		now, subscriptionDelivered,
		token, leaseUntil, now,
	).Scan(&rows).Error
	if err != nil {
		return subscription{}, false, err
	}
	if len(rows) == 0 {
		return subscription{}, false, nil
	}
	return rows[0], true, nil
}

func (s *Server) processDueTrafficCAS(ctx context.Context) (bool, error) {
	var due []subscription
	if err := s.pollDB().WithContext(database.WithSkipTracing(ctx)).Table("blade_vpn_subscription").
		Select("id", "tenant_id").Where("is_deleted = 0 AND traffic_next_attempt <= ? AND status = ?",
		time.Now().UTC(), subscriptionDelivered).Order("traffic_next_attempt, id").Limit(subscriptionBatchLimit).Scan(&due).Error; err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) {
			logVPNWorkerError(ctx, "VPN 流量周期任务扫描失败", 0, "", "", "scan_due_traffic", vpnWorkerErrorCategory(err))
		}
		return false, err
	}
	if len(due) == 0 {
		return false, nil
	}
	var worked bool
	var firstErr error
	for _, row := range due {
		if ctx.Err() != nil {
			return worked, ctx.Err()
		}
		itemWorked, itemErr := s.processTrafficPeriod(tenant.WithTenant(ctx, row.TenantID), row.ID)
		if itemWorked {
			worked = true
		}
		if itemErr != nil && firstErr == nil {
			firstErr = itemErr
		}
	}
	return worked, firstErr
}

func (s *Server) processTrafficPeriod(ctx context.Context, id snowflake.ID) (bool, error) {
	now, token := time.Now().UTC(), snowflake.NextID()
	claimed := subscriptionRows(ctx, s.db).Where("id = ? AND status = ? AND traffic_next_attempt <= ?", id, subscriptionDelivered, now).
		Updates(map[string]any{"lease_token": token, "traffic_next_attempt": now.Add(subscriptionLease), "update_time": now, "update_user": 0})
	if claimed.Error != nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", id, tenant.FromTenant(ctx), "", "claim_traffic", vpnWorkerErrorCategory(claimed.Error))
		return false, claimed.Error
	}
	if claimed.RowsAffected != 1 {
		return false, nil
	}
	return true, s.processClaimedTrafficPeriod(ctx, id, token, now)
}

func (s *Server) processClaimedTrafficPeriod(ctx context.Context, id, token snowflake.ID, now time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, subscriptionWorkTimeout)
	defer cancel()
	row := subscription{ID: id, LeaseToken: token, TenantID: tenant.FromTenant(ctx)}
	defer func() {
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		releaseNow := time.Now().UTC()
		if err := subscriptionRows(save, s.db).Where("id = ? AND lease_token = ? AND traffic_next_attempt IS NOT NULL", id, token).
			Updates(map[string]any{"traffic_next_attempt": releaseNow.Add(subscriptionReadbackWait), "lease_token": 0, "update_time": releaseNow, "update_user": 0}).Error; err != nil {
			logVPNWorkerError(save, "VPN 流量周期任务处理异常", id, row.TenantID, row.PanelKey, "release_traffic_lease", vpnWorkerErrorCategory(err))
		}
	}()
	if err := subscriptionRows(ctx, s.db).Where("id = ? AND lease_token = ?", id, token).Take(&row).Error; err != nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", id, row.TenantID, row.PanelKey, "load_claimed_traffic", vpnWorkerErrorCategory(err))
		return err
	}
	if row.CancelState != cancelNone {
		return nil
	}
	if row.ExpiresAt <= now.Unix() {
		if err := updateTrafficState(ctx, s.db, row, trafficElapsed); err != nil {
			logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_update_state", vpnWorkerErrorCategory(err))
			return err
		}
		return nil
	}
	releaseSlots, err := s.acquireWorkerSlots(ctx, row.TenantID, row.OwnerUserID, row.PanelKey)
	if err != nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "acquire_worker_slots", vpnWorkerErrorCategory(err))
		return err
	}
	defer releaseSlots()
	panelID, panel, writer, err := s.operationPanelWithID(ctx, row.PanelKey)
	if err != nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_operation_panel", vpnWorkerErrorCategory(err))
		if row.InboundTags != nil {
			return errors.Join(err, recordTrafficVerification(ctx, s.db, row, periodVerificationFailure(err)))
		}
		return err
	}
	if writer == nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_operation_panel", "writer_unavailable")
		return marzban.ErrUnavailable
	}
	if row.InboundTags != nil && panelID != row.PanelID.Int64() {
		return recordTrafficVerification(ctx, s.db, row, "inbound_target_mismatch")
	}
	account, err := s.subscriptionAccount(ctx, row)
	if err != nil {
		if row.InboundTags != nil && errors.Is(err, gorm.ErrRecordNotFound) {
			return recordTrafficVerification(ctx, s.db, row, "account_identity_changed")
		}
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_load_account", vpnWorkerErrorCategory(err))
		return err
	}
	pending, err := hasLifecycleOperation(ctx, s.db, account)
	if err != nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_check_account_operation", vpnWorkerErrorCategory(err))
		return err
	}
	if pending {
		return nil
	}
	if account.isFrozen() {
		return failTrafficState(ctx, s.db, row, trafficElapsed, "account_frozen")
	}
	if row.RemoteCreatedAt == "" || row.RemoteCreatedAt != account.RemoteCreatedAt {
		if row.InboundTags != nil {
			return recordTrafficVerification(ctx, s.db, row, "account_identity_changed")
		}
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_load_account", "remote_created_at_mismatch")
		return marzban.ErrResponse
	}
	snapshot, err := panel.Account(ctx, account.Username)
	if err != nil {
		if row.InboundTags != nil && errors.Is(err, marzban.ErrNotFound) {
			return recordTrafficVerification(ctx, s.db, row, "account_identity_changed")
		}
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_panel_account", vpnWorkerErrorCategory(err))
		if row.InboundTags != nil {
			return errors.Join(err, recordTrafficVerification(ctx, s.db, row, periodVerificationFailure(err)))
		}
		return err
	}
	if snapshot.Username != account.Username || snapshot.CreatedAt != account.RemoteCreatedAt {
		if row.InboundTags != nil {
			return recordTrafficVerification(ctx, s.db, row, "account_identity_changed")
		}
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_panel_account", "account_snapshot_mismatch")
		return marzban.ErrResponse
	}
	if snapshot.Status == "disabled" {
		return failTrafficState(ctx, s.db, row, trafficElapsed, "account_frozen")
	}
	if snapshot.Status == "on_hold" {
		return nil
	}
	fresh := row.TrafficState == trafficPending
	if fresh {
		prepared, prepErr := s.prepareTrafficPeriod(ctx, &row, snapshot)
		if prepErr != nil {
			return prepErr
		}
		if !prepared {
			return nil
		}
	}
	if row.ExpiresAt <= time.Now().Unix() {
		// 已读回同一账户，放弃过期额度。后续周期会从面板最新累计用量起算。
		if err := updateTrafficState(ctx, s.db, row, trafficElapsed); err != nil {
			logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_update_state", vpnWorkerErrorCategory(err))
			return err
		}
		return nil
	}
	quota := row.QuotaBytes
	change := marzban.AccountChange{QuotaBytes: &quota, DisableAutomaticReset: true, Inbounds: row.inboundTarget()}
	if row.InboundTags != nil {
		err = s.applyScopedPeriod(ctx, &row, panel, writer, account, change, &snapshot)
	} else {
		err = s.applyLegacyTrafficPeriod(ctx, &row, panel, writer, account, change, snapshot)
	}
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if err != nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_change_account", vpnWorkerErrorCategory(err))
		if row.InboundTags != nil {
			return errors.Join(err, recordTrafficVerification(save, s.db, row, periodVerificationFailure(err)))
		}
		return err
	}
	if err := updateTrafficState(save, s.db, row, trafficApplied); err != nil {
		logVPNWorkerError(save, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_update_state", vpnWorkerErrorCategory(err))
		return err
	}
	subID := row.ID
	if row.RenewalSubscriptionID != nil {
		subID = *row.RenewalSubscriptionID
	}
	s.invalidateSubLink(save, row.TenantID, row.PanelKey, account.ID, subID)
	return nil
}

func (s *Server) applyLegacyTrafficPeriod(ctx context.Context, row *subscription, panel Panel, writer AccountWriter,
	account accountBinding, change marzban.AccountChange, snapshot marzban.AccountSnapshot) error {
	if row.ResetState == resetPending {
		resetSnap, resetErr := s.executeResetTraffic(ctx, row, panel, writer, account, &snapshot)
		if resetErr != nil {
			return resetErr
		}
		if resetSnap != nil {
			snapshot = *resetSnap
		}
	}
	if !change.Matches(snapshot) {
		var err error
		snapshot, err = writer.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change)
		if err != nil {
			return err
		}
	}
	if !change.Matches(snapshot) || snapshot.Username != account.Username || snapshot.CreatedAt != account.RemoteCreatedAt {
		return marzban.ErrResponse
	}
	return nil
}

func (s *Server) prepareTrafficPeriod(ctx context.Context, row *subscription, snapshot marzban.AccountSnapshot) (bool, error) {
	resetState, resetPreOffset, ok := prepareResetFields(snapshot)
	if !ok || snapshot.ExpiresAt == nil || *snapshot.UsedBytes > math.MaxInt64-row.QuotaBytes {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_prepare_period", "invalid_usage_snapshot")
		return false, marzban.ErrResponse
	}
	var started bool
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		var freshAcct accountBinding
		if err := ownerAccounts(ctx, tx, row.OwnerUserID).Where("id = ?", *row.VPNAccountID).Take(&freshAcct).Error; err != nil {
			return err
		}
		if pending, err := hasLifecycleOperation(ctx, tx, freshAcct); err != nil || pending {
			return err
		}
		if freshAcct.isFrozen() {
			return failTrafficState(ctx, tx, *row, trafficElapsed, "account_frozen")
		}
		root, err := renewalRoot(ctx, tx, *row)
		if err != nil || root.serviceExpiry() != *snapshot.ExpiresAt || root.serviceExpiry() < row.ExpiresAt {
			return err
		}
		panel, err := s.lockPanelTarget(ctx, tx, row.PanelKey, false)
		if err != nil || panel.ID != row.PanelID || panel.Status != 1 {
			return err
		}
		ready, err := renewalAccountIdle(ctx, tx, *row)
		if err != nil || !ready {
			return err
		}
		var count int64
		err = subscriptionRows(ctx, tx).Where(`vpn_account_id = ? AND id <> ? AND
			(traffic_state = ? OR (renewal_subscription_id = ? AND traffic_next_attempt IS NOT NULL AND starts_at < ?))`,
			row.VPNAccountID, row.ID, trafficPrepared, root.ID, row.StartsAt).Count(&count).Error
		if err != nil || count != 0 {
			return err
		}
		res := subscriptionRows(ctx, tx).Where("id = ? AND lease_token = ? AND traffic_state = ? AND cancel_state = ?", row.ID, row.LeaseToken, trafficPending, cancelNone).
			Updates(map[string]any{
				"traffic_state":    trafficPrepared,
				"reset_state":      resetState,
				"reset_pre_offset": resetPreOffset,
				"usage_baseline":   0,
				"update_time":      time.Now().UTC(),
				"update_user":      0,
			})
		started = res.RowsAffected == 1
		return res.Error
	})
	if err != nil {
		logVPNWorkerError(ctx, "VPN 流量周期任务处理异常", row.ID, row.TenantID, row.PanelKey, "traffic_prepare_period", vpnWorkerErrorCategory(err))
		return false, err
	}
	if started {
		row.TrafficState, row.ResetState, row.ResetPreOffset, row.UsageBaseline = trafficPrepared, resetState, resetPreOffset, 0
		return true, nil
	}
	return false, nil
}

func updateTrafficState(ctx context.Context, db *gorm.DB, row subscription, state int16) error {
	return failTrafficState(ctx, db, row, state, "")
}

func recordTrafficVerification(ctx context.Context, db *gorm.DB, row subscription, code string) error {
	return subscriptionRows(ctx, db).Where("id = ? AND lease_token = ? AND status = ? AND traffic_state = ? AND cancel_state = ?",
		row.ID, row.LeaseToken, subscriptionDelivered, row.TrafficState, cancelNone).
		Updates(map[string]any{"failure_code": code, "update_time": time.Now().UTC(), "update_user": 0}).Error
}

func failTrafficState(ctx context.Context, db *gorm.DB, row subscription, state int16, failureCode string) error {
	resetState := row.ResetState
	if state == trafficElapsed && resetState == resetPending {
		resetState = resetNone
	}
	return subscriptionRows(ctx, db).Where("id = ? AND lease_token = ? AND status = ? AND traffic_state = ?",
		row.ID, row.LeaseToken, subscriptionDelivered, row.TrafficState).Updates(map[string]any{
		"traffic_state":        state,
		"failure_code":         failureCode,
		"reset_state":          resetState,
		"traffic_next_attempt": nil,
		"lease_token":          0,
		"update_time":          time.Now().UTC(),
		"update_user":          0,
	}).Error
}
