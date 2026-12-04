// Package server 实现 VPN 业务和内网履约服务。
package server

import (
	"context"
	"math"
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

func (s *Server) processDueTraffic(ctx context.Context) {
	var due []subscription
	if err := s.db.WithContext(database.WithSkipTracing(ctx)).Table("blade_vpn_subscription").
		Select("id", "tenant_id").Where("is_deleted = 0 AND traffic_next_attempt <= ? AND status = ?",
		time.Now().UTC(), subscriptionDelivered).Order("traffic_next_attempt, id").Limit(20).Scan(&due).Error; err != nil {
		return
	}
	for _, row := range due {
		if ctx.Err() != nil {
			return
		}
		s.processTrafficPeriod(tenant.WithTenant(ctx, row.TenantID), row.ID)
	}
}

func (s *Server) processTrafficPeriod(ctx context.Context, id snowflake.ID) {
	ctx, cancel := context.WithTimeout(ctx, subscriptionWorkTimeout)
	defer cancel()
	now, token := time.Now().UTC(), snowflake.NextID()
	claimed := subscriptionRows(ctx, s.db).Where("id = ? AND status = ? AND traffic_next_attempt <= ?", id, subscriptionDelivered, now).
		Updates(map[string]any{"lease_token": token, "traffic_next_attempt": now.Add(subscriptionLease), "update_time": now, "update_user": 0})
	if claimed.Error != nil || claimed.RowsAffected != 1 {
		return
	}
	row := subscription{ID: id, LeaseToken: token}
	defer func() {
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		now := time.Now().UTC()
		subscriptionRows(save, s.db).Where("id = ? AND lease_token = ? AND traffic_next_attempt IS NOT NULL", id, token).
			Updates(map[string]any{"traffic_next_attempt": now.Add(subscriptionReadbackWait), "lease_token": 0, "update_time": now, "update_user": 0})
	}()
	if err := subscriptionRows(ctx, s.db).Where("id = ? AND lease_token = ?", id, token).Take(&row).Error; err != nil {
		return
	}
	if row.TrafficState == trafficPending && row.ExpiresAt <= now.Unix() {
		updateTrafficState(ctx, s.db, row, trafficElapsed)
		return
	}
	panel, writer, err := s.operationPanel(ctx, row.PanelKey)
	if err != nil || writer == nil {
		return
	}
	account, err := s.subscriptionAccount(ctx, row)
	if err != nil || row.RemoteCreatedAt == "" || row.RemoteCreatedAt != account.RemoteCreatedAt {
		return
	}
	snapshot, err := panel.Account(ctx, account.Username)
	if err != nil || snapshot.Username != account.Username || snapshot.CreatedAt != account.RemoteCreatedAt || snapshot.Status == "on_hold" {
		return
	}
	fresh := row.TrafficState == trafficPending
	if fresh && !s.prepareTrafficPeriod(ctx, &row, snapshot) {
		return
	}
	if row.ExpiresAt <= time.Now().Unix() {
		// 已读回同一账户，放弃过期额度。后续周期会从面板最新累计用量起算。
		updateTrafficState(ctx, s.db, row, trafficElapsed)
		return
	}
	quota := row.QuotaBytes
	if quota != 0 {
		quota += row.UsageBaseline
	}
	change := marzban.AccountChange{QuotaBytes: &quota, DisableAutomaticReset: true}
	if !change.Matches(snapshot) {
		snapshot, err = writer.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change)
	}
	if err == nil && change.Matches(snapshot) && snapshot.Username == account.Username && snapshot.CreatedAt == account.RemoteCreatedAt {
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		updateTrafficState(save, s.db, row, trafficApplied)
	}
}

func (s *Server) prepareTrafficPeriod(ctx context.Context, row *subscription, snapshot marzban.AccountSnapshot) bool {
	if snapshot.UsedBytes == nil || snapshot.ExpiresAt == nil || *snapshot.UsedBytes < 0 ||
		*snapshot.UsedBytes > math.MaxInt64-row.QuotaBytes {
		return false
	}
	var started bool
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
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
		res := subscriptionRows(ctx, tx).Where("id = ? AND lease_token = ? AND traffic_state = ?", row.ID, row.LeaseToken, trafficPending).
			Updates(map[string]any{"traffic_state": trafficPrepared, "usage_baseline": *snapshot.UsedBytes, "update_time": time.Now().UTC(), "update_user": 0})
		started = res.RowsAffected == 1
		return res.Error
	})
	if err == nil && started {
		row.TrafficState, row.UsageBaseline = trafficPrepared, *snapshot.UsedBytes
		return true
	}
	return false
}

func updateTrafficState(ctx context.Context, db *gorm.DB, row subscription, state int16) {
	subscriptionRows(ctx, db).Where("id = ? AND lease_token = ? AND status = ? AND traffic_state = ?",
		row.ID, row.LeaseToken, subscriptionDelivered, row.TrafficState).Updates(map[string]any{
		"traffic_state": state, "traffic_next_attempt": nil, "lease_token": 0, "update_time": time.Now().UTC(), "update_user": 0,
	})
}
