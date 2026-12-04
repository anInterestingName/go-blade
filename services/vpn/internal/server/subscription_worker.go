package server

import (
	"context"
	"errors"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"gorm.io/gorm"
)

const (
	subscriptionPollInterval = 2 * time.Second
	subscriptionReadbackWait = 15 * time.Second
	subscriptionWorkTimeout  = 25 * time.Second
	subscriptionLease        = 45 * time.Second
)

// RunSubscriptionWorker 周期领取到期的开通和回查任务，停止时等待本轮退出。
func (s *Server) RunSubscriptionWorker(ctx context.Context) {
	if !s.subscriptionEnabled() {
		return
	}
	ticker := time.NewTicker(subscriptionPollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.processDueSubscriptions(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) processDueSubscriptions(ctx context.Context) {
	var due []subscription
	// 后台调度跨租户只读取任务定位字段，所有处理和状态写入均重新限定租户。
	err := s.db.WithContext(database.WithSkipTracing(ctx)).Table("blade_vpn_subscription").
		Select("id", "tenant_id", "status").
		Where("is_deleted = 0 AND next_attempt <= ? AND status BETWEEN ? AND ?", time.Now().UTC(), subscriptionQueued, subscriptionConfirming).
		Order("next_attempt,id").Limit(20).Scan(&due).Error
	if err != nil {
		return
	}
	for _, row := range due {
		if ctx.Err() != nil {
			return
		}
		s.processSubscription(tenant.WithTenant(ctx, row.TenantID), row)
	}
	s.processDueTraffic(ctx)
}

func (s *Server) processSubscription(ctx context.Context, row subscription) {
	ctx, cancel := context.WithTimeout(ctx, subscriptionWorkTimeout)
	defer cancel()
	now := time.Now().UTC()
	token := snowflake.NextID()
	claimed := subscriptionRows(ctx, s.db).Where("id = ? AND status = ? AND next_attempt <= ?", row.ID, row.Status, now).
		Updates(map[string]any{"lease_token": token, "next_attempt": now.Add(subscriptionLease), "update_time": now, "update_user": 0})
	if claimed.Error != nil || claimed.RowsAffected != 1 {
		return
	}
	if err := subscriptionRows(ctx, s.db).Where("id = ? AND lease_token = ?", row.ID, token).Take(&row).Error; err != nil {
		return
	}
	// 外部请求耗尽预算时仍尝试保存待核实状态。
	defer func() {
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		now := time.Now().UTC()
		subscriptionRows(save, s.db).Where("id = ? AND lease_token = ? AND status BETWEEN ? AND ?",
			row.ID, token, subscriptionQueued, subscriptionConfirming).
			Updates(map[string]any{"next_attempt": now.Add(subscriptionReadbackWait), "lease_token": 0, "update_time": now, "update_user": 0})
	}()
	panel, writer, err := s.operationPanel(ctx, row.PanelKey)
	if err != nil || writer == nil {
		return
	}
	if row.RenewalSubscriptionID != nil {
		s.processDirectRenewal(ctx, row, panel, writer)
		return
	}
	switch row.Status {
	case subscriptionQueued:
		if row.StartsAt > now.Unix() {
			s.transitionSubscription(ctx, s.db, row, subscriptionQueued, map[string]any{
				"lease_token": 0, "next_attempt": time.Unix(row.StartsAt, 0).UTC(),
			})
			return
		}
		version, err := panel.Version(ctx)
		if err != nil {
			return
		}
		if version != "0.8.4" && version != "v0.8.4" {
			s.rejectSubscription(ctx, row, "unsupported_panel_version")
			return
		}
		if row.VPNAccountID != nil {
			s.dispatchSubscriptionToAccount(ctx, row, panel, writer)
			return
		}
		s.dispatchSubscription(ctx, row, writer)
	case subscriptionSending, subscriptionUncertain:
		if row.VPNAccountID != nil {
			s.applySubscriptionToAccount(ctx, row, panel, writer, false)
			return
		}
		change := marzban.AccountChange{QuotaBytes: &row.QuotaBytes, ExpiresAt: &row.ProvisionalExpiry}
		snapshot, err := writer.FindCreatedAccount(ctx, row.username(), row.CreationMarker, row.Protocol, change)
		if err == nil {
			s.recordSubscriptionCreation(ctx, row, snapshot)
		} else if row.Status == subscriptionSending {
			s.transitionSubscription(ctx, s.db, row, subscriptionUncertain, nil)
		}
	case subscriptionConfirming:
		s.confirmSubscription(ctx, row, writer)
	}
}

func (s *Server) dispatchSubscription(ctx context.Context, row subscription, writer AccountWriter) {
	expiry := time.Now().UTC().Unix() + int64(row.DurationDays)*86400
	var started bool
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		panel, err := s.lockPanelTarget(ctx, tx, row.PanelKey, false)
		if err != nil {
			return err
		}
		if panel.ID != row.PanelID || panel.Status != 1 {
			return s.transitionSubscription(ctx, tx, row, subscriptionRejected, rejectionFields("panel_unavailable")).Error
		}
		result := s.transitionSubscription(ctx, tx, row, subscriptionSending, map[string]any{"provisional_expiry": expiry})
		started = result.RowsAffected == 1
		return result.Error
	})
	if err != nil || !started {
		return
	}
	row.Status, row.ProvisionalExpiry = subscriptionSending, expiry
	snapshot, err := writer.CreateAccount(ctx, row.username(), row.CreationMarker, row.Protocol,
		marzban.AccountChange{QuotaBytes: &row.QuotaBytes, ExpiresAt: &row.ProvisionalExpiry})
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	switch {
	case err == nil:
		s.recordSubscriptionCreation(save, row, snapshot)
	case errors.Is(err, marzban.ErrWriteNotSent):
		s.transitionSubscription(save, s.db, row, subscriptionQueued, nil)
	case errors.Is(err, marzban.ErrWriteRejected):
		s.rejectSubscription(save, row, "panel_rejected")
	default:
		s.transitionSubscription(save, s.db, row, subscriptionUncertain, nil)
	}
}

func (s *Server) recordSubscriptionCreation(ctx context.Context, row subscription, snapshot marzban.AccountSnapshot) {
	created, err := time.Parse(time.RFC3339Nano, snapshot.CreatedAt)
	if err != nil || created.Unix() <= 0 {
		return
	}
	startsAt := created.Unix()
	s.transitionSubscription(ctx, s.db, row, subscriptionConfirming, map[string]any{
		"remote_created_at": snapshot.CreatedAt, "starts_at": startsAt,
		"expires_at":  startsAt + int64(row.DurationDays)*86400,
		"lease_token": 0, "next_attempt": time.Now().UTC(),
	})
}

func (s *Server) confirmSubscription(ctx context.Context, row subscription, writer AccountWriter) {
	quota := marzban.AccountChange{QuotaBytes: &row.QuotaBytes}
	snapshot, err := writer.FindCreatedAccount(ctx, row.username(), row.CreationMarker, row.Protocol, quota)
	if err != nil || snapshot.CreatedAt != row.RemoteCreatedAt {
		return
	}
	expiry := marzban.AccountChange{ExpiresAt: &row.ExpiresAt}
	if !expiry.Matches(snapshot) {
		if _, err := writer.ChangeAccount(ctx, row.username(), row.RemoteCreatedAt, expiry); err != nil {
			return
		}
	}
	// 账户归属和履约终态一起提交。未确认的账户不会出现在面板账户页。
	_ = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		panel, err := s.lockPanelTarget(ctx, tx, row.PanelKey, false)
		if err != nil {
			return err
		}
		if panel.ID != row.PanelID {
			return marzban.ErrResponse
		}
		now := time.Now().UTC()
		if err := tx.Create(&accountBinding{
			ID: row.ID, PanelKey: row.PanelKey, Username: row.username(), RemoteCreatedAt: row.RemoteCreatedAt,
			TenantID: row.TenantID, OwnerUserID: row.OwnerUserID, OwnerDeptID: row.OwnerDeptID,
			CreateUser: row.CreateUser, CreateDept: row.CreateDept, CreateTime: now, UpdateTime: now, Status: 1,
		}).Error; err != nil {
			return err
		}
		result := s.transitionSubscription(ctx, tx, row, subscriptionDelivered, map[string]any{
			"vpn_account_id": row.ID, "next_attempt": nil, "lease_token": 0,
		})
		if result.Error == nil && result.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}
		return result.Error
	})
}

func rejectionFields(reason string) map[string]any {
	return map[string]any{"failure_code": reason, "holds_slot": subscriptionSlotFree, "next_attempt": nil, "lease_token": 0}
}

func (s *Server) rejectSubscription(ctx context.Context, row subscription, reason string) {
	s.transitionSubscription(ctx, s.db, row, subscriptionRejected, rejectionFields(reason))
}

func (s *Server) transitionSubscription(ctx context.Context, db *gorm.DB, row subscription, state int16, fields map[string]any) *gorm.DB {
	if fields == nil {
		fields = make(map[string]any, 3)
	}
	fields["status"], fields["update_user"], fields["update_time"] = state, 0, time.Now().UTC()
	return subscriptionRows(ctx, db).Where("id = ? AND status = ? AND lease_token = ?", row.ID, row.Status, row.LeaseToken).Updates(fields)
}
