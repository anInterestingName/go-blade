package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// ListMySubscriptions 只读取登录使用者本人的订阅及脱敏用量。
func (s *Server) ListMySubscriptions(ctx context.Context, req *v1.ListMySubscriptionsRequest) (*v1.ListMySubscriptionsResponse, error) {
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionSubscriptionView})
	if err != nil {
		return nil, err
	}
	if !s.subscriptionsEnabled {
		return nil, status.Error(codes.Unavailable, "VPN 订阅未启用")
	}
	current, size, err := catalogPage(req.GetCurrent(), req.GetSize())
	if err != nil {
		return nil, err
	}
	out := &v1.ListMySubscriptionsResponse{Current: int32(current), Size: int32(size)}
	var rows []subscription
	var active subscription
	now := time.Now().UTC()
	owner := snowflake.ID(policy.GetUserId())
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := subscriptionRows(ctx, tx).Where("owner_user_id = ? AND plan_id > 0 AND renewal_subscription_id IS NULL", owner)
		if err := query.Count(&out.Total).Error; err != nil {
			return err
		}
		var err error
		out.Summary, active, err = mySubscriptionSummary(ctx, tx, owner, now)
		if err != nil {
			return err
		}
		return query.Order("id DESC").Limit(size).Offset((current - 1) * size).Find(&rows).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "VPN 订阅暂不可查询")
	}
	remoteCtx, cancel := accountSnapshotContext(ctx)
	defer cancel()
	if active.ID != 0 {
		out.Summary.CurrentPeriod = s.subscriptionUsageView(remoteCtx, active, now)
	}
	for _, row := range rows {
		if row.ID == active.ID {
			out.Records = append(out.Records, out.Summary.CurrentPeriod)
			continue
		}
		out.Records = append(out.Records, s.subscriptionUsageView(remoteCtx, row, now))
	}
	return out, nil
}

func mySubscriptionSummary(ctx context.Context, tx *gorm.DB, owner snowflake.ID, now time.Time) (*v1.SubscriptionSummary, subscription, error) {
	var account accountBinding
	var active subscription
	err := ownerAccounts(ctx, tx, owner).Select("id").Take(&account).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, active, nil
	}
	if err != nil {
		return nil, active, err
	}
	subject := subscription{OwnerUserID: owner, VPNAccountID: &account.ID}
	purchased := committedSubscriptionPeriods(ctx, tx, subject, now).Where("plan_id > 0")
	var dates struct {
		PurchasedUntil  int64
		NextPeriodStart int64
	}
	if err := purchased.Session(&gorm.Session{}).
		Select("COALESCE(MAX(GREATEST(expires_at, service_expires_at)), 0) AS purchased_until, COALESCE(MIN(CASE WHEN status = ? THEN starts_at END), 0) AS next_period_start", subscriptionQueued).
		Scan(&dates).Error; err != nil {
		return nil, active, err
	}
	err = purchased.Where("status = ? AND starts_at <= ?", subscriptionDelivered, now.Unix()).
		Order("starts_at DESC, id DESC").Take(&active).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, active, err
	}
	var unresolved int64
	if err := subscriptionRows(ctx, tx).Where("owner_user_id = ? AND vpn_account_id = ? AND plan_id > 0 AND renewal_subscription_id IS NULL AND cancel_state = 0 AND status BETWEEN ? AND ?",
		owner, account.ID, subscriptionSending, subscriptionConfirming).Count(&unresolved).Error; err != nil {
		return nil, active, err
	}
	out := &v1.SubscriptionSummary{CurrentPeriodEndsAt: active.ExpiresAt, PurchasedUntil: dates.PurchasedUntil}
	var pendingDown subscription
	err = subscriptionRows(ctx, tx).
		Where("owner_user_id = ? AND vpn_account_id = ? AND change_type = ? AND cancel_state = 0 AND status = ? AND starts_at > ?",
			owner, account.ID, "downgrade", subscriptionQueued, now.Unix()).
		Order("starts_at ASC, id ASC").Take(&pendingDown).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, active, err
	}
	if pendingDown.ID != 0 {
		out.PendingDowngrade = pendingDown.view(now)
	}
	if active.ID != 0 {
		out.ServiceExpiresAt = active.serviceExpiry()
		cycle, err := currentRenewalTraffic(ctx, tx, active)
		if err != nil {
			return nil, active, err
		}
		if cycle.ID != 0 {
			active.useTrafficCycle(cycle)
			out.CurrentPeriodEndsAt = cycle.ExpiresAt
		}
		var pendingRenewalCount int64
		if err := subscriptionRows(ctx, tx).
			Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ? AND starts_at > ?",
				active.ID, subscriptionDelivered, trafficPending, now.Unix()).
			Count(&pendingRenewalCount).Error; err != nil {
			return nil, active, err
		}
		out.PendingRenewalCount = int32(pendingRenewalCount)
		var next struct{ StartsAt int64 }
		err = subscriptionRows(ctx, tx).Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state IN ?",
			active.ID, subscriptionDelivered, []int16{trafficPending, trafficPrepared}).
			Select("COALESCE(MIN(starts_at), 0) AS starts_at").Scan(&next).Error
		if err != nil {
			return nil, active, err
		}
		if next.StartsAt != 0 && (dates.NextPeriodStart == 0 || next.StartsAt < dates.NextPeriodStart) {
			dates.NextPeriodStart = next.StartsAt
		}
	}
	var pendingUpgrade int64
	if err := subscriptionRows(ctx, tx).Where("owner_user_id = ? AND vpn_account_id = ? AND change_type = ? AND cancel_state = 0 AND status BETWEEN ? AND ?",
		owner, account.ID, "upgrade", subscriptionQueued, subscriptionConfirming).Count(&pendingUpgrade).Error; err != nil {
		return nil, active, err
	}
	out.HasPendingChange = out.PendingDowngrade != nil || out.PendingRenewalCount > 0 || pendingUpgrade > 0
	out.TrafficResetPending = unresolved != 0 || (dates.NextPeriodStart != 0 && dates.NextPeriodStart <= now.Unix())
	if !out.TrafficResetPending {
		out.NextTrafficResetAt = dates.NextPeriodStart
	}
	return out, active, nil
}

func (s *Server) livePeriodUsage(ctx context.Context, row subscription, sourceCycle subscription) (int64, bool) {
	account, err := s.subscriptionAccount(ctx, row)
	if err != nil {
		return 0, false
	}
	panel, err := s.readPanel(ctx, account.PanelKey)
	if err != nil {
		return 0, false
	}
	snapshot, err := panel.Account(ctx, account.Username)
	if err != nil || snapshot.CreatedAt != account.RemoteCreatedAt {
		return 0, false
	}
	used := sourceCycle.periodUsage(snapshot.UsedBytes)
	if used == nil {
		return 0, false
	}
	return *used, true
}

func currentRenewalTraffic(ctx context.Context, db *gorm.DB, root subscription) (subscription, error) {
	var cycle subscription
	if root.ServiceExpiresAt == 0 {
		return cycle, nil
	}
	err := subscriptionRows(ctx, db).Where("renewal_subscription_id = ? AND vpn_account_id = ? AND owner_user_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ?",
		root.ID, root.VPNAccountID, root.OwnerUserID, subscriptionDelivered, trafficApplied).
		Order("starts_at DESC, id DESC").Take(&cycle).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = nil
	}
	return cycle, err
}

func (sub *subscription) useTrafficCycle(cycle subscription) {
	sub.QuotaBytes, sub.UsageBaseline = cycle.QuotaBytes, cycle.UsageBaseline
	sub.VersionID, sub.VersionNo, sub.PlanName, sub.DurationDays = cycle.VersionID, cycle.VersionNo, cycle.PlanName, cycle.DurationDays
}

func (s *Server) subscriptionUsageView(ctx context.Context, row subscription, now time.Time) *v1.SubscriptionView {
	view := row.view(now)
	if view.State != "active" {
		return view
	}
	view.UsageState = "unavailable"
	account, err := s.subscriptionAccount(ctx, row)
	if err != nil {
		return view
	}
	panel, err := s.readPanel(ctx, account.PanelKey)
	if err != nil {
		return view
	}
	snapshot, err := panel.Account(ctx, account.Username)
	if err != nil || snapshot.CreatedAt != account.RemoteCreatedAt {
		return view
	}
	view.UsedBytes = row.periodUsage(snapshot.UsedBytes)
	if view.UsedBytes != nil {
		view.UsageState = "available"
	}
	if snapshot.Status == "disabled" || snapshot.Status == "limited" {
		view.State = snapshot.Status
	}
	return view
}

// GetMySubscriptionLink 校验独立动作权限、本人归属、有效期及面板账户身份。
func (s *Server) GetMySubscriptionLink(ctx context.Context, req *v1.SubscriptionIDRequest) (*v1.SubscriptionLink, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "订阅 ID 无效")
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionSubscriptionLink})
	if err != nil {
		return nil, err
	}
	if !s.subscriptionsEnabled {
		return nil, status.Error(codes.Unavailable, "VPN 订阅未启用")
	}
	if err := s.requireUserSetting(ctx, v1.SelfLinkEnabled, xerr.VPNSubscriptionLinkDisabled); err != nil {
		return nil, err
	}
	var row subscription
	err = subscriptionRows(ctx, s.db).Where("id = ? AND owner_user_id = ? AND renewal_subscription_id IS NULL", req.GetId(), policy.GetUserId()).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "订阅不存在")
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "VPN 订阅暂不可查询")
	}
	if row.Status != subscriptionDelivered || row.serviceExpiry() <= time.Now().Unix() {
		return nil, status.Error(codes.FailedPrecondition, "订阅尚未生效或已到期")
	}
	account, err := s.subscriptionAccount(ctx, row)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "订阅账户不存在")
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "订阅账户暂不可查询")
	}
	panel, err := s.readPanel(ctx, account.PanelKey)
	if err != nil {
		return nil, panelAccountError(ctx, err)
	}
	reader, ok := panel.(interface {
		SubscriptionURL(context.Context, string, string) (string, error)
	})
	if !ok {
		return nil, status.Error(codes.Unavailable, "订阅链接暂不可用")
	}
	link, err := reader.SubscriptionURL(ctx, account.Username, account.RemoteCreatedAt)
	if err != nil {
		if errors.Is(err, marzban.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "订阅账户不存在")
		}
		return nil, status.Error(codes.Unavailable, "订阅链接暂不可用")
	}
	return &v1.SubscriptionLink{Url: link}, nil
}

func (sub subscription) periodUsage(used *int64) *int64 {
	if used == nil || *used < sub.UsageBaseline {
		return nil
	}
	period := *used - sub.UsageBaseline
	return &period
}

func (s *Server) accountSubscriptions(ctx context.Context, accounts []accountBinding) (map[snowflake.ID]subscription, error) {
	out := make(map[snowflake.ID]subscription)
	if !s.subscriptionsEnabled || len(accounts) == 0 {
		return out, nil
	}
	ids := make([]snowflake.ID, 0, len(accounts))
	for _, row := range accounts {
		ids = append(ids, row.ID)
	}
	var rows []subscription
	if err := subscriptionRows(ctx, s.db).
		Where("vpn_account_id IN ? AND status = ? AND renewal_subscription_id IS NULL AND cancel_state = 0 AND superseded_by_id IS NULL", ids, subscriptionDelivered).
		Select("DISTINCT ON (vpn_account_id) blade_vpn_subscription.*").
		Order("vpn_account_id, holds_slot DESC, starts_at DESC, id DESC").Find(&rows).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "账户套餐暂不可查询")
	}
	for _, row := range rows {
		cycle, err := currentRenewalTraffic(ctx, s.db, row)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "账户流量周期暂不可查询")
		}
		if cycle.ID != 0 {
			row.useTrafficCycle(cycle)
		}
		out[*row.VPNAccountID] = row
	}
	return out, nil
}

func (sub subscription) attachToAccount(view *v1.AccountView, now time.Time, remoteUsage *int64) {
	if sub.ID == 0 {
		return
	}
	view.Subscription = sub.view(now)
	if view.Subscription.State == "active" && view.Snapshot != nil {
		used := sub.periodUsage(remoteUsage)
		if used == nil {
			view.Snapshot = nil
			view.RemoteState = "unavailable"
			return
		}
		view.Snapshot.UsedBytes = *used
		view.Snapshot.QuotaBytes = &sub.QuotaBytes
	}
}
