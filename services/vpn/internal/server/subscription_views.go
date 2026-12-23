package server

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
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
	var account accountBinding
	var hasAccount bool
	now := time.Now().UTC()
	owner := snowflake.ID(policy.GetUserId())
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := subscriptionRows(ctx, tx).Where("owner_user_id = ? AND plan_id > 0 AND renewal_subscription_id IS NULL", owner)
		var totalCount int64
		var err error
		out.Summary, active, account, totalCount, hasAccount, err = mySubscriptionSummaryWithAccount(ctx, tx, owner, now)
		if err != nil {
			return err
		}
		if hasAccount {
			out.Total = totalCount
		} else if err := query.Count(&out.Total).Error; err != nil {
			return err
		}
		return query.Order("id DESC").Limit(size).Offset((current - 1) * size).Find(&rows).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "VPN 订阅暂不可查询")
	}
	remoteCtx, cancel := accountSnapshotContext(ctx)
	defer cancel()
	var cachedAccount *accountBinding
	if hasAccount {
		cachedAccount = &account
	}
	targets := make([]subscription, 0, len(rows)+1)
	if active.ID != 0 {
		targets = append(targets, active)
	}
	for _, row := range rows {
		if row.ID == active.ID {
			continue
		}
		targets = append(targets, row)
	}
	targetViews := s.subscriptionUsageViewsWithAccount(remoteCtx, targets, now, cachedAccount)
	viewsByID := make(map[snowflake.ID]*v1.SubscriptionView, len(targets))
	for i, target := range targets {
		viewsByID[target.ID] = targetViews[i]
	}
	if active.ID != 0 {
		out.Summary.CurrentPeriod = viewsByID[active.ID]
	}
	for _, row := range rows {
		out.Records = append(out.Records, viewsByID[row.ID])
	}
	return out, nil
}

func mySubscriptionSummary(ctx context.Context, tx *gorm.DB, owner snowflake.ID, now time.Time) (*v1.SubscriptionSummary, subscription, error) {
	summary, active, _, _, _, err := mySubscriptionSummaryWithAccount(ctx, tx, owner, now)
	return summary, active, err
}

func mySubscriptionSummaryWithAccount(
	ctx context.Context,
	tx *gorm.DB,
	owner snowflake.ID,
	now time.Time,
) (*v1.SubscriptionSummary, subscription, accountBinding, int64, bool, error) {
	var account accountBinding
	var active subscription
	err := ownerAccounts(ctx, tx, owner).Take(&account).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, active, account, 0, false, nil
	}
	if err != nil {
		return nil, active, account, 0, false, err
	}

	nowUnix := now.Unix()
	const maxExpiryExpr = "CASE WHEN expires_at >= service_expires_at THEN expires_at ELSE service_expires_at END"
	var agg struct {
		TotalCount      int64 `gorm:"column:total_count"`
		PurchasedUntil  int64 `gorm:"column:purchased_until"`
		NextPeriodStart int64 `gorm:"column:next_period_start"`
		Unresolved      int64 `gorm:"column:unresolved"`
		PendingUpgrade  int64 `gorm:"column:pending_upgrade"`
	}
	if err := subscriptionRows(ctx, tx).Where("owner_user_id = ?", owner).
		Select(
			"COALESCE(SUM(CASE WHEN plan_id > 0 AND renewal_subscription_id IS NULL THEN 1 ELSE 0 END), 0) AS total_count, "+
				"COALESCE(MAX(CASE WHEN vpn_account_id = ? AND renewal_subscription_id IS NULL AND cancel_state = 0 AND superseded_by_id IS NULL AND ("+maxExpiryExpr+") > ? AND plan_id > 0 AND (status = ? OR (status = ? AND holds_slot = ? AND starts_at > 0)) THEN ("+maxExpiryExpr+") END), 0) AS purchased_until, "+
				"COALESCE(MIN(CASE WHEN vpn_account_id = ? AND renewal_subscription_id IS NULL AND cancel_state = 0 AND superseded_by_id IS NULL AND ("+maxExpiryExpr+") > ? AND plan_id > 0 AND status = ? AND holds_slot = ? AND starts_at > 0 THEN starts_at END), 0) AS next_period_start, "+
				"COALESCE(SUM(CASE WHEN vpn_account_id = ? AND plan_id > 0 AND renewal_subscription_id IS NULL AND cancel_state = 0 AND status BETWEEN ? AND ? THEN 1 ELSE 0 END), 0) AS unresolved, "+
				"COALESCE(SUM(CASE WHEN vpn_account_id = ? AND change_type = ? AND cancel_state = 0 AND status BETWEEN ? AND ? THEN 1 ELSE 0 END), 0) AS pending_upgrade",
			account.ID, nowUnix, subscriptionDelivered, subscriptionQueued, subscriptionSlotFree,
			account.ID, nowUnix, subscriptionQueued, subscriptionSlotFree,
			account.ID, subscriptionSending, subscriptionConfirming,
			account.ID, "upgrade", subscriptionQueued, subscriptionConfirming,
		).Scan(&agg).Error; err != nil {
		return nil, active, account, 0, true, err
	}

	activeQ := subscriptionRows(ctx, tx).Select("*").
		Where("owner_user_id = ? AND vpn_account_id = ? AND renewal_subscription_id IS NULL AND cancel_state = 0 AND superseded_by_id IS NULL AND ("+maxExpiryExpr+") > ? AND plan_id > 0 AND status = ? AND starts_at <= ?",
			owner, account.ID, nowUnix, subscriptionDelivered, nowUnix).
		Order("starts_at DESC, id DESC").Limit(1)
	downQ := subscriptionRows(ctx, tx).Select("*").
		Where("owner_user_id = ? AND vpn_account_id = ? AND change_type = ? AND cancel_state = 0 AND status = ? AND starts_at > ?",
			owner, account.ID, "downgrade", subscriptionQueued, nowUnix).
		Order("starts_at ASC, id ASC").Limit(1)
	type taggedSubscription struct {
		RowKind string       `gorm:"column:row_kind"`
		Sub     subscription `gorm:"embedded"`
	}
	var taggedRows []taggedSubscription
	if err := tx.Raw(
		"SELECT 'active' AS row_kind, a.* FROM (?) AS a UNION ALL SELECT 'downgrade' AS row_kind, d.* FROM (?) AS d",
		activeQ, downQ,
	).Scan(&taggedRows).Error; err != nil {
		return nil, active, account, 0, true, err
	}
	var pendingDown subscription
	for _, item := range taggedRows {
		switch item.RowKind {
		case "active":
			active = item.Sub
		case "downgrade":
			pendingDown = item.Sub
		}
	}

	out := &v1.SubscriptionSummary{CurrentPeriodEndsAt: active.ExpiresAt, PurchasedUntil: agg.PurchasedUntil}
	if pendingDown.ID != 0 {
		out.PendingDowngrade = pendingDown.view(now)
	}
	if active.ID != 0 {
		out.ServiceExpiresAt = active.serviceExpiry()
		pendingRenewalQ := subscriptionRows(ctx, tx).Select("COUNT(*)").
			Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ? AND starts_at > ?",
				active.ID, subscriptionDelivered, trafficPending, nowUnix)
		nextStartsQ := subscriptionRows(ctx, tx).Select("COALESCE(MIN(starts_at), 0)").
			Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state IN ?",
				active.ID, subscriptionDelivered, []int16{trafficPending, trafficPrepared})
		failureQ := subscriptionRows(ctx, tx).Select("failure_code").
			Where("renewal_subscription_id = ? AND vpn_account_id = ? AND owner_user_id = ? AND status = ? AND cancel_state = 0 AND traffic_state IN ? AND starts_at <= ? AND expires_at > ? AND failure_code <> ''",
				active.ID, active.VPNAccountID, owner, subscriptionDelivered, []int16{trafficPending, trafficPrepared}, nowUnix, nowUnix).
			Order("starts_at DESC, id DESC").Limit(1)
		var renewalAgg struct {
			PendingRenewalCount int64        `gorm:"column:pending_renewal_count"`
			NextStartsAt        int64        `gorm:"column:next_starts_at"`
			CycleID             snowflake.ID `gorm:"column:cycle_id"`
			QuotaBytes          int64        `gorm:"column:quota_bytes"`
			UsageBaseline       int64        `gorm:"column:usage_baseline"`
			VersionID           snowflake.ID `gorm:"column:version_id"`
			VersionNo           int32        `gorm:"column:version_no"`
			PlanName            string       `gorm:"column:plan_name"`
			DurationDays        int32        `gorm:"column:duration_days"`
			CycleStartsAt       int64        `gorm:"column:cycle_starts_at"`
			CycleExpiresAt      int64        `gorm:"column:cycle_expires_at"`
			Protocol            string
			InboundTags         []string `gorm:"serializer:json"`
			NodeFailureCode     string
		}
		if active.ServiceExpiresAt != 0 {
			cycleQ := subscriptionRows(ctx, tx).
				Select("id, quota_bytes, usage_baseline, version_id, version_no, plan_name, duration_days, starts_at, expires_at, protocol, inbound_tags").
				Where("renewal_subscription_id = ? AND vpn_account_id = ? AND owner_user_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ?",
					active.ID, active.VPNAccountID, active.OwnerUserID, subscriptionDelivered, trafficApplied).
				Order("starts_at DESC, id DESC").Limit(1)
			err = tx.Raw(
				"SELECT (?) AS pending_renewal_count, (?) AS next_starts_at, "+
					"COALESCE((?), '') AS node_failure_code, "+
					"COALESCE(c.id, 0) AS cycle_id, COALESCE(c.quota_bytes, 0) AS quota_bytes, COALESCE(c.usage_baseline, 0) AS usage_baseline, "+
					"COALESCE(c.version_id, 0) AS version_id, COALESCE(c.version_no, 0) AS version_no, COALESCE(c.plan_name, '') AS plan_name, "+
					"COALESCE(c.duration_days, 0) AS duration_days, COALESCE(c.starts_at, 0) AS cycle_starts_at, COALESCE(c.expires_at, 0) AS cycle_expires_at, "+
					"COALESCE(c.protocol, '') AS protocol, c.inbound_tags "+
					"FROM (SELECT 1) AS anchor LEFT JOIN (?) AS c ON 1 = 1",
				pendingRenewalQ, nextStartsQ, failureQ, cycleQ,
			).Scan(&renewalAgg).Error
		} else {
			err = tx.Raw(
				"SELECT (?) AS pending_renewal_count, (?) AS next_starts_at",
				pendingRenewalQ, nextStartsQ,
			).Scan(&renewalAgg).Error
		}
		if err != nil {
			return nil, active, account, 0, true, err
		}
		if renewalAgg.CycleID != 0 {
			cycle := subscription{
				ID:            renewalAgg.CycleID,
				QuotaBytes:    renewalAgg.QuotaBytes,
				UsageBaseline: renewalAgg.UsageBaseline,
				VersionID:     renewalAgg.VersionID,
				VersionNo:     renewalAgg.VersionNo,
				PlanName:      renewalAgg.PlanName,
				DurationDays:  renewalAgg.DurationDays,
				StartsAt:      renewalAgg.CycleStartsAt,
				ExpiresAt:     renewalAgg.CycleExpiresAt,
				Protocol:      renewalAgg.Protocol,
				InboundTags:   renewalAgg.InboundTags,
			}
			active.useTrafficCycle(cycle)
			active.StartsAt, active.ExpiresAt = cycle.StartsAt, cycle.ExpiresAt
			out.CurrentPeriodEndsAt = cycle.ExpiresAt
		}
		out.NodeChangeFailureCode = renewalAgg.NodeFailureCode
		out.PendingRenewalCount = int32(renewalAgg.PendingRenewalCount)
		if renewalAgg.NextStartsAt != 0 && (agg.NextPeriodStart == 0 || renewalAgg.NextStartsAt < agg.NextPeriodStart) {
			agg.NextPeriodStart = renewalAgg.NextStartsAt
		}
	}
	out.HasPendingChange = out.PendingDowngrade != nil || out.PendingRenewalCount > 0 || agg.PendingUpgrade > 0
	out.TrafficResetPending = agg.Unresolved != 0 || (agg.NextPeriodStart != 0 && agg.NextPeriodStart <= nowUnix)
	if !out.TrafficResetPending {
		out.NextTrafficResetAt = agg.NextPeriodStart
	}
	return out, active, account, agg.TotalCount, true, nil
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
	sub.Protocol, sub.InboundTags = cycle.Protocol, cycle.InboundTags
}

func (s *Server) subscriptionUsageView(ctx context.Context, row subscription, now time.Time) *v1.SubscriptionView {
	return s.subscriptionUsageViewWithAccount(ctx, row, now, nil)
}

func (s *Server) subscriptionUsageViewWithAccount(ctx context.Context, row subscription, now time.Time, cachedAccount *accountBinding) *v1.SubscriptionView {
	return s.subscriptionUsageViewsWithAccount(ctx, []subscription{row}, now, cachedAccount)[0]
}

func (s *Server) subscriptionUsageViewsWithAccount(ctx context.Context, rows []subscription, now time.Time, cachedAccount *accountBinding) []*v1.SubscriptionView {
	views := make([]*v1.SubscriptionView, len(rows))
	if len(rows) == 0 {
		return views
	}
	activeIndices := make([]int, 0, len(rows))
	resolvedAccounts := make(map[int]accountBinding, len(rows))
	missingIDs := make([]snowflake.ID, 0, len(rows))
	seenMissing := make(map[snowflake.ID]struct{}, len(rows))

	for i, row := range rows {
		view := row.view(now)
		views[i] = view
		if view.State != "active" {
			continue
		}
		view.UsageState = "unavailable"
		activeIndices = append(activeIndices, i)
		if cachedAccount != nil && row.VPNAccountID != nil && cachedAccount.ID == *row.VPNAccountID &&
			cachedAccount.PanelKey == row.PanelKey && cachedAccount.Status == 1 {
			resolvedAccounts[i] = *cachedAccount
			continue
		}
		if row.VPNAccountID != nil {
			if _, ok := seenMissing[*row.VPNAccountID]; !ok {
				seenMissing[*row.VPNAccountID] = struct{}{}
				missingIDs = append(missingIDs, *row.VPNAccountID)
			}
		}
	}

	if len(missingIDs) > 0 && s.db != nil {
		var bindings []accountBinding
		batchCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
		if err := exactVPNTenant(s.db.WithContext(batchCtx).Model(&accountBinding{}), "tenant_id", tenant.FromTenant(ctx)).
			Where("id IN ? AND status = 1 AND is_deleted = 0", missingIDs).
			Find(&bindings).Error; err == nil {
			byID := make(map[snowflake.ID]accountBinding, len(bindings))
			for _, b := range bindings {
				byID[b.ID] = b
			}
			for _, i := range activeIndices {
				if _, ok := resolvedAccounts[i]; ok {
					continue
				}
				row := rows[i]
				if row.VPNAccountID == nil {
					continue
				}
				if b, ok := byID[*row.VPNAccountID]; ok && b.OwnerUserID == row.OwnerUserID && b.PanelKey == row.PanelKey {
					resolvedAccounts[i] = b
				}
			}
		}
	}

	type panelFetchBatch struct {
		names     []string
		seen      map[string]struct{}
		snapshots map[string]marzban.AccountSnapshot
		failed    map[string]error
		panelErr  error
	}
	batches := make(map[string]*panelFetchBatch)
	for _, i := range activeIndices {
		account, ok := resolvedAccounts[i]
		if !ok {
			continue
		}
		batch := batches[account.PanelKey]
		if batch == nil {
			batch = &panelFetchBatch{seen: make(map[string]struct{})}
			batches[account.PanelKey] = batch
		}
		if _, dup := batch.seen[account.Username]; !dup {
			batch.seen[account.Username] = struct{}{}
			batch.names = append(batch.names, account.Username)
		}
	}

	var pending sync.WaitGroup
	for key, batch := range batches {
		pending.Go(func() {
			panel, err := s.readPanel(ctx, key)
			if err != nil {
				batch.panelErr = err
				return
			}
			if len(batch.names) == 1 {
				snapshot, err := panel.Account(ctx, batch.names[0])
				if err != nil {
					batch.failed = map[string]error{batch.names[0]: err}
					return
				}
				batch.snapshots = map[string]marzban.AccountSnapshot{batch.names[0]: snapshot}
				return
			}
			batch.snapshots, batch.failed = s.fetchPanelSnapshots(ctx, panel, batch.names)
		})
	}
	pending.Wait()

	for _, i := range activeIndices {
		account, ok := resolvedAccounts[i]
		if !ok {
			continue
		}
		view := views[i]
		if account.isFrozen() {
			view.State = "disabled"
			view.FreezeReason = account.FreezeReason
			view.NodeState = "inactive"
		}
		batch := batches[account.PanelKey]
		if batch == nil || batch.panelErr != nil {
			continue
		}
		if remoteErr := batch.failed[account.Username]; remoteErr != nil {
			if rows[i].InboundTags != nil && view.NodeState != "inactive" && errors.Is(remoteErr, marzban.ErrNotFound) {
				view.NodeState = "unavailable"
			}
			continue
		}
		snapshot, found := batch.snapshots[account.Username]
		if !found || snapshot.CreatedAt != account.RemoteCreatedAt {
			if found && rows[i].InboundTags != nil && view.NodeState != "inactive" {
				view.NodeState = "unavailable"
			}
			continue
		}
		view.UsedBytes = rows[i].periodUsage(snapshot.UsedBytes)
		if view.UsedBytes != nil {
			view.UsageState = "available"
		}
		if snapshot.Status == "disabled" || snapshot.Status == "limited" {
			view.State = snapshot.Status
		}
		if account.isFrozen() {
			view.State = "disabled"
			view.FreezeReason = account.FreezeReason
		}
		if view.State == "disabled" || snapshot.Status == "expired" || snapshot.Status == "on_hold" {
			view.NodeState = "inactive"
		} else if target := rows[i].inboundTarget(); target != nil {
			change := marzban.AccountChange{Inbounds: target}
			view.NodeState = "unavailable"
			if subscriptionAccountMatches(rows[i], account, snapshot) && change.Matches(snapshot) {
				view.NodeState = "confirmed"
				view.NodeNames = rows[i].InboundTags
			}
		}
	}
	return views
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
	if row.view(time.Now().UTC()).State != "active" {
		return nil, status.Error(codes.FailedPrecondition, "订阅尚未生效或已到期")
	}
	account, err := s.subscriptionAccount(ctx, row)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "订阅账户不存在")
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "订阅账户暂不可查询")
	}
	if account.isFrozen() {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountFrozen, xerr.MapErrMsg(xerr.VPNAccountFrozen)))
	}
	link, err := s.cachedSubscriptionLink(ctx, tenant.FromTenant(ctx), account, row.ID)
	if err != nil {
		return nil, err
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
	baseQ := subscriptionRows(ctx, s.db).
		Where("vpn_account_id IN ? AND status = ? AND renewal_subscription_id IS NULL AND cancel_state = 0 AND superseded_by_id IS NULL", ids, subscriptionDelivered)
	if s.db.Dialector.Name() == database.DriverPostgres {
		if err := baseQ.
			Select("DISTINCT ON (vpn_account_id) blade_vpn_subscription.*").
			Order("vpn_account_id, holds_slot DESC, starts_at DESC, id DESC").
			Find(&rows).Error; err != nil {
			return nil, status.Error(codes.Unavailable, "账户套餐暂不可查询")
		}
	} else {
		var candidates []subscription
		if err := baseQ.
			Order("vpn_account_id ASC, holds_slot DESC, starts_at DESC, id DESC").
			Find(&candidates).Error; err != nil {
			return nil, status.Error(codes.Unavailable, "账户套餐暂不可查询")
		}
		seen := make(map[snowflake.ID]struct{}, len(ids))
		for _, cand := range candidates {
			if cand.VPNAccountID == nil {
				continue
			}
			if _, ok := seen[*cand.VPNAccountID]; ok {
				continue
			}
			seen[*cand.VPNAccountID] = struct{}{}
			rows = append(rows, cand)
		}
	}

	rootByID := make(map[snowflake.ID]subscription, len(rows))
	rootIDs := make([]snowflake.ID, 0, len(rows))
	for _, row := range rows {
		if row.ServiceExpiresAt != 0 {
			rootByID[row.ID] = row
			rootIDs = append(rootIDs, row.ID)
		}
	}

	cycleByRoot := make(map[snowflake.ID]subscription, len(rootIDs))
	if len(rootIDs) > 0 {
		var cycles []subscription
		if err := subscriptionRows(ctx, s.db).
			Where("renewal_subscription_id IN ? AND status = ? AND cancel_state = 0 AND traffic_state = ?",
				rootIDs, subscriptionDelivered, trafficApplied).
			Order("renewal_subscription_id ASC, starts_at DESC, id DESC").
			Find(&cycles).Error; err != nil {
			return nil, status.Error(codes.Unavailable, "账户流量周期暂不可查询")
		}
		for _, cycle := range cycles {
			if cycle.RenewalSubscriptionID == nil {
				continue
			}
			rootID := *cycle.RenewalSubscriptionID
			if _, exists := cycleByRoot[rootID]; exists {
				continue
			}
			root, ok := rootByID[rootID]
			if !ok || root.VPNAccountID == nil || cycle.VPNAccountID == nil ||
				*cycle.VPNAccountID != *root.VPNAccountID || cycle.OwnerUserID != root.OwnerUserID {
				continue
			}
			cycleByRoot[rootID] = cycle
		}
	}

	for _, row := range rows {
		if cycle, ok := cycleByRoot[row.ID]; ok && cycle.ID != 0 {
			row.useTrafficCycle(cycle)
		}
		if row.VPNAccountID != nil {
			out[*row.VPNAccountID] = row
		}
	}
	return out, nil
}

func (sub subscription) attachToAccount(view *v1.AccountView, now time.Time, remoteUsage *int64) {
	if sub.ID == 0 {
		return
	}
	view.Subscription = sub.view(now)
	wasActive := view.Subscription.State == "active"
	if view.GetFrozen() && wasActive {
		view.Subscription.State = "disabled"
		view.Subscription.FreezeReason = view.GetFreezeReason()
	}
	if wasActive && view.Snapshot != nil {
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
