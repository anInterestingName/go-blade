// Package server 实现 VPN 面板入站核对与存量接入。
package server

import (
	"context"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	inboundReviewAction = "inbounds"
	inboundReviewLimit  = 20
)

type inboundReview struct {
	Revision  snowflake.ID `json:"revision"`
	CycleID   snowflake.ID `json:"cycleId"`
	VersionID snowflake.ID `json:"versionId"`
	OrderID   snowflake.ID `json:"orderId"`
	Target    []string     `json:"target"`
	Observed  []string     `json:"observed"`
	Adoption  bool         `json:"adoption"`
}

func inboundPlatformRead(ctx context.Context) context.Context {
	return tenant.WithCrossTenant(database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})))
}

func inboundTenant(ctx context.Context, account accountBinding) context.Context {
	return tenant.WithTenant(database.WithSensitiveSQL(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})), account.TenantID)
}

func inboundAccounts(ctx context.Context, db *gorm.DB, panel panelRow) *gorm.DB {
	return db.WithContext(inboundPlatformRead(ctx)).Model(&accountBinding{}).Where("panel_key = ? AND is_deleted = 0", panel.PanelKey)
}

func inboundReviewOps(ctx context.Context, db *gorm.DB, account accountBinding) *gorm.DB {
	return exactVPNTenant(db.WithContext(ctx).Model(&accountOperation{}), "tenant_id", account.TenantID).
		Where("account_id = ? AND owner_user_id = ? AND panel_key = ? AND action = ? AND is_deleted = 0",
			account.ID, account.OwnerUserID, account.PanelKey, inboundReviewAction)
}

func (s *Server) inboundCycle(ctx context.Context, db *gorm.DB, panel panelRow, account accountBinding, now time.Time) (subscription, string, error) {
	var rows []subscription
	q := subscriptionRows(ctx, db).Where("vpn_account_id = ? AND owner_user_id = ?", account.ID, account.OwnerUserID)
	err := q.Where("status = ? AND renewal_subscription_id IS NULL AND cancel_state = 0 AND superseded_by_id IS NULL AND starts_at <= ?",
		subscriptionDelivered, now.Unix()).Order("starts_at DESC, id DESC").Limit(2).Find(&rows).Error
	if err != nil {
		return subscription{}, "", err
	}
	if len(rows) == 0 {
		return subscription{}, "cycle_unknown", nil
	}
	root := rows[0]
	if len(rows) == 2 && rows[1].serviceExpiry() > now.Unix() && root.serviceExpiry() > now.Unix() {
		return root, "cycle_ambiguous", nil
	}
	cycle, err := s.activeAccountTrafficCycle(ctx, db, root)
	if err != nil {
		return subscription{}, "", err
	}
	if cycle.PanelID != panel.ID || cycle.PanelKey != panel.PanelKey || cycle.Protocol != panel.CreateProtocol ||
		cycle.RemoteCreatedAt == "" || cycle.RemoteCreatedAt != account.RemoteCreatedAt {
		return cycle, "cycle_identity_unknown", nil
	}
	var version catalogVersion
	err = exactVPNTenant(db.WithContext(ctx), "tenant_id", account.TenantID).Where("id = ? AND plan_id = ? AND published_at IS NOT NULL", cycle.VersionID, cycle.PlanID).Take(&version).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return cycle, "version_unknown", nil
	}
	return cycle, "", err
}

func inboundPending(ctx context.Context, db *gorm.DB, account accountBinding, now time.Time, exclude snowflake.ID) (bool, error) {
	var count int64
	ops := exactVPNTenant(db.WithContext(ctx).Model(&accountOperation{}), "tenant_id", account.TenantID)
	if err := ops.Where("account_id = ? AND id <> ? AND status IN ? AND is_deleted = 0", account.ID, exclude,
		[]int16{operationQueued, operationDispatching, operationUnverified}).Count(&count).Error; err != nil || count > 0 {
		return count > 0, err
	}
	err := subscriptionRows(ctx, db).Where("owner_user_id = ? AND cancel_state <> ?", account.OwnerUserID, cancelCancelled).
		Where(`(status BETWEEN ? AND ? OR (status = ? AND (starts_at = 0 OR starts_at <= ?)) OR
			traffic_state = ? OR (renewal_subscription_id IS NOT NULL AND status = ? AND traffic_state = ? AND starts_at <= ? AND expires_at > ?)
			OR cancel_state = ? OR reset_state = ?)`, subscriptionSending, subscriptionConfirming,
			subscriptionQueued, now.Unix(), trafficPrepared, subscriptionDelivered, trafficPending, now.Unix(), now.Unix(), cancelCancelling, resetPending).
		Count(&count).Error
	return count > 0, err
}

func snapshotTags(account accountBinding, panel panelRow, snapshot marzban.AccountSnapshot) ([]string, string) {
	if account.RemoteCreatedAt == "" || snapshot.CreatedAt != account.RemoteCreatedAt || snapshot.Username != account.Username {
		return nil, "remote_identity_mismatch"
	}
	tags, ok := snapshot.Inbounds[panel.CreateProtocol]
	if !ok || len(snapshot.Inbounds) != 1 {
		return nil, "protocol_mismatch"
	}
	if len(tags) == 0 {
		return nil, "empty_inbounds"
	}
	return slices.Sorted(slices.Values(tags)), ""
}

func inboundAccountView(account accountBinding, cycle subscription, snapshot marzban.AccountSnapshot) *v1.InboundReviewResult {
	out := &v1.InboundReviewResult{Id: account.ID.Int64(), AccountId: account.ID.Int64(), TenantId: account.TenantID,
		Username: account.Username, Frozen: account.isFrozen(), CycleId: cycle.ID.Int64(), VersionId: cycle.VersionID.Int64(),
		OrderId: cycle.OrderID.Int64(), Name: cycle.PlanName, RemoteStatus: snapshot.Status, TargetTags: cycle.InboundTags}
	if snapshot.QuotaBytes != nil {
		out.QuotaBytes = *snapshot.QuotaBytes
	}
	if snapshot.ExpiresAt != nil {
		out.ExpiresAt = *snapshot.ExpiresAt
	}
	return out
}

func inboundOpView(op accountOperation) *v1.InboundReviewResult {
	state := "pending"
	switch op.Status {
	case operationConfigured:
		state = "verified"
	case operationRejected:
		state = "manual"
	}
	review := op.InboundReview
	return &v1.InboundReviewResult{Id: op.ID.Int64(), AccountId: op.AccountID.Int64(), CycleId: review.CycleID.Int64(),
		VersionId: review.VersionID.Int64(), OrderId: review.OrderID.Int64(), TenantId: op.TenantID,
		Username: op.Username, State: state, Reason: op.Reason, RequestId: op.RequestID,
		ObservedTags: review.Observed, TargetTags: review.Target, Revision: review.Revision.Int64(),
		Adoption:  review.Adoption,
		UpdatedAt: op.UpdateTime.UTC().Format(time.RFC3339Nano), ActorId: op.UpdateUser.Int64()}
}

// ListInboundReview 分页预览面板的受管账户、历史核对、受影响版本和待核实订单。
func (s *Server) ListInboundReview(ctx context.Context, req *v1.InboundReviewListRequest) (*v1.InboundReviewPage, error) {
	if _, err := s.panelAccess(ctx, v1.PermissionPanelEdit); err != nil {
		return nil, err
	}
	if req.GetPanelId() <= 0 || req.GetAfterId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "面板或游标无效")
	}
	panel, err := loadPanel(ctx, s.db, req.GetPanelId(), "", false)
	if err != nil {
		return nil, err
	}
	var rows []*v1.InboundReviewResult
	switch req.GetView() {
	case "accounts":
		rows, err = s.previewInboundAccounts(ctx, panel, req.GetAfterId())
	case "history":
		var ops []accountOperation
		query := s.db.WithContext(inboundPlatformRead(ctx)).Where("panel_key = ? AND action = ? AND is_deleted = 0 AND inbound_review IS NOT NULL",
			panel.PanelKey, inboundReviewAction)
		if req.GetAfterId() != 0 {
			query = query.Where("id < ?", req.GetAfterId())
		}
		err = query.Order("id DESC").Limit(inboundReviewLimit + 1).Find(&ops).Error
		for _, op := range ops {
			rows = append(rows, inboundOpView(op))
		}
	case "versions", "orders":
		rows, err = s.inboundAffected(ctx, panel, req.GetView(), req.GetAfterId())
	default:
		return nil, status.Error(codes.InvalidArgument, "核对视图无效")
	}
	if err != nil {
		return nil, panelCatalogError(err)
	}
	out := &v1.InboundReviewPage{Records: rows}
	if len(rows) > inboundReviewLimit {
		out.Records = rows[:inboundReviewLimit]
		out.NextAfterId = out.Records[inboundReviewLimit-1].Id
	}
	return out, nil
}

func (s *Server) previewInboundAccounts(ctx context.Context, panel panelRow, after int64) ([]*v1.InboundReviewResult, error) {
	var accounts []accountBinding
	if err := inboundAccounts(ctx, s.db, panel).Where("id > ?", after).Order("id").Limit(inboundReviewLimit + 1).Find(&accounts).Error; err != nil {
		return nil, err
	}
	names := make([]string, 0, len(accounts))
	for _, account := range accounts {
		names = append(names, account.Username)
	}
	client, panelErr := s.panels.client(panel)
	var snapshots map[string]marzban.AccountSnapshot
	if panelErr == nil && len(names) > 0 {
		snapshots, panelErr = client.Accounts(ctx, names)
	}
	var out []*v1.InboundReviewResult
	for _, account := range accounts {
		checkCtx := inboundTenant(ctx, account)
		now := time.Now().UTC()
		cycle, reason, err := s.inboundCycle(checkCtx, s.db, panel, account, now)
		if err != nil {
			return nil, err
		}
		pending, err := inboundPending(checkCtx, s.db, account, now, 0)
		if err != nil {
			return nil, err
		}
		snapshot, found := snapshots[account.Username]
		row := inboundAccountView(account, cycle, snapshot)
		row.Revision = panel.InboundRevision.Int64()
		row.ObservedTags, row.Reason = snapshotTags(account, panel, snapshot)
		switch {
		case pending:
			row.State, row.Reason = "pending", "account_in_flight"
		case panelErr != nil:
			row.State, row.Reason = "pending", "panel_unavailable"
		case !found:
			row.State, row.Reason = "manual", "remote_missing"
		case reason != "":
			row.State, row.Reason = "manual", reason
		case row.Reason != "" && (row.Reason != "empty_inbounds" || cycle.InboundTags == nil):
			row.State = "manual"
		case !panel.InboundSyncOK || panel.InboundRevision == 0:
			row.State, row.Reason = "pending", "catalog_changed"
		case cycle.InboundTags == nil:
			row.State, row.Reason = "adoptable", "confirm_mapping"
		default:
			row.State, row.Reason = "ready", ""
			if err := checkInboundReviewTags(checkCtx, s.db, panel, cycle.InboundTags, cycle.InboundAdopted, true); err != nil {
				if status.Code(err) != codes.FailedPrecondition {
					return nil, err
				}
				row.State, row.Reason = "manual", "target_unavailable"
			} else if !slices.Equal(row.ObservedTags, slices.Sorted(slices.Values(cycle.InboundTags))) {
				row.State, row.Reason = "drift", "inbound_drift"
			}
		}
		out = append(out, row)
	}
	return out, nil
}

func checkInboundReviewTags(ctx context.Context, db *gorm.DB, panel panelRow, tags []string, legacy, isolated bool) error {
	var count int64
	query := panelInbounds(ctx, db, panel.ID).Where("protocol = ? AND missing = ? AND tag IN ?", panel.CreateProtocol, false, tags)
	query = query.Where("(status = ? OR (? AND status = ?) OR (? AND isolated_revision = ? AND status = ?))",
		inboundPublished, legacy, inboundDiscovered, isolated && panel.InboundRevision > 0, panel.InboundRevision, inboundQuarantined)
	if err := query.Count(&count).Error; err != nil {
		return err
	}
	if len(tags) == 0 || count != int64(len(tags)) {
		return status.Error(codes.FailedPrecondition, "目标包含未确认或缺失的入站")
	}
	return nil
}

// ApplyInboundReview 用持久请求标识认领单个账户，并可使用同一请求独立重试。
func (s *Server) ApplyInboundReview(ctx context.Context, req *v1.InboundReviewRequest) (*v1.InboundReviewResult, error) {
	policy, err := s.panelAccess(ctx, v1.PermissionPanelEdit)
	if err != nil {
		return nil, err
	}
	if !s.subscriptionEnabled() {
		return nil, status.Error(codes.Unavailable, "VPN 订阅写入未启用")
	}
	if req.GetPanelId() <= 0 || req.GetRevision() <= 0 || req.GetAccountId() < 0 || !operationKeyPattern.MatchString(req.GetRequestId()) ||
		!validReviewTags(req.GetTargetTags()) || !validReviewTags(req.GetObservedTags()) {
		return nil, status.Error(codes.InvalidArgument, "核对参数无效")
	}
	panel, err := loadPanel(ctx, s.db, req.GetPanelId(), "", false)
	if err != nil {
		return nil, err
	}
	if req.GetAccountId() == 0 {
		return s.mapLegacyInboundOrder(ctx, panel, req, snowflake.ID(policy.GetUserId()))
	}
	var account accountBinding
	if err := inboundAccounts(ctx, s.db, panel).Where("id = ?", req.GetAccountId()).Take(&account).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "面板账户不存在")
		}
		return nil, panelCatalogError(err)
	}
	ctx = inboundTenant(ctx, account)
	var op accountOperation
	var claimed bool
	actor := snowflake.ID(policy.GetUserId())
	dept := snowflake.ID(policy.GetDeptId())
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, account.OwnerUserID); err != nil {
			return err
		}
		if err := ownerAccounts(ctx, tx, account.OwnerUserID).Where("id = ? AND panel_key = ?", account.ID, panel.PanelKey).Take(&account).Error; err != nil {
			return err
		}
		var err error
		panel, err = loadPanelShare(ctx, tx, req.GetPanelId(), "")
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		err = inboundReviewOps(ctx, tx, account).Where("request_id = ?", req.GetRequestId()).Take(&op).Error
		if err == nil {
			claimed, err = claimInboundRetry(ctx, tx, account, &op, req, actor, now)
			return err
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		op, err = s.reserveInboundReview(ctx, tx, panel, account, req, actor, dept, now)
		claimed = err == nil
		return err
	})
	if err != nil {
		return nil, panelCatalogError(err)
	}
	if !claimed {
		return inboundOpView(op), nil
	}
	return s.executeInboundReview(ctx, panel, account, op)
}

func validReviewTags(tags []string) bool {
	if len(tags) > 100 {
		return false
	}
	for _, tag := range tags {
		if tag == "" || !utf8.ValidString(tag) || utf8.RuneCountInString(tag) > 255 {
			return false
		}
	}
	return len(slices.Compact(slices.Sorted(slices.Values(tags)))) == len(tags)
}

func claimInboundRetry(ctx context.Context, tx *gorm.DB, account accountBinding, op *accountOperation, req *v1.InboundReviewRequest, actor snowflake.ID, now time.Time) (bool, error) {
	review := op.InboundReview
	if review == nil || review.Revision.Int64() != req.GetRevision() || (review.Adoption &&
		(review.CycleID.Int64() != req.GetCycleId() || review.VersionID.Int64() != req.GetVersionId() ||
			!slices.Equal(review.Target, slices.Sorted(slices.Values(req.GetTargetTags()))) ||
			!slices.Equal(review.Observed, slices.Sorted(slices.Values(req.GetObservedTags()))))) ||
		(!review.Adoption && (req.GetCycleId() != 0 || req.GetVersionId() != 0 || len(req.GetTargetTags()) != 0 || len(req.GetObservedTags()) != 0)) {
		return false, status.Error(codes.AlreadyExists, "同一请求标识已用于其他核对目标")
	}
	if op.Status == operationConfigured || op.Status == operationRejected ||
		(op.Status == operationDispatching && now.Sub(op.UpdateTime) < reconcileAfter) {
		return false, nil
	}
	result := inboundReviewOps(ctx, tx, account).Where("id = ? AND status = ?", op.ID, op.Status).
		UpdateColumns(map[string]any{"status": operationDispatching, "update_user": actor, "update_time": now})
	op.Status, op.UpdateUser, op.UpdateTime = operationDispatching, actor, now
	return result.RowsAffected == 1, result.Error
}

func (s *Server) reserveInboundReview(ctx context.Context, tx *gorm.DB, panel panelRow, account accountBinding, req *v1.InboundReviewRequest, actor, dept snowflake.ID, now time.Time) (accountOperation, error) {
	if !panel.InboundSyncOK || panel.Status != 1 || panel.InboundRevision.Int64() != req.GetRevision() {
		return accountOperation{}, status.Error(codes.Aborted, "请刷新目录后重新预览")
	}
	pending, err := inboundPending(ctx, tx, account, now, 0)
	if err != nil {
		return accountOperation{}, err
	}
	if pending {
		return accountOperation{}, status.Error(codes.FailedPrecondition, "账户有在途操作或待确认订单")
	}
	cycle, reason, err := s.inboundCycle(ctx, tx, panel, account, now)
	if err != nil {
		return accountOperation{}, err
	}
	if reason != "" {
		return accountOperation{}, status.Error(codes.FailedPrecondition, "无法确认账户的历史版本或生效周期")
	}
	review := &inboundReview{Revision: panel.InboundRevision, CycleID: cycle.ID, VersionID: cycle.VersionID, OrderID: cycle.OrderID,
		Target: slices.Sorted(slices.Values(cycle.InboundTags)), Adoption: cycle.InboundTags == nil}
	if review.Adoption {
		if req.GetCycleId() != cycle.ID.Int64() || req.GetVersionId() != cycle.VersionID.Int64() || len(req.GetObservedTags()) == 0 || len(req.GetTargetTags()) == 0 {
			return accountOperation{}, status.Error(codes.FailedPrecondition, "接入须明确确认历史版本、当前周期和节点映射")
		}
		review.Target = slices.Sorted(slices.Values(req.GetTargetTags()))
		review.Observed = slices.Sorted(slices.Values(req.GetObservedTags()))
	} else if req.GetCycleId() != 0 || req.GetVersionId() != 0 || len(req.GetTargetTags()) != 0 || len(req.GetObservedTags()) != 0 {
		return accountOperation{}, status.Error(codes.InvalidArgument, "已纳管周期仅能使用其已生效的节点目标")
	}
	if err := checkInboundReviewTags(ctx, tx, panel, review.Target, review.Adoption || cycle.InboundAdopted, !review.Adoption); err != nil {
		return accountOperation{}, err
	}
	var additions []string
	if review.Adoption {
		for _, tag := range review.Target {
			if !slices.Contains(review.Observed, tag) {
				additions = append(additions, tag)
			}
		}
	}
	if len(additions) > 0 {
		if err := checkInboundReviewTags(ctx, tx, panel, additions, false, false); err != nil {
			return accountOperation{}, err
		}
	}
	op := accountOperation{ID: snowflake.NextID(), RequestID: req.GetRequestId(), Action: inboundReviewAction,
		AccountID: account.ID, PanelKey: panel.PanelKey, Username: account.Username, RemoteCreatedAt: account.RemoteCreatedAt,
		Protocol: panel.CreateProtocol, OwnerUserID: account.OwnerUserID, OwnerDeptID: account.OwnerDeptID, TenantID: account.TenantID,
		CreateTime: now, UpdateTime: now, CreateUser: actor, CreateDept: dept, UpdateUser: actor, Status: operationDispatching, InboundReview: review}
	return op, tx.WithContext(ctx).Create(&op).Error
}

func (s *Server) executeInboundReview(ctx context.Context, panel panelRow, account accountBinding, op accountOperation) (*v1.InboundReviewResult, error) {
	remoteCtx, cancel := context.WithTimeout(ctx, maxDispatchTime)
	defer cancel()
	state, reason := s.reviewRemoteInbounds(remoteCtx, panel, account, op)
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
	defer stop()
	err := s.db.WithContext(save).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(save, tx, account.OwnerUserID); err != nil {
			return err
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		if state == operationConfigured {
			cycle, cycleReason, err := s.inboundCycle(save, tx, panel, account, now)
			if err != nil {
				return err
			}
			if cycle.ID != op.InboundReview.CycleID || cycleReason != "" {
				state, reason = operationRejected, "cycle_changed"
			} else if op.InboundReview.Adoption && cycle.InboundTags == nil {
				cycle.InboundAdopted, cycle.InboundTags, cycle.UpdateUser, cycle.UpdateTime = true, op.InboundReview.Target, op.UpdateUser, now
				result := subscriptionRows(save, tx).Where("id = ? AND vpn_account_id = ? AND owner_user_id = ? AND inbound_tags IS NULL",
					cycle.ID, account.ID, account.OwnerUserID).Select("inbound_adopted", "inbound_tags", "update_user", "update_time").Updates(&cycle)
				if result.Error != nil || result.RowsAffected != 1 {
					return status.Error(codes.Unavailable, "接入结果待重新回读")
				}
			}
		}
		op.Status, op.Reason, op.UpdateTime = state, reason, now
		result := inboundReviewOps(save, tx, account).Where("id = ? AND status = ?", op.ID, operationDispatching).
			Select("status", "reason", "update_time", "inbound_review").UpdateColumns(&op)
		if result.Error != nil || result.RowsAffected != 1 {
			return status.Error(codes.Unavailable, "核对结果待重新回读")
		}
		return nil
	})
	if err != nil {
		return nil, panelCatalogError(err)
	}
	return inboundOpView(op), nil
}

func (s *Server) reviewRemoteInbounds(ctx context.Context, panel panelRow, account accountBinding, op accountOperation) (int16, string) {
	if account.RemoteCreatedAt != op.RemoteCreatedAt || account.Username != op.Username || panel.CreateProtocol != op.Protocol {
		return operationRejected, "remote_identity_mismatch"
	}
	client, err := s.panels.client(panel)
	if err != nil {
		return operationUnverified, "panel_unavailable"
	}
	if err := s.checkInboundPanelVersion(ctx, panel, client); err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			return operationRejected, "unsupported_panel_version"
		}
		return operationUnverified, "panel_unavailable"
	}
	snapshot, err := client.Account(ctx, account.Username)
	if errors.Is(err, marzban.ErrNotFound) {
		return operationRejected, "remote_missing"
	}
	if err != nil {
		return operationUnverified, "panel_unavailable"
	}
	observed, reason := snapshotTags(account, panel, snapshot)
	if reason != "" && reason != "empty_inbounds" {
		return operationRejected, reason
	}
	review := op.InboundReview
	if !review.Adoption && review.Observed == nil {
		review.Observed = observed
	}
	if slices.Equal(observed, review.Target) {
		return operationConfigured, "readback_verified"
	}
	if !panel.InboundSyncOK || panel.InboundRevision != review.Revision {
		return operationRejected, "catalog_changed"
	}
	if review.Adoption && !slices.Equal(observed, review.Observed) {
		return operationRejected, "preview_changed"
	}
	items, err := client.ListInbounds(ctx)
	if err != nil {
		return operationUnverified, "panel_unavailable"
	}
	same, err := sameInboundCatalog(ctx, s.db, panel.ID, items)
	if err != nil {
		return operationUnverified, "catalog_unavailable"
	}
	if !same {
		return operationRejected, "catalog_changed"
	}
	change := marzban.AccountChange{Inbounds: map[string][]string{op.Protocol: review.Target}}
	_, changeErr := client.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change)
	checked, readErr := client.Account(ctx, account.Username)
	if readErr == nil && checked.CreatedAt == account.RemoteCreatedAt && change.Matches(checked) {
		return operationConfigured, "readback_verified"
	}
	if errors.Is(changeErr, marzban.ErrUnsafeChange) || errors.Is(changeErr, marzban.ErrWriteRejected) {
		return operationRejected, "panel_rejected"
	}
	return operationUnverified, "readback_pending"
}
