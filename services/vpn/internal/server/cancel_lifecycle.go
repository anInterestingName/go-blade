package server

import (
	"container/list"
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"
	"unicode/utf8"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	cancelNone       int16 = 0
	cancelCancelling int16 = 1
	cancelCancelled  int16 = 2

	maxCancelBackoffEntries = 4096
)

var cancelBackoffSteps = [...]time.Duration{
	5 * time.Second,
	10 * time.Second,
	20 * time.Second,
	40 * time.Second,
	60 * time.Second,
}

type cancelBackoffEntry struct {
	id       snowflake.ID
	failures int
}

type cancelBackoffTracker struct {
	mu      sync.Mutex
	order   list.List
	entries map[snowflake.ID]*list.Element
}

func newCancelBackoffTracker() *cancelBackoffTracker {
	return &cancelBackoffTracker{
		entries: make(map[snowflake.ID]*list.Element),
	}
}

func cancelBackoffDuration(failures int) time.Duration {
	if failures <= 1 {
		return cancelBackoffSteps[0]
	}
	idx := failures - 1
	if idx >= len(cancelBackoffSteps) {
		return cancelBackoffSteps[len(cancelBackoffSteps)-1]
	}
	return cancelBackoffSteps[idx]
}

func (t *cancelBackoffTracker) record(id snowflake.ID) time.Duration {
	if id <= 0 {
		return cancelBackoffSteps[0]
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if elem, ok := t.entries[id]; ok {
		entry := elem.Value.(*cancelBackoffEntry)
		entry.failures++
		t.order.MoveToFront(elem)
		return cancelBackoffDuration(entry.failures)
	}
	if len(t.entries) >= maxCancelBackoffEntries {
		if oldest := t.order.Back(); oldest != nil {
			oldEntry := oldest.Value.(*cancelBackoffEntry)
			delete(t.entries, oldEntry.id)
			t.order.Remove(oldest)
		}
	}
	entry := &cancelBackoffEntry{id: id, failures: 1}
	t.entries[id] = t.order.PushFront(entry)
	return cancelBackoffDuration(1)
}

func (t *cancelBackoffTracker) clear(id snowflake.ID) {
	if id <= 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if elem, ok := t.entries[id]; ok {
		t.order.Remove(elem)
		delete(t.entries, id)
	}
}

func (s *Server) cancelBackoffStore() *cancelBackoffTracker {
	s.cancelBackoffsOnce.Do(func() {
		if s.cancelBackoffs == nil {
			s.cancelBackoffs = newCancelBackoffTracker()
		}
	})
	return s.cancelBackoffs
}

func (s *Server) recordCancelFailure(id snowflake.ID) time.Duration {
	if s == nil || id <= 0 {
		return cancelBackoffSteps[0]
	}
	return s.cancelBackoffStore().record(id)
}

func (s *Server) clearCancelFailure(id snowflake.ID) {
	if s == nil || id <= 0 {
		return
	}
	s.cancelBackoffStore().clear(id)
}

func cancelStateName(state int16) string {
	switch state {
	case cancelCancelling:
		return "cancelling"
	case cancelCancelled:
		return "cancelled"
	default:
		return "none"
	}
}

func cancelActionForRow(row subscription) string {
	if row.RenewalSubscriptionID != nil {
		return "cancel_renewal"
	}
	if row.ChangeType == "downgrade" {
		return "cancel_downgrade"
	}
	return ""
}

func refundedExpiresAtForRow(row subscription) int64 {
	if row.RenewalSubscriptionID != nil {
		return row.StartsAt
	}
	return 0
}

func truncateCancelReason(reason string) string {
	const maxBytes = 64
	if len(reason) <= maxBytes {
		return reason
	}
	out := reason
	for len(out) > maxBytes {
		_, size := utf8.DecodeLastRuneInString(out)
		if size <= 0 {
			return out[:maxBytes]
		}
		out = out[:len(out)-size]
	}
	return out
}

// CancelFulfillment 按履约标识取消待生效降档或按 LIFO 回退未生效续期。
func (f *fulfillmentBackend) CancelFulfillment(ctx context.Context, req *fv1.CancelFulfillmentRequest) (*fv1.CancelFulfillmentResult, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	buyer := snowflake.ID(fulfillment.ParseID(req.GetBuyerId()))
	orderID := snowflake.ID(fulfillment.ParseID(req.GetOrderId()))
	fid := req.GetFulfillmentId()
	reason := truncateCancelReason(req.GetReason())
	if reason == "" {
		reason = "buyer_cancelled"
	}

	var row subscription
	var immediate *fv1.CancelFulfillmentResult
	leaseToken := snowflake.NextID()
	now := time.Now().UTC()

	err := f.vpn.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, buyer); err != nil {
			return err
		}
		if err := subscriptionRows(ctx, tx).
			Where("source = ? AND create_user = 0 AND request_id = ? AND owner_user_id = ?",
				subscriptionCommerce, fid, buyer).
			Take(&row).Error; err != nil {
			return err
		}
		if row.OrderID != orderID {
			return status.Error(codes.FailedPrecondition, "履约关联订单不一致")
		}
		if row.CancelState == cancelCancelled {
			if row.CancelReason == cancelReasonAdminAccountDeleted {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "account_deleted",
					CancelAction:  cancelActionForRow(row),
				}
				return nil
			}
			immediate = &fv1.CancelFulfillmentResult{
				FulfillmentId:     fid,
				Status:            fulfillment.CancelStatusCancelled,
				RefundedExpiresAt: refundedExpiresAtForRow(row),
				CancelAction:      cancelActionForRow(row),
			}
			return nil
		}
		if row.CancelState == cancelCancelling {
			if err := subscriptionRows(ctx, tx).Where("id = ? AND cancel_state = ?", row.ID, cancelCancelling).
				Updates(map[string]any{"lease_token": leaseToken, "update_time": now, "update_user": 0}).Error; err != nil {
				return err
			}
			row.LeaseToken = leaseToken
			return nil
		}

		// 1. 待生效降档
		if row.ChangeType == "downgrade" {
			if row.Status != subscriptionQueued || row.StartsAt <= now.Unix() {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "cancel_too_late",
					CancelAction:  "cancel_downgrade",
				}
				return nil
			}
			res := subscriptionRows(ctx, tx).Where("id = ? AND status = ? AND cancel_state = ?", row.ID, subscriptionQueued, cancelNone).
				Updates(map[string]any{
					"cancel_state":  cancelCancelled,
					"cancelled_at":  now.Unix(),
					"cancel_reason": reason,
					"status":        subscriptionRejected,
					"failure_code":  "buyer_cancelled",
					"next_attempt":  nil,
					"holds_slot":    subscriptionSlotFree,
					"lease_token":   0,
					"update_user":   0,
					"update_time":   now,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return gorm.ErrRecordNotFound
			}
			immediate = &fv1.CancelFulfillmentResult{
				FulfillmentId: fid,
				Status:        fulfillment.CancelStatusCancelled,
				CancelAction:  "cancel_downgrade",
			}
			return nil
		}

		// 2. 未生效续期（仅支持直接续期）
		if row.RenewalSubscriptionID != nil {
			if row.Status != subscriptionDelivered || row.TrafficState != trafficPending || row.StartsAt <= now.Unix() {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "cancel_too_late",
					CancelAction:  "cancel_renewal",
				}
				return nil
			}
			var downCount int64
			if err := subscriptionRows(ctx, tx).
				Where("owner_user_id = ? AND change_type = ? AND cancel_state = 0 AND status = ? AND expires_at > ?",
					row.OwnerUserID, "downgrade", subscriptionQueued, now.Unix()).
				Count(&downCount).Error; err != nil {
				return err
			}
			if downCount > 0 {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "cancel_downgrade_first",
					CancelAction:  "cancel_renewal",
				}
				return nil
			}
			var newerCount int64
			if err := subscriptionRows(ctx, tx).
				Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND (starts_at > ? OR (starts_at = ? AND id > ?))",
					*row.RenewalSubscriptionID, subscriptionDelivered, row.StartsAt, row.StartsAt, row.ID).
				Count(&newerCount).Error; err != nil {
				return err
			}
			if newerCount > 0 {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "must_cancel_latest_renewal_first",
					CancelAction:  "cancel_renewal",
				}
				return nil
			}
			var root subscription
			err := subscriptionRows(ctx, tx).
				Where("id = ? AND owner_user_id = ? AND renewal_subscription_id IS NULL AND status = ? AND cancel_state = 0 AND superseded_by_id IS NULL",
					*row.RenewalSubscriptionID, row.OwnerUserID, subscriptionDelivered).
				Take(&root).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "cancel_too_late",
					CancelAction:  "cancel_renewal",
				}
				return nil
			}
			if err != nil {
				return err
			}
			idle, err := renewalAccountIdle(ctx, tx, row)
			if err != nil {
				return err
			}
			var pendingTraffic int64
			if err := subscriptionRows(ctx, tx).
				Where("vpn_account_id = ? AND traffic_state = ?", row.VPNAccountID, trafficPrepared).
				Count(&pendingTraffic).Error; err != nil {
				return err
			}
			var queuedRenewals int64
			if err := subscriptionRows(ctx, tx).
				Where("renewal_subscription_id = ? AND status BETWEEN ? AND ?",
					root.ID, subscriptionQueued, subscriptionConfirming).
				Count(&queuedRenewals).Error; err != nil {
				return err
			}
			if !idle || pendingTraffic > 0 || queuedRenewals > 0 {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "account_pending",
					CancelAction:  "cancel_renewal",
				}
				return nil
			}
			if root.serviceExpiry() != row.ExpiresAt {
				immediate = &fv1.CancelFulfillmentResult{
					FulfillmentId: fid,
					Status:        fulfillment.CancelStatusRejected,
					FailureCode:   "cancel_too_late",
					CancelAction:  "cancel_renewal",
				}
				return nil
			}
			res := subscriptionRows(ctx, tx).Where("id = ? AND status = ? AND traffic_state = ? AND cancel_state = ?",
				row.ID, subscriptionDelivered, trafficPending, cancelNone).
				Updates(map[string]any{
					"cancel_state":         cancelCancelling,
					"cancel_reason":        reason,
					"cancel_next_attempt":  nil,
					"traffic_next_attempt": nil,
					"lease_token":          leaseToken,
					"update_user":          0,
					"update_time":          now,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return gorm.ErrRecordNotFound
			}
			row.CancelState = cancelCancelling
			row.CancelReason = reason
			row.CancelNextAttempt = nil
			row.TrafficNextAttempt = nil
			row.LeaseToken = leaseToken
			return nil
		}

		// 3. 其他类型（activate/upgrade/已生效/已失败）不可取消
		immediate = &fv1.CancelFulfillmentResult{
			FulfillmentId: fid,
			Status:        fulfillment.CancelStatusRejected,
			FailureCode:   "cancel_too_late",
			CancelAction:  cancelActionForRow(row),
		}
		return nil
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "履约不存在")
	}
	if err != nil {
		return nil, planDBError(err)
	}
	if immediate != nil {
		if immediate.Status == fulfillment.CancelStatusCancelled && row.VPNAccountID != nil {
			f.vpn.invalidateSubLink(ctx, row.TenantID, row.PanelKey, *row.VPNAccountID, row.ID)
			if row.RenewalSubscriptionID != nil {
				f.vpn.invalidateSubLink(ctx, row.TenantID, row.PanelKey, *row.VPNAccountID, *row.RenewalSubscriptionID)
			}
		}
		return immediate, nil
	}

	cancelFailed := true
	defer func() {
		if row.CancelState == cancelCancelling && row.LeaseToken != 0 {
			save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer stop()
			releaseNow := time.Now().UTC()
			updates := map[string]any{"lease_token": 0, "update_time": releaseNow, "update_user": 0}
			if cancelFailed {
				backoff := f.vpn.recordCancelFailure(row.ID)
				updates["cancel_next_attempt"] = releaseNow.Add(backoff)
			}
			_ = subscriptionRows(save, f.vpn.db).
				Where("id = ? AND cancel_state = ? AND lease_token = ?", row.ID, cancelCancelling, row.LeaseToken).
				Updates(updates).Error
		}
	}()

	if err := f.vpn.reconcileCancellingRenewal(ctx, &row); err != nil {
		return &fv1.CancelFulfillmentResult{
			FulfillmentId:     fid,
			Status:            fulfillment.CancelStatusCancelling,
			RefundedExpiresAt: row.StartsAt,
			CancelAction:      "cancel_renewal",
		}, nil
	}
	cancelFailed = false
	return &fv1.CancelFulfillmentResult{
		FulfillmentId:     fid,
		Status:            fulfillment.CancelStatusCancelled,
		RefundedExpiresAt: row.StartsAt,
		CancelAction:      "cancel_renewal",
	}, nil
}

func (s *Server) reconcileCancellingRenewal(ctx context.Context, row *subscription) error {
	if row.RenewalSubscriptionID == nil {
		return marzban.ErrResponse
	}
	account, err := s.subscriptionAccount(ctx, *row)
	if err != nil {
		return err
	}
	_, writer, err := s.operationPanel(ctx, row.PanelKey)
	if err != nil {
		return err
	}
	if writer == nil {
		return marzban.ErrUnavailable
	}
	change := marzban.AccountChange{PreviousExpiry: &row.ExpiresAt, ExpiresAt: &row.StartsAt}
	if _, err := writer.ChangeAccount(ctx, account.Username, account.RemoteCreatedAt, change); err != nil {
		return err
	}

	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	cancelNow := time.Now().UTC()
	err = s.db.WithContext(save).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(save, tx, row.OwnerUserID); err != nil {
			return err
		}
		res := subscriptionRows(save, tx).
			Where("id = ? AND cancel_state = ?", row.ID, cancelCancelling).
			Updates(map[string]any{
				"cancel_state":         cancelCancelled,
				"cancelled_at":         cancelNow.Unix(),
				"failure_code":         "buyer_cancelled",
				"traffic_state":        trafficElapsed,
				"traffic_next_attempt": nil,
				"cancel_next_attempt":  nil,
				"lease_token":          0,
				"update_user":          0,
				"update_time":          cancelNow,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return nil
		}
		return subscriptionRows(save, tx).
			Where("id = ? AND owner_user_id = ? AND status = ?", *row.RenewalSubscriptionID, row.OwnerUserID, subscriptionDelivered).
			Updates(map[string]any{
				"service_expires_at": row.StartsAt,
				"update_user":        0,
				"update_time":        cancelNow,
			}).Error
	})
	if err == nil {
		row.CancelState = cancelCancelled
		row.CancelledAt = cancelNow.Unix()
		row.FailureCode = "buyer_cancelled"
		row.TrafficState = trafficElapsed
		row.CancelNextAttempt = nil
		row.LeaseToken = 0
		s.clearCancelFailure(row.ID)
		if row.VPNAccountID != nil && row.RenewalSubscriptionID != nil {
			s.invalidateSubLink(save, row.TenantID, row.PanelKey, *row.VPNAccountID, *row.RenewalSubscriptionID)
		}
	}
	return err
}

// GetBuyerFulfillmentActions 在单次只读事务中批量计算买家履约记录的变更类型与可取消状态。
func (f *fulfillmentBackend) GetBuyerFulfillmentActions(ctx context.Context, req *fv1.GetBuyerFulfillmentActionsRequest) (*fv1.GetBuyerFulfillmentActionsResponse, error) {
	if err := f.checkAvailable(); err != nil {
		return nil, err
	}
	fids := req.GetFulfillmentIds()
	if len(fids) == 0 {
		return &fv1.GetBuyerFulfillmentActionsResponse{}, nil
	}
	buyer := snowflake.ID(fulfillment.ParseID(req.GetBuyerId()))
	now := time.Now().UTC()
	var rows []subscription
	var pendingDownCount int64
	var pendingRenewals []subscription

	err := f.vpn.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := subscriptionRows(ctx, tx).
			Where("source = ? AND create_user = 0 AND owner_user_id = ? AND request_id IN ?",
				subscriptionCommerce, buyer, fids).
			Find(&rows).Error; err != nil {
			return err
		}
		if err := subscriptionRows(ctx, tx).
			Where("owner_user_id = ? AND change_type = ? AND cancel_state = 0 AND status = ? AND expires_at > ?",
				buyer, "downgrade", subscriptionQueued, now.Unix()).
			Count(&pendingDownCount).Error; err != nil {
			return err
		}
		return subscriptionRows(ctx, tx).
			Where("owner_user_id = ? AND renewal_subscription_id IS NOT NULL AND status = ? AND cancel_state = 0 AND traffic_state = ? AND starts_at > ?",
				buyer, subscriptionDelivered, trafficPending, now.Unix()).
			Order("starts_at DESC, id DESC").
			Find(&pendingRenewals).Error
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, status.Error(codes.Unavailable, "VPN 履约动作暂不可查询")
	}

	byFID := make(map[string]subscription, len(rows))
	for _, r := range rows {
		byFID[r.RequestID] = r
	}
	latestByRoot := make(map[snowflake.ID]snowflake.ID)
	for _, r := range pendingRenewals {
		if r.RenewalSubscriptionID != nil {
			if _, exists := latestByRoot[*r.RenewalSubscriptionID]; !exists {
				latestByRoot[*r.RenewalSubscriptionID] = r.ID
			}
		}
	}

	out := &fv1.GetBuyerFulfillmentActionsResponse{
		Actions: make([]*fv1.BuyerFulfillmentAction, 0, len(rows)),
	}
	for _, fid := range fids {
		row, ok := byFID[fid]
		if !ok {
			continue
		}
		changeType := row.ChangeType
		if changeType == "" {
			if row.RenewalSubscriptionID != nil {
				changeType = "renew"
			} else {
				changeType = "activate"
			}
		}
		act := &fv1.BuyerFulfillmentAction{
			FulfillmentId: fid,
			ChangeType:    changeType,
			CancelAction:  cancelActionForRow(row),
			StartsAt:      max(0, row.StartsAt),
			ExpiresAt:     max(0, row.ExpiresAt),
			CancelState:   cancelStateName(row.CancelState),
		}
		switch {
		case row.CancelState == cancelCancelled:
			act.CancelBlockedReason = "already_cancelled"
		case row.CancelState == cancelCancelling:
			act.CancelBlockedReason = "cancelling"
		case changeType == "downgrade":
			if row.Status == subscriptionQueued && row.StartsAt > now.Unix() {
				act.Cancelable = true
			} else {
				act.CancelBlockedReason = "cancel_too_late"
			}
		case row.RenewalSubscriptionID != nil:
			if row.Status == subscriptionDelivered && row.TrafficState == trafficPending && row.StartsAt > now.Unix() {
				switch {
				case pendingDownCount > 0:
					act.CancelBlockedReason = "cancel_downgrade_first"
				case latestByRoot[*row.RenewalSubscriptionID] != row.ID:
					act.CancelBlockedReason = "must_cancel_latest_renewal_first"
				default:
					act.Cancelable = true
				}
			} else {
				act.CancelBlockedReason = "cancel_too_late"
			}
		default:
			act.CancelBlockedReason = "cancel_too_late"
		}
		out.Actions = append(out.Actions, act)
	}
	return out, nil
}

// CancelMyPendingDowngrade 取消当前用户本人待生效的降级预约订阅。
func (s *Server) CancelMyPendingDowngrade(ctx context.Context, req *v1.CancelMyDowngradeRequest) (*v1.SubscriptionView, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "订阅 ID 无效")
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionSubscriptionView})
	if err != nil {
		return nil, err
	}
	if !s.subscriptionsEnabled {
		return nil, status.Error(codes.Unavailable, "VPN 订阅未启用")
	}
	owner := snowflake.ID(policy.GetUserId())
	now := time.Now().UTC()
	var row subscription
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, owner); err != nil {
			return err
		}
		if err := subscriptionRows(ctx, tx).
			Where("id = ? AND owner_user_id = ? AND renewal_subscription_id IS NULL", req.GetId(), owner).
			Take(&row).Error; err != nil {
			return err
		}
		if row.ChangeType != "downgrade" {
			return status.Error(codes.FailedPrecondition, "仅待生效的降级预约支持取消")
		}
		if row.Source == subscriptionCommerce || row.OrderID > 0 {
			return status.Error(codes.FailedPrecondition, "商城订单对应的降级预约请通过商城订单取消并退款")
		}
		if row.CancelState == cancelCancelled {
			if row.CancelReason == cancelReasonAdminAccountDeleted {
				return status.Error(codes.FailedPrecondition, "关联账户已被管理员删除，无法取消该降级预约")
			}
			return nil
		}
		if row.Status != subscriptionQueued || row.StartsAt <= now.Unix() {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.CommerceVPNCancelTooLate, xerr.MapErrMsg(xerr.CommerceVPNCancelTooLate)))
		}
		res := subscriptionRows(ctx, tx).Where("id = ? AND status = ? AND cancel_state = ?", row.ID, subscriptionQueued, cancelNone).
			Updates(map[string]any{
				"cancel_state":  cancelCancelled,
				"cancelled_at":  now.Unix(),
				"cancel_reason": "buyer_cancelled",
				"status":        subscriptionRejected,
				"failure_code":  "buyer_cancelled",
				"next_attempt":  nil,
				"holds_slot":    subscriptionSlotFree,
				"lease_token":   0,
				"update_user":   owner,
				"update_time":   now,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return gorm.ErrRecordNotFound
		}
		row.CancelState = cancelCancelled
		row.CancelledAt = now.Unix()
		row.CancelReason = "buyer_cancelled"
		row.Status = subscriptionRejected
		row.FailureCode = "buyer_cancelled"
		row.NextAttempt = nil
		row.HoldsSlot = subscriptionSlotFree
		return nil
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "订阅不存在")
	}
	if err != nil {
		return nil, planDBError(err)
	}
	if row.VPNAccountID != nil {
		s.invalidateSubLink(ctx, row.TenantID, row.PanelKey, *row.VPNAccountID, row.ID)
	}
	return row.view(now), nil
}

func (s *Server) processPendingCancellations(ctx context.Context) (bool, error) {
	if s.isPostgres() {
		return s.processPendingCancellationsPG(ctx)
	}
	return s.processPendingCancellationsCAS(ctx)
}

func (s *Server) processPendingCancellationsPG(ctx context.Context) (bool, error) {
	var worked bool
	var errMu sync.Mutex
	var firstErr error
	claimedSeen := make(map[snowflake.ID]struct{})
	var claimedIDs []snowflake.ID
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
		claimed, ok, err := s.claimNextCancellationPG(ctx, token, now, claimedIDs)
		if err != nil {
			<-sem
			if !errors.Is(ctx.Err(), context.Canceled) {
				logVPNWorkerError(ctx, "VPN 取消补偿任务认领失败", 0, "", "", "claim_cancellation", vpnWorkerErrorCategory(err))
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
		if _, seen := claimedSeen[claimed.ID]; seen {
			releaseCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			_ = subscriptionRows(tenant.WithTenant(releaseCtx, claimed.TenantID), s.db).
				Where("id = ? AND lease_token = ? AND cancel_state = ?", claimed.ID, token, cancelCancelling).
				Updates(map[string]any{"lease_token": 0, "update_time": time.Now().UTC(), "update_user": 0}).Error
			stop()
			<-sem
			break
		}
		claimedSeen[claimed.ID] = struct{}{}
		claimedIDs = append(claimedIDs, claimed.ID)
		worked = true
		item := claimed
		leaseToken := token
		wg.Add(1)
		go runPGWorkerTask(ctx, sem, &wg, &errMu, &firstErr, item, "process_cancellation", func() error {
			return s.processClaimedCancellation(tenant.WithTenant(ctx, item.TenantID), item.ID, leaseToken)
		})
	}
	wg.Wait()
	return worked, firstErr
}

func (s *Server) claimNextCancellationPG(ctx context.Context, token snowflake.ID, now time.Time, excludeIDs []snowflake.ID) (subscription, bool, error) {
	claimCtx := database.WithSkipTracing(database.WithSensitiveSQL(ctx))
	staleBefore := now.Add(-subscriptionLease)
	var rows []subscription
	var err error
	if len(excludeIDs) > 0 {
		err = s.pollDB().WithContext(claimCtx).Raw(`
WITH candidate AS (
	SELECT id, tenant_id
	FROM blade_vpn_subscription
	WHERE is_deleted = 0
	  AND tenant_id <> ''
	  AND cancel_state = ?
	  AND (lease_token = 0 OR update_time <= ?)
	  AND (cancel_next_attempt IS NULL OR cancel_next_attempt <= ?)
	  AND id NOT IN ?
	ORDER BY id
	FOR UPDATE SKIP LOCKED
	LIMIT 1
)
UPDATE blade_vpn_subscription AS s
SET lease_token = ?, update_time = ?, update_user = 0
FROM candidate
WHERE s.id = candidate.id
  AND s.tenant_id = candidate.tenant_id
  AND s.tenant_id COLLATE "C" = candidate.tenant_id
  AND s.is_deleted = 0
RETURNING s.id, s.tenant_id, s.lease_token`,
			cancelCancelling, staleBefore, now, excludeIDs,
			token, now,
		).Scan(&rows).Error
	} else {
		err = s.pollDB().WithContext(claimCtx).Raw(`
WITH candidate AS (
	SELECT id, tenant_id
	FROM blade_vpn_subscription
	WHERE is_deleted = 0
	  AND tenant_id <> ''
	  AND cancel_state = ?
	  AND (lease_token = 0 OR update_time <= ?)
	  AND (cancel_next_attempt IS NULL OR cancel_next_attempt <= ?)
	ORDER BY id
	FOR UPDATE SKIP LOCKED
	LIMIT 1
)
UPDATE blade_vpn_subscription AS s
SET lease_token = ?, update_time = ?, update_user = 0
FROM candidate
WHERE s.id = candidate.id
  AND s.tenant_id = candidate.tenant_id
  AND s.tenant_id COLLATE "C" = candidate.tenant_id
  AND s.is_deleted = 0
RETURNING s.id, s.tenant_id, s.lease_token`,
			cancelCancelling, staleBefore, now,
			token, now,
		).Scan(&rows).Error
	}
	if err != nil {
		return subscription{}, false, err
	}
	if len(rows) == 0 {
		return subscription{}, false, nil
	}
	return rows[0], true, nil
}

func (s *Server) processPendingCancellationsCAS(ctx context.Context) (bool, error) {
	var due []subscription
	if err := s.pollDB().WithContext(database.WithSkipTracing(ctx)).Table("blade_vpn_subscription").
		Select("id", "tenant_id").
		Where("is_deleted = 0 AND cancel_state = ? AND (cancel_next_attempt IS NULL OR cancel_next_attempt <= ?)", cancelCancelling, time.Now().UTC()).
		Order("id").Limit(subscriptionBatchLimit).Scan(&due).Error; err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) {
			logVPNWorkerError(ctx, "VPN 取消补偿任务扫描失败", 0, "", "", "scan_cancellations", vpnWorkerErrorCategory(err))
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
		tctx := tenant.WithTenant(ctx, row.TenantID)
		now := time.Now().UTC()
		token := snowflake.NextID()
		staleBefore := now.Add(-subscriptionLease)
		claimed := subscriptionRows(tctx, s.db).
			Where("id = ? AND cancel_state = ? AND (lease_token = 0 OR update_time <= ?) AND (cancel_next_attempt IS NULL OR cancel_next_attempt <= ?)", row.ID, cancelCancelling, staleBefore, now).
			Updates(map[string]any{"lease_token": token, "update_time": now, "update_user": 0})
		if claimed.Error != nil {
			logVPNWorkerError(tctx, "VPN 取消补偿任务认领失败", row.ID, row.TenantID, "", "claim_cancellation", vpnWorkerErrorCategory(claimed.Error))
			if firstErr == nil {
				firstErr = claimed.Error
			}
			continue
		}
		if claimed.RowsAffected != 1 {
			continue
		}
		worked = true
		if itemErr := s.processClaimedCancellation(tctx, row.ID, token); itemErr != nil && firstErr == nil {
			firstErr = itemErr
		}
	}
	return worked, firstErr
}

func (s *Server) processClaimedCancellation(ctx context.Context, id, token snowflake.ID) error {
	ctx, cancel := context.WithTimeout(ctx, subscriptionWorkTimeout)
	defer cancel()
	var row subscription
	var cancelSucceeded bool
	var failureBackoff time.Duration
	defer func() {
		if cancelSucceeded {
			return
		}
		if failureBackoff <= 0 {
			failureBackoff = s.recordCancelFailure(id)
		}
		releaseNow := time.Now().UTC()
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		_ = subscriptionRows(save, s.db).
			Where("id = ? AND lease_token = ? AND cancel_state = ?", id, token, cancelCancelling).
			Updates(map[string]any{
				"lease_token":         0,
				"cancel_next_attempt": releaseNow.Add(failureBackoff),
				"update_time":         releaseNow,
				"update_user":         0,
			}).Error
	}()
	if err := subscriptionRows(ctx, s.db).Where("id = ? AND lease_token = ? AND cancel_state = ?", id, token, cancelCancelling).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			cancelSucceeded = true
			return nil
		}
		failureBackoff = s.recordCancelFailure(id)
		logVPNWorkerError(ctx, "VPN 取消补偿任务加载失败", id, tenant.FromTenant(ctx), "", "load_cancellation", vpnWorkerErrorCategory(err))
		return err
	}
	releaseSlots, err := s.acquireWorkerSlots(ctx, row.TenantID, row.OwnerUserID, row.PanelKey)
	if err != nil {
		failureBackoff = s.recordCancelFailure(id)
		logVPNWorkerError(ctx, "VPN 取消补偿任务处理异常", row.ID, row.TenantID, row.PanelKey, "acquire_worker_slots", vpnWorkerErrorCategory(err))
		return err
	}
	defer releaseSlots()
	if err := s.reconcileCancellingRenewal(ctx, &row); err != nil {
		failureBackoff = s.recordCancelFailure(row.ID)
		logVPNWorkerError(ctx, "VPN 取消补偿任务处理异常", row.ID, row.TenantID, row.PanelKey, "reconcile_cancellation", vpnWorkerErrorCategory(err))
		return err
	}
	cancelSucceeded = true
	return nil
}
