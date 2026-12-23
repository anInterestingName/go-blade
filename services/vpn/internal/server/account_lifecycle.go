package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/i18n"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/marzban"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

const (
	revokeLinkRateLimitRate   = 3
	revokeLinkRateLimitWindow = 24 * time.Hour
	revokeLinkKeyPrefix       = "blade:vpn:link_revoke:"

	cancelReasonAdminAccountDeleted = "admin_account_deleted"
	lifecycleDeleteAction           = "delete"
	lifecycleResetUsageAction       = "reset_usage"
)

var vpnLifecycleLogger = logger.Component("vpn.account.lifecycle")

func lifecycleOperationRows(ctx context.Context, db *gorm.DB, account accountBinding) *gorm.DB {
	allCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	return exactVPNTenant(db.WithContext(allCtx).Model(&accountOperation{}), "tenant_id", account.TenantID).
		Where("account_id = ? AND owner_user_id = ? AND is_deleted = 0", account.ID, account.OwnerUserID).
		Where("action IN ? AND status IN ?", []string{lifecycleDeleteAction, lifecycleResetUsageAction, inboundReviewAction}, []int16{operationDispatching, operationUnverified})
}

func hasLifecycleOperation(ctx context.Context, db *gorm.DB, account accountBinding) (bool, error) {
	var count int64
	err := lifecycleOperationRows(ctx, db, account).Count(&count).Error
	return count > 0, err
}

// replaceStaleLifecycleOperation 在持有人锁内允许同类管理请求恢复待确认或过期的操作。
func replaceStaleLifecycleOperation(ctx context.Context, db *gorm.DB, account accountBinding, action string, now time.Time) (bool, error) {
	res := lifecycleOperationRows(ctx, db, account).
		Where("action = ? AND (status = ? OR update_time <= ?)", action, operationUnverified, now.Add(-reconcileAfter)).
		Updates(map[string]any{"status": operationRejected, "reason": "superseded", "update_time": now})
	return res.RowsAffected == 1, res.Error
}

func reserveLifecycleOperation(ctx context.Context, db *gorm.DB, account accountBinding, action string, actor snowflake.ID, now time.Time) (snowflake.ID, error) {
	id := snowflake.NextID()
	op := accountOperation{
		ID: id, RequestID: "lifecycle-" + id.String(), Action: action, AccountID: account.ID,
		PanelKey: account.PanelKey, Username: account.Username, RemoteCreatedAt: account.RemoteCreatedAt,
		OwnerUserID: account.OwnerUserID, OwnerDeptID: account.OwnerDeptID, TenantID: account.TenantID,
		CreateUser: actor, UpdateUser: actor, CreateTime: now, UpdateTime: now, Status: operationDispatching,
	}
	return id, db.WithContext(ctx).Create(&op).Error
}

func settleLifecycleOperation(ctx context.Context, db *gorm.DB, account accountBinding, id snowflake.ID, next int16, reason string) error {
	result := lifecycleOperationRows(ctx, db, account).Where("id = ? AND status = ?", id, operationDispatching).
		Updates(map[string]any{"status": next, "reason": reason, "update_time": time.Now().UTC()})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return status.Error(codes.FailedPrecondition, "账户操作已由其他请求接管")
	}
	return nil
}

func (s *Server) markLifecycleUncertain(ctx context.Context, account accountBinding, id snowflake.ID, next int16) {
	save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := settleLifecycleOperation(save, s.db, account, id, next, "panel_mutation_failed"); err != nil {
		vpnLifecycleLogger.Warn(save, "VPN 账户操作待人工核对",
			logger.Event("vpn.account.lifecycle_pending"), logger.Int64("account_id", account.ID.Int64()),
			logger.Int64("operation_id", id.Int64()))
	}
}

var linkRevokeRateLimitScript = zeroredis.NewScript(`
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
if current >= tonumber(ARGV[1]) then
    return 0
end
current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
else
    local ttl = redis.call("PTTL", KEYS[1])
    if ttl < 0 then
        redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
    end
end
if current > tonumber(ARGV[1]) then
    redis.call("DECR", KEYS[1])
    return 0
end
return 1
`)

var linkRevokeRefundScript = zeroredis.NewScript(`
local raw = redis.call("GET", KEYS[1])
if not raw then
    return 0
end
local cur = tonumber(raw)
if not cur or cur <= 0 then
    return 0
end
local nextVal = redis.call("DECR", KEYS[1])
if nextVal < 0 then
    local ttl = redis.call("PTTL", KEYS[1])
    redis.call("SET", KEYS[1], 0)
    if ttl and ttl > 0 then
        redis.call("PEXPIRE", KEYS[1], ttl)
    end
    return 0
end
return nextVal
`)

type accountLifecycleWriter interface {
	RevokeSubscription(ctx context.Context, username, createdAt string) (marzban.AccountSnapshot, error)
	DeleteAccount(ctx context.Context, username, createdAt string) error
}

type accountDeleteOutcomeWriter interface {
	DeleteAccountOutcome(ctx context.Context, username, createdAt string) (string, error)
}

type selfLinkMemoryLimiter struct {
	mu      sync.Mutex
	records map[string][]time.Time
	now     func() time.Time
}

func newSelfLinkMemoryLimiter() *selfLinkMemoryLimiter {
	return &selfLinkMemoryLimiter{
		records: make(map[string][]time.Time),
		now:     time.Now,
	}
}

func (l *selfLinkMemoryLimiter) allow(subject string) (bool, time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	cutoff := now.Add(-revokeLinkRateLimitWindow)
	existing := l.records[subject]
	kept := existing[:0]
	for _, ts := range existing {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= revokeLinkRateLimitRate {
		if len(kept) == 0 {
			delete(l.records, subject)
		} else {
			l.records[subject] = kept
		}
		return false, time.Time{}
	}
	kept = append(kept, now)
	l.records[subject] = kept
	return true, now
}

func (l *selfLinkMemoryLimiter) refund(subject string, token time.Time) {
	if token.IsZero() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	existing := l.records[subject]
	for i := len(existing) - 1; i >= 0; i-- {
		if existing[i].Equal(token) {
			existing = slices.Delete(existing, i, i+1)
			break
		}
	}
	if len(existing) == 0 {
		delete(l.records, subject)
	} else {
		l.records[subject] = existing
	}
}

func (s *Server) getRevokeLinkLimiter() *selfLinkMemoryLimiter {
	s.revokeLinkLimitOnce.Do(func() {
		s.revokeLinkLimiter = newSelfLinkMemoryLimiter()
	})
	return s.revokeLinkLimiter
}

func (s *Server) allowSelfLinkRevoke(ctx context.Context, tid string, userID snowflake.ID) (bool, func(), error) {
	subject := fmt.Sprintf("%s:%d", tid, userID.Int64())
	if s.redis != nil {
		key := revokeLinkKeyPrefix + subject
		res, err := s.redis.ScriptRunCtx(
			ctx,
			linkRevokeRateLimitScript,
			[]string{key},
			strconv.Itoa(revokeLinkRateLimitRate),
			strconv.FormatInt(revokeLinkRateLimitWindow.Milliseconds(), 10),
		)
		if err == nil {
			if val, ok := res.(int64); ok && val == 1 {
				refund := func() {
					rCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
					defer cancel()
					if _, rErr := s.redis.ScriptRunCtx(rCtx, linkRevokeRefundScript, []string{key}); rErr != nil {
						vpnLifecycleLogger.Warn(rCtx, "自助重置订阅链接退还 Redis 限流额度失败",
							logger.Event("vpn.subscription.revoke_link_redis_refund_failed"),
							logger.String(logger.FieldTenantID, tid),
							logger.Int64("user_id", userID.Int64()),
							logger.Err(rErr),
						)
					}
				}
				return true, refund, nil
			}
			return false, func() {}, nil
		}
		vpnLifecycleLogger.Warn(ctx, "自助重置订阅链接 Redis 限流脚本执行失败，回退进程内限流器",
			logger.Event("vpn.subscription.revoke_link_redis_fallback"),
			logger.String(logger.FieldTenantID, tid),
			logger.Int64("user_id", userID.Int64()),
			logger.Err(err),
		)
	}
	limiter := s.getRevokeLinkLimiter()
	allowed, token := limiter.allow(subject)
	if !allowed {
		return false, func() {}, nil
	}
	return true, func() { limiter.refund(subject, token) }, nil
}

func (s *Server) lifecyclePanel(ctx context.Context, panelKey string) (Panel, accountLifecycleWriter, error) {
	_, panel, lw, err := s.lifecyclePanelWithID(ctx, panelKey)
	return panel, lw, err
}

func (s *Server) lifecyclePanelWithID(ctx context.Context, panelKey string) (int64, Panel, accountLifecycleWriter, error) {
	panelID, panel, writer, err := s.operationPanelWithID(ctx, panelKey)
	if err != nil {
		return 0, nil, nil, err
	}
	if lw, ok := writer.(accountLifecycleWriter); ok && lw != nil {
		return panelID, panel, lw, nil
	}
	if lw, ok := panel.(accountLifecycleWriter); ok && lw != nil {
		return panelID, panel, lw, nil
	}
	return 0, nil, nil, status.Error(codes.Unavailable, "VPN 面板生命周期操作未启用")
}

func mapRevokePanelError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, marzban.ErrNotFound):
		return status.Error(codes.NotFound, i18n.Text(ctx, "面板账户不存在", "Panel account not found"))
	case errors.Is(err, marzban.ErrUnavailable):
		return status.Error(codes.Unavailable, i18n.Text(ctx, "吊销订阅暂不可用", "Subscription revocation is temporarily unavailable"))
	case errors.Is(err, marzban.ErrRemoteIdentityMismatch):
		return status.Error(codes.FailedPrecondition, i18n.Text(ctx, "远端账户身份不一致，已中止吊销订阅", "Remote account identity mismatch, subscription revocation aborted"))
	case errors.Is(err, marzban.ErrUnsafeChange):
		return status.Error(codes.FailedPrecondition, i18n.Text(ctx, "远端账户存在冲突变更或状态不安全，已中止吊销订阅", "Remote account state is unsafe, subscription revocation aborted"))
	case errors.Is(err, marzban.ErrWriteRejected):
		return status.Error(codes.FailedPrecondition, i18n.Text(ctx, "面板拒绝吊销订阅", "Panel rejected subscription revocation"))
	default:
		return status.Error(codes.Unavailable, i18n.Text(ctx, "吊销订阅暂不可用", "Subscription revocation is temporarily unavailable"))
	}
}

type accountUsageResetter interface {
	ResetAccountUsage(ctx context.Context, username, createdAt string) (marzban.AccountSnapshot, error)
}

func (s *Server) detectAccountInFlightBlock(ctx context.Context, tx *gorm.DB, account accountBinding, now time.Time, retry bool) (string, string, error) {
	if tx == nil || account.ID == 0 {
		return "", "", nil
	}
	tid := account.TenantID
	if tid == "" {
		tid = tenant.FromTenant(ctx)
		account.TenantID = tid
	}
	allCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	allCtx = tenant.WithTenant(allCtx, tid)

	var opCount int64
	if err := exactVPNTenant(tx.WithContext(allCtx).Model(&accountOperation{}), "tenant_id", tid).
		Where("account_id = ? AND status IN (1, 2, 3) AND is_deleted = 0", account.ID).
		Count(&opCount).Error; err != nil {
		return "", "", err
	}
	if opCount > 0 {
		var immediate accountOperation
		err := lifecycleOperationRows(allCtx, tx, account).Select("action", "status", "update_time").Take(&immediate).Error
		if err == nil {
			if immediate.Status == operationUnverified || !immediate.UpdateTime.After(now.Add(-reconcileAfter)) {
				return "retry_" + immediate.Action, i18n.Text(ctx, "请先重试未确认的账户操作", "Retry the unconfirmed account operation first."), nil
			}
			return "lifecycle_pending", i18n.Text(ctx, "正在等待面板操作完成", "Waiting for the panel operation to finish."), nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return "", "", err
		}
		return "operation_pending", i18n.Text(ctx, "该账户存在未完结的管理操作，暂不可执行当前操作", "This account has pending management operations."), nil
	}

	if !s.subscriptionsEnabled {
		return "", "", nil
	}
	nowUnix := now.Unix()
	minStatus := int16(subscriptionQueued)
	if retry {
		// 重试期间仍阻止已开始的面板写入，排队中的任务继续等待本次操作完成。
		minStatus = subscriptionSending
	}
	var commercePendingCount int64
	if err := subscriptionRows(allCtx, tx).
		Where("source = ? AND (vpn_account_id = ? OR owner_user_id = ?) AND status BETWEEN ? AND ? AND cancel_state = 0 AND NOT (change_type = ? AND status = ? AND starts_at > ?)",
			subscriptionCommerce, account.ID, account.OwnerUserID, minStatus, subscriptionConfirming, "downgrade", subscriptionQueued, nowUnix).
		Count(&commercePendingCount).Error; err != nil {
		return "", "", err
	}
	if commercePendingCount > 0 {
		return "commerce_pending", i18n.Text(ctx, "该账户存在待履约或处理中的商城订单，暂不可执行当前操作", "This account has pending commerce fulfillment orders."), nil
	}

	var pendingSubCount int64
	if err := subscriptionRows(allCtx, tx).
		Where("vpn_account_id = ? AND ((status BETWEEN ? AND ? AND cancel_state = 0 AND NOT (change_type = ? AND status = ? AND starts_at > ?)) OR (? AND renewal_subscription_id IS NOT NULL AND status = ? AND cancel_state = 0 AND traffic_state = ? AND starts_at <= ? AND expires_at > ?) OR traffic_state = ? OR cancel_state = ? OR reset_state = ?)",
			account.ID, minStatus, subscriptionConfirming, "downgrade", subscriptionQueued, nowUnix,
			!retry, subscriptionDelivered, trafficPending, nowUnix, nowUnix,
			trafficPrepared, cancelCancelling, resetPending).
		Count(&pendingSubCount).Error; err != nil {
		return "", "", err
	}
	if pendingSubCount > 0 {
		return "subscription_pending", i18n.Text(ctx, "该账户存在在途订阅变更或流量切换任务，暂不可执行当前操作", "This account has in-flight subscription tasks."), nil
	}
	return "", "", nil
}

func (s *Server) activeAccountRootSubscription(ctx context.Context, tx *gorm.DB, accountID snowflake.ID, now time.Time) (subscription, bool, error) {
	if !s.subscriptionsEnabled || tx == nil || accountID == 0 {
		return subscription{}, false, nil
	}
	nowUnix := now.Unix()
	var root subscription
	err := subscriptionRows(ctx, tx).
		Where("vpn_account_id = ? AND renewal_subscription_id IS NULL AND status = ? AND cancel_state = 0 AND superseded_by_id IS NULL AND (service_expires_at > ? OR expires_at > ?)",
			accountID, subscriptionDelivered, nowUnix, nowUnix).
		Order("holds_slot DESC, starts_at DESC, id DESC").
		Take(&root).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return subscription{}, false, nil
	}
	if err != nil {
		return subscription{}, false, err
	}
	return root, true, nil
}

func (s *Server) activeAccountTrafficCycle(ctx context.Context, tx *gorm.DB, root subscription) (subscription, error) {
	if root.ID == 0 || root.ServiceExpiresAt == 0 || root.VPNAccountID == nil {
		return root, nil
	}
	var cycles []subscription
	if err := subscriptionRows(ctx, tx).
		Where("renewal_subscription_id = ? AND status = ? AND cancel_state = 0 AND traffic_state = ?",
			root.ID, subscriptionDelivered, trafficApplied).
		Order("starts_at DESC, id DESC").
		Find(&cycles).Error; err != nil {
		return subscription{}, err
	}
	for _, cycle := range cycles {
		if cycle.VPNAccountID != nil && *cycle.VPNAccountID == *root.VPNAccountID && cycle.OwnerUserID == root.OwnerUserID {
			return cycle, nil
		}
	}
	return root, nil
}

type accountSubscriptionStats struct {
	root                    subscription
	hasRoot                 bool
	activeSubCount          int64
	pendingRenewalCount     int64
	scheduledDowngradeCount int64
}

func (s *Server) loadAccountSubscriptionStats(ctx context.Context, db *gorm.DB, account accountBinding, now time.Time) (accountSubscriptionStats, error) {
	var stats accountSubscriptionStats
	if !s.subscriptionsEnabled || db == nil || account.ID == 0 {
		return stats, nil
	}
	tid := account.TenantID
	if tid == "" {
		tid = tenant.FromTenant(ctx)
	}
	allCtx := tenant.WithTenant(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), tid)
	nowUnix := now.Unix()

	if err := subscriptionRows(allCtx, db).
		Where("vpn_account_id = ? AND renewal_subscription_id IS NULL AND status = ? AND cancel_state = 0 AND superseded_by_id IS NULL AND (service_expires_at > ? OR expires_at > ?)",
			account.ID, subscriptionDelivered, nowUnix, nowUnix).
		Count(&stats.activeSubCount).Error; err != nil {
		return stats, err
	}
	var err error
	stats.root, stats.hasRoot, err = s.activeAccountRootSubscription(allCtx, db, account.ID, now)
	if err != nil {
		return stats, err
	}
	if err := subscriptionRows(allCtx, db).
		Where("vpn_account_id = ? AND renewal_subscription_id IS NOT NULL AND status = ? AND cancel_state = 0 AND superseded_by_id IS NULL AND starts_at > ?",
			account.ID, subscriptionDelivered, nowUnix).
		Count(&stats.pendingRenewalCount).Error; err != nil {
		return stats, err
	}
	if err := subscriptionRows(allCtx, db).
		Where("owner_user_id = ? AND change_type = ? AND status = ? AND cancel_state = 0 AND starts_at > ?",
			account.OwnerUserID, "downgrade", subscriptionQueued, nowUnix).
		Count(&stats.scheduledDowngradeCount).Error; err != nil {
		return stats, err
	}
	return stats, nil
}

func (s *Server) buildAccountLifecycleSummary(
	ctx context.Context,
	db *gorm.DB,
	account accountBinding,
	snapshot *marzban.AccountSnapshot,
	remoteState string,
	now time.Time,
) (*v1.AccountLifecycleSummary, error) {
	summary := &v1.AccountLifecycleSummary{}
	if db == nil || account.ID == 0 {
		return summary, nil
	}
	blockCode, _, err := s.detectAccountInFlightBlock(ctx, db, account, now, false)
	if err != nil {
		return nil, err
	}
	summary.HasInFlightBlock = blockCode != ""
	summary.InFlightBlockCode = blockCode

	if !s.subscriptionsEnabled {
		return summary, nil
	}

	stats, err := s.loadAccountSubscriptionStats(ctx, db, account, now)
	if err != nil {
		return nil, err
	}
	summary.ActiveSubscriptionCount = int32(stats.activeSubCount)
	summary.HasActiveSubscription = stats.activeSubCount > 0
	summary.PendingRenewalCount = int32(stats.pendingRenewalCount)
	summary.HasScheduledDowngrade = stats.scheduledDowngradeCount > 0

	if stats.hasRoot {
		tid := account.TenantID
		if tid == "" {
			tid = tenant.FromTenant(ctx)
		}
		allCtx := tenant.WithTenant(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), tid)
		summary.LocalServiceExpiresAt = stats.root.serviceExpiry()
		cycle, err := s.activeAccountTrafficCycle(allCtx, db, stats.root)
		if err != nil {
			return nil, err
		}
		summary.CurrentCycleExpiresAt = cycle.ExpiresAt
		if remoteState == "available" && snapshot != nil {
			if snapshot.ExpiresAt == nil || *snapshot.ExpiresAt != summary.LocalServiceExpiresAt {
				summary.ExpiryDrifted = true
			}
		}
	}
	return summary, nil
}

func mapResetUsagePanelError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, marzban.ErrNotFound):
		return status.Error(codes.NotFound, i18n.Text(ctx, "面板账户不存在", "Panel account not found"))
	case errors.Is(err, marzban.ErrUnavailable):
		return status.Error(codes.Unavailable, i18n.Text(ctx, "重置账户流量暂不可用", "Account traffic reset is temporarily unavailable"))
	case errors.Is(err, marzban.ErrUnsafeChange):
		return status.Error(codes.FailedPrecondition, i18n.Text(ctx, "远端账户存在冲突变更或状态不安全，已中止重置流量", "Remote account state is unsafe, usage reset aborted"))
	case errors.Is(err, marzban.ErrWriteRejected):
		return status.Error(codes.FailedPrecondition, i18n.Text(ctx, "面板拒绝重置流量", "Panel rejected usage reset"))
	default:
		return status.Error(codes.Unavailable, i18n.Text(ctx, "重置账户流量暂不可用", "Account traffic reset is temporarily unavailable"))
	}
}

// ResetAccountUsage 立即重置指定账户面板当期已用流量，并同步清零有效订阅活跃周期的用量基线。
func (s *Server) ResetAccountUsage(ctx context.Context, req *v1.ResetAccountUsageRequest) (*v1.AccountView, error) {
	if req.GetAccountId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "账户 ID 无效", "Invalid account ID"))
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionAccountQuota})
	if err != nil {
		return nil, err
	}
	if !s.writesEnabled && s.writer == nil && s.panels == nil {
		return nil, status.Error(codes.Unavailable, "VPN 账户操作未启用")
	}
	ctx = accountScope(ctx, policy)
	if gateErr := s.requireUserSetting(ctx, v1.AccountManualWriteEnabled, xerr.VPNAccountManualWriteDisabled); gateErr != nil {
		return nil, gateErr
	}
	row, err := s.lookupScopedAccount(ctx, req.GetAccountId())
	if err != nil {
		return nil, err
	}
	panelID, panel, writer, err := s.operationPanelWithID(ctx, row.PanelKey)
	if err != nil {
		return nil, err
	}
	var resetter accountUsageResetter
	if w, ok := writer.(accountUsageResetter); ok && w != nil {
		resetter = w
	} else if p, ok := panel.(accountUsageResetter); ok && p != nil {
		resetter = p
	}
	if resetter == nil {
		return nil, status.Error(codes.Unavailable, "VPN 面板流量重置未启用")
	}

	actor := snowflake.ID(policy.GetUserId())
	var operationID, cycleID snowflake.ID
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		if err := ownerAccounts(ctx, tx, row.OwnerUserID).Where("id = ?", row.ID).Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Error(codes.NotFound, i18n.Text(ctx, "账户不存在", "Account not found"))
			}
			return err
		}
		now := time.Now().UTC()
		retry, err := replaceStaleLifecycleOperation(ctx, tx, row, lifecycleResetUsageAction, now)
		if err != nil {
			return err
		}
		_, blockMsg, err := s.detectAccountInFlightBlock(ctx, tx, row, now, retry)
		if err != nil {
			return err
		}
		if blockMsg != "" {
			return status.Error(codes.FailedPrecondition, blockMsg)
		}
		allCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
		root, hasRoot, err := s.activeAccountRootSubscription(allCtx, tx, row.ID, now)
		if err != nil {
			return err
		}
		if hasRoot {
			cycle, err := s.activeAccountTrafficCycle(allCtx, tx, root)
			if err != nil {
				return err
			}
			cycleID = cycle.ID
		}
		operationID, err = reserveLifecycleOperation(ctx, tx, row, lifecycleResetUsageAction, actor, now)
		return err
	}); err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "重置流量前置校验暂不可用")
	}

	panelCtx, stopPanel := context.WithTimeout(ctx, maxDispatchTime)
	snapshot, err := resetter.ResetAccountUsage(panelCtx, row.Username, row.RemoteCreatedAt)
	stopPanel()
	if err != nil {
		next := operationUnverified
		if errors.Is(err, marzban.ErrNotFound) || errors.Is(err, marzban.ErrUnsafeChange) || errors.Is(err, marzban.ErrWriteRejected) {
			next = operationRejected
		}
		s.markLifecycleUncertain(ctx, row, operationID, next)
		return nil, mapResetUsagePanelError(ctx, err)
	}

	tid := row.TenantID
	if tid == "" {
		tid = tenant.FromTenant(ctx)
	}
	saveCtx := tenant.WithTenant(database.WithDataScope(context.WithoutCancel(ctx), database.DataScope{Type: database.DataScopeAll}), tid)
	saveCtx, cancel := context.WithTimeout(saveCtx, 3*time.Second)
	defer cancel()
	if err := s.db.WithContext(saveCtx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(saveCtx, tx, row.OwnerUserID); err != nil {
			return err
		}
		if err := settleLifecycleOperation(saveCtx, tx, row, operationID, operationConfigured, ""); err != nil || cycleID == 0 {
			return err
		}
		result := subscriptionRows(saveCtx, tx).Where("id = ? AND vpn_account_id = ? AND owner_user_id = ?", cycleID, row.ID, row.OwnerUserID).
			Updates(map[string]any{"usage_baseline": int64(0), "update_user": actor, "update_time": time.Now().UTC()})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return status.Error(codes.FailedPrecondition, "重置前的流量周期已不可用")
		}
		return nil
	}); err != nil {
		s.markLifecycleUncertain(ctx, row, operationID, operationUnverified)
		return nil, status.Error(codes.Unavailable, "同步订阅用量基线失败")
	}

	s.invalidateSubLinksForAccount(saveCtx, row.TenantID, row.PanelKey, row.ID)
	vpnLifecycleLogger.Info(ctx, "管理员重置 VPN 账户用量成功",
		logger.Event("vpn.account.usage_reset"),
		logger.String(logger.FieldTenantID, tid),
		logger.Int64("account_id", row.ID.Int64()),
		logger.Int64("actor_user_id", actor.Int64()),
		logger.String("panel_key", row.PanelKey),
	)

	viewNow := time.Now().UTC()
	view := accountView(row, snapshot, "available")
	view.PanelId = panelID
	if s.subscriptionsEnabled {
		if subs, subErr := s.accountSubscriptions(ctx, []accountBinding{row}); subErr == nil {
			if sub, ok := subs[row.ID]; ok {
				sub.attachToAccount(view, viewNow, snapshot.UsedBytes)
			}
		}
	}
	if summary, sumErr := s.buildAccountLifecycleSummary(ctx, s.db, row, &snapshot, "available", viewNow); sumErr == nil {
		view.Lifecycle = summary
	}
	return view, nil
}

// RevokeAccountSubscription 管理员吊销并轮换指定账户的 Marzban 订阅令牌（不受 manual_write_enabled 限制）。
func (s *Server) RevokeAccountSubscription(ctx context.Context, req *v1.RevokeAccountSubscriptionRequest) (*v1.AccountView, error) {
	if req.GetAccountId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "账户 ID 无效", "Invalid account ID"))
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionAccountState})
	if err != nil {
		return nil, err
	}
	ctx = accountScope(ctx, policy)
	row, err := s.lookupScopedAccount(ctx, req.GetAccountId())
	if err != nil {
		return nil, err
	}
	panelID, _, lw, err := s.lifecyclePanelWithID(ctx, row.PanelKey)
	if err != nil {
		return nil, err
	}
	snapshot, err := lw.RevokeSubscription(ctx, row.Username, row.RemoteCreatedAt)
	if err != nil {
		return nil, mapRevokePanelError(ctx, err)
	}
	s.invalidateSubLinksForAccount(ctx, row.TenantID, row.PanelKey, row.ID)
	now := time.Now().UTC()
	view := accountView(row, snapshot, "available")
	view.PanelId = panelID
	if s.subscriptionsEnabled {
		if subs, subErr := s.accountSubscriptions(ctx, []accountBinding{row}); subErr == nil {
			if sub, ok := subs[row.ID]; ok {
				sub.attachToAccount(view, now, snapshot.UsedBytes)
			}
		}
	}
	if summary, sumErr := s.buildAccountLifecycleSummary(ctx, s.db, row, &snapshot, "available", now); sumErr == nil {
		view.Lifecycle = summary
	}
	return view, nil
}

// RevokeMySubscriptionLink 用户自助重置当前有效账户的订阅链接（冻结拦截 + 24 小时最多 3 次限流）。
func (s *Server) RevokeMySubscriptionLink(ctx context.Context, _ *v1.RevokeMySubscriptionLinkRequest) (*v1.SubscriptionLink, error) {
	if _, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionSubscriptionView}); err != nil {
		return nil, err
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionSubscriptionLink})
	if err != nil {
		return nil, err
	}
	if !s.subscriptionsEnabled || s.db == nil {
		return nil, status.Error(codes.Unavailable, "VPN 订阅未启用")
	}
	if err := s.requireUserSetting(ctx, v1.SelfLinkEnabled, xerr.VPNSubscriptionLinkDisabled); err != nil {
		return nil, err
	}
	ownerUserID := snowflake.ID(policy.GetUserId())
	tid := tenant.FromTenant(ctx)
	var account accountBinding
	err = ownerAccounts(ctx, s.db, ownerUserID).Take(&account).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, status.Error(codes.NotFound, "订阅账户不存在")
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "订阅账户暂不可查询")
	}
	if account.isFrozen() {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountFrozen, xerr.MapErrMsg(xerr.VPNAccountFrozen)))
	}
	var subs []subscription
	if err := subscriptionRows(ctx, s.db).
		Where("owner_user_id = ? AND vpn_account_id = ? AND renewal_subscription_id IS NULL", ownerUserID, account.ID).
		Order("id DESC").
		Find(&subs).Error; err != nil {
		return nil, status.Error(codes.Unavailable, "VPN 订阅暂不可查询")
	}
	if len(subs) == 0 {
		return nil, status.Error(codes.NotFound, "订阅不存在")
	}
	now := time.Now().UTC()
	var activeSub subscription
	for _, sub := range subs {
		if sub.view(now).State == "active" {
			activeSub = sub
			break
		}
	}
	if activeSub.ID == 0 {
		return nil, status.Error(codes.FailedPrecondition, "订阅尚未生效或已到期")
	}
	_, lw, err := s.lifecyclePanel(ctx, account.PanelKey)
	if err != nil {
		return nil, err
	}
	allowed, refund, err := s.allowSelfLinkRevoke(ctx, tid, ownerUserID)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "重置订阅链接校验暂不可用")
	}
	if !allowed {
		return nil, xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNLinkRevokeRateLimited, xerr.MapErrMsg(xerr.VPNLinkRevokeRateLimited)))
	}
	if _, err := lw.RevokeSubscription(ctx, account.Username, account.RemoteCreatedAt); err != nil {
		refund()
		return nil, mapRevokePanelError(ctx, err)
	}
	s.invalidateSubLinksForAccount(ctx, account.TenantID, account.PanelKey, account.ID)
	link, err := s.cachedSubscriptionLink(ctx, tid, account, activeSub.ID)
	if err != nil {
		return nil, err
	}
	return &v1.SubscriptionLink{Url: link}, nil
}

// DeleteAccount 受控删除本地 VPN 账户并清理远端或幽灵绑定记录。
func (s *Server) DeleteAccount(ctx context.Context, req *v1.DeleteAccountRequest) (*v1.DeleteAccountResponse, error) {
	if req.GetAccountId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, i18n.Text(ctx, "账户 ID 无效", "Invalid account ID"))
	}
	policy, err := s.accountAccess(ctx, &systemv1.ResolveBusinessAccessRequest{Permission: v1.PermissionAccountDelete})
	if err != nil {
		return nil, err
	}
	ctx = accountScope(ctx, policy)
	row, err := s.lookupScopedAccount(ctx, req.GetAccountId())
	if err != nil {
		return nil, err
	}
	_, lw, err := s.lifecyclePanel(ctx, row.PanelKey)
	if err != nil {
		return nil, err
	}

	tid := tenant.FromTenant(ctx)
	actor := snowflake.ID(policy.GetUserId())
	var operationID snowflake.ID

	// Phase 1: 锁账号持有人，分级校验并发写任务硬阻断 (48602) 与生效权益强确认 (48604) + 预冻结。
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(ctx, tx, row.OwnerUserID); err != nil {
			return err
		}
		if err := ownerAccounts(ctx, tx, row.OwnerUserID).Where("id = ?", row.ID).Take(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Error(codes.NotFound, i18n.Text(ctx, "账户不存在", "Account not found"))
			}
			return err
		}
		now := time.Now().UTC()
		retry, err := replaceStaleLifecycleOperation(ctx, tx, row, lifecycleDeleteAction, now)
		if err != nil {
			return err
		}
		blockCode, blockMsg, err := s.detectAccountInFlightBlock(ctx, tx, row, now, retry)
		if err != nil {
			return err
		}
		if blockCode != "" {
			return xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountDeleteBlocked, blockMsg))
		}

		if s.subscriptionsEnabled {
			stats, err := s.loadAccountSubscriptionStats(ctx, tx, row, now)
			if err != nil {
				return err
			}
			if stats.activeSubCount+stats.pendingRenewalCount+stats.scheduledDowngradeCount > 0 && !req.GetForce() {
				return xerr.ToGrpcError(xerr.NewCodeError(xerr.VPNAccountDeleteConfirmationRequired, xerr.MapErrMsgCtx(ctx, xerr.VPNAccountDeleteConfirmationRequired)))
			}
		}
		operationID, err = reserveLifecycleOperation(ctx, tx, row, lifecycleDeleteAction, actor, now)
		if err != nil {
			return err
		}

		if !row.isFrozen() {
			updateCtx := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
			return exactVPNTenant(tx.WithContext(updateCtx).Model(&accountBinding{}), "tenant_id", tid).
				Where("id = ? AND is_deleted = 0", row.ID).
				Updates(map[string]any{
					"frozen":        int16(1),
					"freeze_reason": "admin_deleting",
					"update_user":   actor,
					"update_time":   now,
				}).Error
		}
		return nil
	})
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "删除前置校验暂不可用")
	}
	s.invalidateSubLinksForAccount(ctx, row.TenantID, row.PanelKey, row.ID)

	// Phase 2: 事务外执行远端 DELETE / 幽灵核验。
	var (
		remoteStatus string
		ghostCleaned bool
		remoteErr    error
	)
	panelCtx, stopPanel := context.WithTimeout(ctx, maxDispatchTime)
	if ow, ok := lw.(accountDeleteOutcomeWriter); ok {
		remoteStatus, remoteErr = ow.DeleteAccountOutcome(panelCtx, row.Username, row.RemoteCreatedAt)
	} else {
		remoteErr = lw.DeleteAccount(panelCtx, row.Username, row.RemoteCreatedAt)
		switch {
		case remoteErr == nil:
			remoteStatus = "deleted"
		case errors.Is(remoteErr, marzban.ErrNotFound):
			remoteStatus = "not_found"
			remoteErr = nil
		case errors.Is(remoteErr, marzban.ErrRemoteIdentityMismatch):
			remoteStatus = "identity_mismatch_skipped"
		}
	}
	stopPanel()
	switch remoteStatus {
	case "deleted":
		ghostCleaned = false
	case "not_found":
		ghostCleaned = true
	case "identity_mismatch_skipped":
		ghostCleaned = true
		vpnLifecycleLogger.Warn(ctx, "删除 VPN 账户时检测到远端账户创建时间不匹配，已跳过远端 DELETE 并清理本地幽灵绑定",
			logger.Event("vpn.account.delete_identity_mismatch_skipped"),
			logger.String(logger.FieldTenantID, tid),
			logger.Int64("account_id", row.ID.Int64()),
			logger.String("panel_key", row.PanelKey),
			logger.String("username", row.Username),
			logger.Err(remoteErr),
		)
	default:
		s.markLifecycleUncertain(ctx, row, operationID, operationUnverified)
		return nil, status.Error(codes.Unavailable, i18n.Text(ctx, "删除面板账户暂不可用", "Panel account deletion is temporarily unavailable"))
	}

	// Phase 3: 终止生效订阅、续费与未来预约降档，释放占位并逻辑删除本地账户。
	saveCtx, cancel := context.WithTimeout(database.WithDataScope(context.WithoutCancel(ctx), database.DataScope{Type: database.DataScopeAll}), 3*time.Second)
	defer cancel()
	saveCtx = tenant.WithTenant(saveCtx, tid)
	var terminatedCount int32
	err = s.db.WithContext(saveCtx).Transaction(func(tx *gorm.DB) error {
		if err := lockAccountOwner(saveCtx, tx, row.OwnerUserID); err != nil {
			return err
		}
		if err := settleLifecycleOperation(saveCtx, tx, row, operationID, operationConfigured, ""); err != nil {
			return err
		}
		nowPhase3 := time.Now().UTC()
		nowUnix := nowPhase3.Unix()
		if s.subscriptionsEnabled {
			resSubs := subscriptionRows(saveCtx, tx).
				Where("vpn_account_id = ? AND status = ? AND cancel_state = 0 AND superseded_by_id IS NULL AND (service_expires_at > ? OR expires_at > ?)",
					row.ID, subscriptionDelivered, nowUnix, nowUnix).
				Updates(map[string]any{
					"cancel_state":         cancelCancelled,
					"cancelled_at":         nowUnix,
					"cancel_reason":        cancelReasonAdminAccountDeleted,
					"holds_slot":           subscriptionSlotFree,
					"traffic_next_attempt": nil,
					"lease_token":          0,
					"update_user":          actor,
					"update_time":          nowPhase3,
				})
			if resSubs.Error != nil {
				return resSubs.Error
			}
			terminatedCount += int32(resSubs.RowsAffected)

			if err := subscriptionRows(saveCtx, tx).
				Where("vpn_account_id = ? AND status = ? AND traffic_next_attempt IS NOT NULL",
					row.ID, subscriptionDelivered).
				Updates(map[string]any{
					"traffic_next_attempt": nil,
					"lease_token":          0,
					"update_user":          actor,
					"update_time":          nowPhase3,
				}).Error; err != nil {
				return err
			}

			resDown := subscriptionRows(saveCtx, tx).
				Where("owner_user_id = ? AND change_type = ? AND status = ? AND cancel_state = 0",
					row.OwnerUserID, "downgrade", subscriptionQueued).
				Updates(map[string]any{
					"status":        subscriptionRejected,
					"failure_code":  cancelReasonAdminAccountDeleted,
					"cancel_state":  cancelCancelled,
					"cancelled_at":  nowUnix,
					"cancel_reason": cancelReasonAdminAccountDeleted,
					"holds_slot":    subscriptionSlotFree,
					"next_attempt":  nil,
					"lease_token":   0,
					"update_user":   actor,
					"update_time":   nowPhase3,
				})
			if resDown.Error != nil {
				return resDown.Error
			}
			terminatedCount += int32(resDown.RowsAffected)
		}
		if err := releaseExpiredSubscription(saveCtx, tx, row.OwnerUserID, nowPhase3); err != nil {
			return err
		}
		res := exactVPNTenant(tx.WithContext(saveCtx).Model(&accountBinding{}), "tenant_id", tid).
			Where("id = ? AND is_deleted = 0", row.ID).
			Updates(map[string]any{
				"is_deleted":  int16(1),
				"update_user": actor,
				"update_time": nowPhase3,
			})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return status.Error(codes.NotFound, i18n.Text(saveCtx, "账户不存在", "Account not found"))
		}
		return nil
	})
	if err != nil {
		s.markLifecycleUncertain(ctx, row, operationID, operationUnverified)
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "保存 VPN 账户删除状态失败")
	}
	s.invalidateSubLinksForAccount(saveCtx, row.TenantID, row.PanelKey, row.ID)
	vpnLifecycleLogger.Info(ctx, "管理员完成 VPN 账户删除与订阅收尾",
		logger.Event("vpn.account.deleted"),
		logger.String(logger.FieldTenantID, tid),
		logger.Int64("account_id", row.ID.Int64()),
		logger.Int64("actor_user_id", actor.Int64()),
		logger.String("panel_key", row.PanelKey),
		logger.Bool("force", req.GetForce()),
		logger.String("remote_status", remoteStatus),
		logger.Bool("ghost_cleaned", ghostCleaned),
		logger.Int64("terminated_subscriptions", int64(terminatedCount)),
	)

	return &v1.DeleteAccountResponse{
		AccountId:               row.ID.Int64(),
		Deleted:                 true,
		RemoteStatus:            remoteStatus,
		GhostCleaned:            ghostCleaned,
		TerminatedSubscriptions: terminatedCount,
	}, nil
}
