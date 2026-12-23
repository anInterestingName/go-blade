package server

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/logger"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/marzban"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

var vpnWorkerLogger = logger.Component("vpn.subscription_worker")

const (
	subscriptionPollInterval          = 2 * time.Second
	subscriptionReadbackWait          = 15 * time.Second
	subscriptionWorkTimeout           = 25 * time.Second
	subscriptionLease                 = 45 * time.Second
	subscriptionBatchLimit            = 20
	maxConcurrentPerPanel             = 4
	subscriptionPGDispatchConcurrency = maxConcurrentPerPanel * 2
)

type accountLockEntry struct {
	ch   chan struct{}
	refs int
}

func (s *Server) acquireAccountLock(ctx context.Context, tenantID string, ownerUserID snowflake.ID) (func(), error) {
	if s == nil || ownerUserID <= 0 {
		return func() {}, nil
	}
	key := tenantID + ":" + ownerUserID.String()
	s.workerLimitMu.Lock()
	if s.accountLocks == nil {
		s.accountLocks = make(map[string]*accountLockEntry)
	}
	entry, ok := s.accountLocks[key]
	if !ok {
		entry = &accountLockEntry{ch: make(chan struct{}, 1)}
		s.accountLocks[key] = entry
	}
	entry.refs++
	s.workerLimitMu.Unlock()

	releaseEntry := func() {
		s.workerLimitMu.Lock()
		entry.refs--
		if entry.refs <= 0 {
			delete(s.accountLocks, key)
		}
		s.workerLimitMu.Unlock()
	}

	select {
	case entry.ch <- struct{}{}:
		return func() {
			<-entry.ch
			releaseEntry()
		}, nil
	case <-ctx.Done():
		releaseEntry()
		return nil, ctx.Err()
	}
}

func (s *Server) acquirePanelSlot(ctx context.Context, panelKey string) (func(), error) {
	if s == nil {
		return func() {}, nil
	}
	if panelKey == "" {
		panelKey = "_default"
	}
	s.workerLimitMu.Lock()
	if s.panelLimiters == nil {
		s.panelLimiters = make(map[string]chan struct{})
	}
	sem, ok := s.panelLimiters[panelKey]
	if !ok {
		sem = make(chan struct{}, maxConcurrentPerPanel)
		s.panelLimiters[panelKey] = sem
	}
	s.workerLimitMu.Unlock()

	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Server) acquireWorkerSlots(ctx context.Context, tenantID string, ownerUserID snowflake.ID, panelKey string) (func(), error) {
	releaseAccount, err := s.acquireAccountLock(ctx, tenantID, ownerUserID)
	if err != nil {
		return nil, err
	}
	releasePanel, err := s.acquirePanelSlot(ctx, panelKey)
	if err != nil {
		releaseAccount()
		return nil, err
	}
	return func() {
		releasePanel()
		releaseAccount()
	}, nil
}

func (s *Server) isPostgres() bool {
	return s != nil && s.db != nil && s.db.Dialector != nil && s.db.Dialector.Name() == database.DriverPostgres
}

func (s *Server) pollDB() *gorm.DB {
	if gl, ok := s.db.Logger.(*database.GormLogger); ok && gl.LogLevel > gormlogger.Warn {
		return s.db.Session(&gorm.Session{Logger: gl.LogMode(gormlogger.Warn)})
	}
	return s.db
}

// RunSubscriptionWorker 启动开通、流量周期重置与取消补偿 3 个独立后台 Worker 协程，停止时等待所有循环退出。
func (s *Server) RunSubscriptionWorker(ctx context.Context) {
	if !s.subscriptionEnabled() {
		return
	}
	var wg sync.WaitGroup
	loops := []struct {
		name string
		fn   func(context.Context) (bool, error)
	}{
		{name: "vpn_subscription_provision_worker", fn: s.processDueProvisioning},
		{name: "vpn_subscription_traffic_worker", fn: s.processDueTraffic},
		{name: "vpn_subscription_cancel_worker", fn: s.processPendingCancellations},
	}
	for _, loop := range loops {
		wg.Add(1)
		go func(name string, fn func(context.Context) (bool, error)) {
			defer wg.Done()
			job.RunLoop(ctx, job.LoopConfig{
				Name:       name,
				Service:    "vpn",
				Interval:   subscriptionPollInterval,
				RunOnStart: true,
			}, fn)
		}(loop.name, loop.fn)
	}
	wg.Wait()
}

func (s *Server) processDueProvisioning(ctx context.Context) (bool, error) {
	if s.isPostgres() {
		return s.processDueSubscriptionsPG(ctx)
	}
	return s.processDueSubscriptionsCAS(ctx)
}

func (s *Server) processDueSubscriptions(ctx context.Context) (bool, error) {
	worked, firstErr := s.processDueProvisioning(ctx)
	if ctx.Err() != nil {
		return worked, ctx.Err()
	}
	trafficWorked, trafficErr := s.processDueTraffic(ctx)
	if trafficWorked {
		worked = true
	}
	if trafficErr != nil && firstErr == nil {
		firstErr = trafficErr
	}
	if ctx.Err() != nil {
		return worked, ctx.Err()
	}
	cancelWorked, cancelErr := s.processPendingCancellations(ctx)
	if cancelWorked {
		worked = true
	}
	if cancelErr != nil && firstErr == nil {
		firstErr = cancelErr
	}
	return worked, firstErr
}

func runPGWorkerTask(
	ctx context.Context,
	sem <-chan struct{},
	wg *sync.WaitGroup,
	errMu *sync.Mutex,
	firstErr *error,
	item subscription,
	action string,
	fn func() error,
) {
	defer func() {
		if r := recover(); r != nil {
			logVPNWorkerError(ctx, "VPN 后台任务执行发生 panic", item.ID, item.TenantID, item.PanelKey, action, "panic")
			if errMu != nil && firstErr != nil {
				errMu.Lock()
				if *firstErr == nil {
					*firstErr = errors.New("vpn worker panic")
				}
				errMu.Unlock()
			}
		}
		if sem != nil {
			<-sem
		}
		if wg != nil {
			wg.Done()
		}
	}()
	if fn == nil {
		return
	}
	if itemErr := fn(); itemErr != nil && errMu != nil && firstErr != nil {
		errMu.Lock()
		if *firstErr == nil {
			*firstErr = itemErr
		}
		errMu.Unlock()
	}
}

func (s *Server) processDueSubscriptionsPG(ctx context.Context) (bool, error) {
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
		claimed, ok, err := s.claimNextSubscriptionPG(ctx, token, now)
		if err != nil {
			<-sem
			if !errors.Is(ctx.Err(), context.Canceled) {
				logVPNWorkerError(ctx, "VPN 订阅到期任务认领失败", 0, "", "", "claim_subscription", vpnWorkerErrorCategory(err))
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
		go runPGWorkerTask(ctx, sem, &wg, &errMu, &firstErr, item, "process_subscription", func() error {
			return s.processClaimedSubscription(tenant.WithTenant(ctx, item.TenantID), item, leaseToken, claimedAt)
		})
	}
	wg.Wait()
	return worked, firstErr
}

// claimNextSubscriptionPG 在 PostgreSQL 下使用 FOR UPDATE SKIP LOCKED 原子认领一条到期订阅并立即提交 45s 租约，
// 释放行锁后再由调用方发起外部面板请求；原生 SQL 显式保留 tenant_id 与 is_deleted = 0 隔离条件。
func (s *Server) claimNextSubscriptionPG(ctx context.Context, token snowflake.ID, now time.Time) (subscription, bool, error) {
	claimCtx := database.WithSkipTracing(database.WithSensitiveSQL(ctx))
	leaseUntil := now.Add(subscriptionLease)
	var rows []subscription
	err := s.pollDB().WithContext(claimCtx).Raw(`
WITH candidate AS (
	SELECT id, tenant_id
	FROM blade_vpn_subscription
	WHERE is_deleted = 0
	  AND tenant_id <> ''
	  AND next_attempt <= ?
	  AND status BETWEEN ? AND ?
	ORDER BY next_attempt, id
	FOR UPDATE SKIP LOCKED
	LIMIT 1
)
UPDATE blade_vpn_subscription AS s
SET lease_token = ?, next_attempt = ?, update_time = ?, update_user = 0
FROM candidate
WHERE s.id = candidate.id
  AND s.tenant_id = candidate.tenant_id
  AND s.tenant_id COLLATE "C" = candidate.tenant_id
  AND s.is_deleted = 0
RETURNING s.id, s.tenant_id, s.status, s.lease_token`,
		now, subscriptionQueued, subscriptionConfirming,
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

func (s *Server) processDueSubscriptionsCAS(ctx context.Context) (bool, error) {
	var due []subscription
	// 后台调度跨租户只读取任务定位字段，所有处理和状态写入均重新限定租户。
	err := s.pollDB().WithContext(database.WithSkipTracing(ctx)).Table("blade_vpn_subscription").
		Select("id", "tenant_id", "status").
		Where("is_deleted = 0 AND next_attempt <= ? AND status BETWEEN ? AND ?", time.Now().UTC(), subscriptionQueued, subscriptionConfirming).
		Order("next_attempt,id").Limit(subscriptionBatchLimit).Scan(&due).Error
	if err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) {
			logVPNWorkerError(ctx, "VPN 订阅到期任务扫描失败", 0, "", "", "scan_due_subscriptions", vpnWorkerErrorCategory(err))
		}
		return false, err
	}
	var worked bool
	var firstErr error
	for _, row := range due {
		if ctx.Err() != nil {
			return worked, ctx.Err()
		}
		itemWorked, itemErr := s.processSubscription(tenant.WithTenant(ctx, row.TenantID), row)
		if itemWorked {
			worked = true
		}
		if itemErr != nil && firstErr == nil {
			firstErr = itemErr
		}
	}
	return worked, firstErr
}

func (s *Server) processSubscription(ctx context.Context, row subscription) (bool, error) {
	now := time.Now().UTC()
	token := snowflake.NextID()
	claimed := subscriptionRows(ctx, s.db).Where("id = ? AND status = ? AND next_attempt <= ?", row.ID, row.Status, now).
		Updates(map[string]any{"lease_token": token, "next_attempt": now.Add(subscriptionLease), "update_time": now, "update_user": 0})
	if claimed.Error != nil {
		logVPNSubscriptionError(ctx, row, "claim_subscription", claimed.Error)
		return false, claimed.Error
	}
	if claimed.RowsAffected != 1 {
		return false, nil
	}
	return true, s.processClaimedSubscription(ctx, row, token, now)
}

func (s *Server) processClaimedSubscription(ctx context.Context, row subscription, token snowflake.ID, now time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, subscriptionWorkTimeout)
	defer cancel()
	// 外部请求耗尽预算或回读失败时仍尝试释放租约并保存待核实状态。
	defer func() {
		save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		releaseNow := time.Now().UTC()
		if err := subscriptionRows(save, s.db).Where("id = ? AND lease_token = ? AND status BETWEEN ? AND ?",
			row.ID, token, subscriptionQueued, subscriptionConfirming).
			Updates(map[string]any{"next_attempt": releaseNow.Add(subscriptionReadbackWait), "lease_token": 0, "update_time": releaseNow, "update_user": 0}).Error; err != nil {
			logVPNSubscriptionError(save, row, "release_subscription_lease", err)
		}
	}()
	if err := subscriptionRows(ctx, s.db).Where("id = ? AND lease_token = ?", row.ID, token).Take(&row).Error; err != nil {
		logVPNSubscriptionError(ctx, row, "load_claimed_subscription", err)
		return err
	}
	releaseSlots, err := s.acquireWorkerSlots(ctx, row.TenantID, row.OwnerUserID, row.PanelKey)
	if err != nil {
		logVPNSubscriptionError(ctx, row, "acquire_worker_slots", err)
		return err
	}
	defer releaseSlots()
	panelID, panel, writer, err := s.operationPanelWithID(ctx, row.PanelKey)
	if err != nil {
		logVPNSubscriptionError(ctx, row, "operation_panel", err)
		return err
	}
	if writer == nil {
		logVPNSubscriptionReason(ctx, row, "operation_panel", "writer_unavailable")
		return marzban.ErrUnavailable
	}
	if row.CancelState != cancelNone {
		return nil
	}
	if row.InboundTags != nil && panelID != row.PanelID.Int64() {
		if row.Status == subscriptionQueued {
			s.rejectSubscription(ctx, row, "inbound_target_mismatch")
			return nil
		}
		return s.transitionSubscription(ctx, s.db, row, row.Status, map[string]any{"failure_code": "inbound_target_mismatch"}).Error
	}
	if row.RenewalSubscriptionID != nil {
		if row.Status == subscriptionQueued && row.InboundTags != nil {
			if allowed, err := s.checkQueuedSubscriptionInbounds(ctx, panel, row); !allowed || err != nil {
				return err
			}
		}
		s.processDirectRenewal(ctx, row, panelID, panel, writer)
		return nil
	}
	if row.ChangeType == "upgrade" {
		return s.processUpgradeSubscription(ctx, row, panelID, panel, writer)
	}
	switch row.Status {
	case subscriptionQueued:
		if row.StartsAt > now.Unix() {
			if err := s.transitionSubscription(ctx, s.db, row, subscriptionQueued, map[string]any{
				"lease_token": 0, "next_attempt": time.Unix(row.StartsAt, 0).UTC(),
			}).Error; err != nil {
				logVPNSubscriptionError(ctx, row, "reschedule_subscription", err)
				return err
			}
			return nil
		}
		version, err := s.cachedPanelVersion(ctx, panelID, panel)
		if err != nil {
			logVPNSubscriptionError(ctx, row, "panel_version", err)
			return err
		}
		if version != "0.8.4" && version != "v0.8.4" {
			logVPNSubscriptionReason(ctx, row, "panel_version", "unsupported_panel_version")
			s.rejectSubscription(ctx, row, "unsupported_panel_version")
			return nil
		}
		if allowed, err := s.checkQueuedSubscriptionInbounds(ctx, panel, row); !allowed || err != nil {
			return err
		}
		if row.VPNAccountID != nil {
			s.dispatchSubscriptionToAccount(ctx, row, panel, writer)
			return nil
		}
		return s.dispatchSubscription(ctx, row, writer)
	case subscriptionSending, subscriptionUncertain:
		if row.VPNAccountID != nil {
			s.applySubscriptionToAccount(ctx, row, panel, writer, false, nil)
			return nil
		}
		change := marzban.AccountChange{QuotaBytes: &row.QuotaBytes, ExpiresAt: &row.ProvisionalExpiry, Inbounds: row.inboundTarget()}
		_, snapshot, err := findSubscriptionCreatedAccount(ctx, writer, row, change)
		if err == nil {
			return s.recordSubscriptionCreation(ctx, row, snapshot)
		}
		if errors.Is(err, marzban.ErrInboundMismatch) {
			return s.recordInboundMismatch(ctx, row, subscriptionUncertain)
		}
		logVPNSubscriptionError(ctx, row, "panel_find_created_account", err)
		if row.Status == subscriptionSending {
			if tErr := s.transitionSubscription(ctx, s.db, row, subscriptionUncertain, nil).Error; tErr != nil {
				logVPNSubscriptionError(ctx, row, "mark_subscription_uncertain", tErr)
			}
		}
		return err
	case subscriptionConfirming:
		return s.confirmSubscription(ctx, row, writer)
	}
	return nil
}

func (s *Server) checkQueuedSubscriptionInbounds(ctx context.Context, panel Panel, row subscription) (bool, error) {
	if row.InboundTags == nil {
		return true, nil
	}
	if err := s.checkPublishedSubscriptionInbounds(ctx, row); err != nil {
		if errors.Is(err, marzban.ErrInboundMismatch) {
			s.rejectSubscription(ctx, row, "inbound_unavailable")
			return false, nil
		}
		return false, err
	}
	err := checkRemoteInboundTarget(ctx, panel, row)
	if errors.Is(err, marzban.ErrInboundMismatch) {
		s.rejectSubscription(ctx, row, "inbound_unavailable")
		return false, nil
	}
	return err == nil, err
}

func (s *Server) checkPublishedSubscriptionInbounds(ctx context.Context, row subscription) error {
	if row.InboundTags == nil || s.panels == nil {
		return nil
	}
	panel, err := loadPanel(ctx, s.db, row.PanelID.Int64(), "", false)
	if err != nil {
		return err
	}
	if !panel.InboundSyncOK {
		return marzban.ErrUnavailable
	}
	if panel.CreateProtocol != row.Protocol {
		return marzban.ErrInboundMismatch
	}
	err = checkInboundReviewTags(ctx, s.db, panel, row.InboundTags, row.InboundAdopted, false)
	if status.Code(err) == codes.FailedPrecondition {
		return marzban.ErrInboundMismatch
	}
	return err
}

func readRemoteInbounds(ctx context.Context, panel Panel) ([]marzban.Inbound, error) {
	reader, ok := panel.(interface {
		ListInbounds(context.Context) ([]marzban.Inbound, error)
	})
	if !ok {
		return nil, marzban.ErrUnavailable
	}
	return reader.ListInbounds(ctx)
}

func checkRemoteInboundTarget(ctx context.Context, panel Panel, row subscription) error {
	items, err := readRemoteInbounds(ctx, panel)
	if err != nil {
		return err
	}
	return validateRemoteInbounds(row, items)
}

func validateRemoteInbounds(row subscription, items []marzban.Inbound) error {
	if len(row.InboundTags) == 0 || row.Protocol == "" {
		return marzban.ErrInboundMismatch
	}
	available := make(map[string]bool, len(items))
	for _, item := range items {
		if item.Protocol == row.Protocol {
			available[item.Tag] = true
		}
	}
	for _, tag := range row.InboundTags {
		if !available[tag] {
			return marzban.ErrInboundMismatch
		}
	}
	return nil
}

func (s *Server) recordInboundMismatch(ctx context.Context, row subscription, state int16) error {
	return s.transitionSubscription(ctx, s.db, row, state, map[string]any{"failure_code": "inbound_readback_mismatch"}).Error
}

func (s *Server) dispatchSubscription(ctx context.Context, row subscription, writer AccountWriter) error {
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
		if row.InboundTags == nil && panel.InboundSalesManaged {
			// 历史订单的隐式授权不能安全用于新建账户，保留原任务供运营核实。
			return s.transitionSubscription(ctx, tx, row, subscriptionQueued, map[string]any{
				"failure_code": "legacy_inbounds_review_required", "lease_token": 0, "next_attempt": time.Now().UTC().Add(5 * time.Minute),
			}).Error
		}
		result := s.transitionSubscription(ctx, tx, row, subscriptionSending, map[string]any{"provisional_expiry": expiry})
		started = result.RowsAffected == 1
		return result.Error
	})
	if err != nil {
		logVPNSubscriptionError(ctx, row, "dispatch_begin_transaction", err)
		return err
	}
	if !started {
		return nil
	}
	row.Status, row.ProvisionalExpiry = subscriptionSending, expiry
	snapshot, err := writer.CreateAccount(ctx, row.username(), row.CreationMarker, row.Protocol,
		marzban.AccountChange{QuotaBytes: &row.QuotaBytes, ExpiresAt: &row.ProvisionalExpiry, Inbounds: row.inboundTarget()})
	save, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	switch {
	case err == nil:
		return s.recordSubscriptionCreation(save, row, snapshot)
	case errors.Is(err, marzban.ErrInboundMismatch):
		return s.recordInboundMismatch(save, row, subscriptionUncertain)
	case errors.Is(err, marzban.ErrWriteNotSent):
		logVPNSubscriptionError(save, row, "panel_create_account", err)
		if tErr := s.transitionSubscription(save, s.db, row, subscriptionQueued, nil).Error; tErr != nil {
			logVPNSubscriptionError(save, row, "requeue_subscription", tErr)
		}
		return err
	case errors.Is(err, marzban.ErrWriteRejected):
		logVPNSubscriptionError(save, row, "panel_create_account", err)
		s.rejectSubscription(save, row, "panel_rejected")
		return nil
	default:
		logVPNSubscriptionError(save, row, "panel_create_account", err)
		if tErr := s.transitionSubscription(save, s.db, row, subscriptionUncertain, nil).Error; tErr != nil {
			logVPNSubscriptionError(save, row, "mark_subscription_uncertain", tErr)
		}
		return err
	}
}

func (s *Server) recordSubscriptionCreation(ctx context.Context, row subscription, snapshot marzban.AccountSnapshot) error {
	created, err := time.Parse(time.RFC3339Nano, snapshot.CreatedAt)
	if err != nil || created.Unix() <= 0 {
		logVPNSubscriptionReason(ctx, row, "record_subscription_creation", "invalid_remote_created_at")
		return marzban.ErrResponse
	}
	startsAt := created.Unix()
	if err := s.transitionSubscription(ctx, s.db, row, subscriptionConfirming, map[string]any{
		"remote_created_at": snapshot.CreatedAt, "starts_at": startsAt,
		"failure_code": "",
		"expires_at":   startsAt + int64(row.DurationDays)*86400,
		"lease_token":  0, "next_attempt": time.Now().UTC(),
	}).Error; err != nil {
		logVPNSubscriptionError(ctx, row, "record_subscription_creation", err)
		return err
	}
	return nil
}

func findSubscriptionCreatedAccount(ctx context.Context, writer AccountWriter, row subscription, change marzban.AccountChange) (string, marzban.AccountSnapshot, error) {
	username := row.username()
	snapshot, err := writer.FindCreatedAccount(ctx, username, row.CreationMarker, row.Protocol, change)
	if err == nil || !errors.Is(err, marzban.ErrNotFound) {
		return username, snapshot, err
	}
	legacy := row.legacyUsername()
	snapshot, err = writer.FindCreatedAccount(ctx, legacy, row.CreationMarker, row.Protocol, change)
	if err != nil {
		return "", marzban.AccountSnapshot{}, err
	}
	return legacy, snapshot, nil
}

func (s *Server) confirmSubscription(ctx context.Context, row subscription, writer AccountWriter) error {
	quota := marzban.AccountChange{QuotaBytes: &row.QuotaBytes, Inbounds: row.inboundTarget()}
	username, snapshot, err := findSubscriptionCreatedAccount(ctx, writer, row, quota)
	if err != nil {
		if errors.Is(err, marzban.ErrInboundMismatch) {
			return s.recordInboundMismatch(ctx, row, subscriptionConfirming)
		}
		logVPNSubscriptionError(ctx, row, "confirm_find_created_account", err)
		return err
	}
	if snapshot.CreatedAt != row.RemoteCreatedAt {
		logVPNSubscriptionReason(ctx, row, "confirm_find_created_account", "remote_created_at_mismatch")
		return marzban.ErrResponse
	}
	expiry := marzban.AccountChange{ExpiresAt: &row.ExpiresAt}
	if !expiry.Matches(snapshot) {
		if _, err := writer.ChangeAccount(ctx, username, row.RemoteCreatedAt, expiry); err != nil {
			logVPNSubscriptionError(ctx, row, "confirm_change_account", err)
			return err
		}
		if row.InboundTags != nil {
			quota.ExpiresAt = &row.ExpiresAt
			checked, err := writer.FindCreatedAccount(ctx, username, row.CreationMarker, row.Protocol, quota)
			if errors.Is(err, marzban.ErrInboundMismatch) {
				return s.recordInboundMismatch(ctx, row, subscriptionConfirming)
			}
			if err != nil {
				return err
			}
			if checked.CreatedAt != row.RemoteCreatedAt {
				return marzban.ErrResponse
			}
		}
	}
	// 账户归属和履约终态一起提交。未确认的账户不会出现在面板账户页。
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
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
			ID: row.ID, PanelKey: row.PanelKey, Username: username, RemoteCreatedAt: row.RemoteCreatedAt,
			TenantID: row.TenantID, OwnerUserID: row.OwnerUserID, OwnerDeptID: row.OwnerDeptID,
			CreateUser: row.CreateUser, CreateDept: row.CreateDept, CreateTime: now, UpdateTime: now, Status: 1,
		}).Error; err != nil {
			return err
		}
		result := s.transitionSubscription(ctx, tx, row, subscriptionDelivered, map[string]any{
			"vpn_account_id": row.ID, "next_attempt": nil, "lease_token": 0, "failure_code": "",
		})
		if result.Error == nil && result.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}
		return result.Error
	}); err != nil {
		logVPNSubscriptionError(ctx, row, "confirm_transaction", err)
		return err
	}
	return nil
}

func rejectionFields(reason string) map[string]any {
	return map[string]any{"failure_code": reason, "holds_slot": subscriptionSlotFree, "next_attempt": nil, "lease_token": 0}
}

func (s *Server) rejectSubscription(ctx context.Context, row subscription, reason string) {
	if err := s.transitionSubscription(ctx, s.db, row, subscriptionRejected, rejectionFields(reason)).Error; err != nil {
		logVPNSubscriptionError(ctx, row, "reject_subscription", err)
	}
}

func (s *Server) transitionSubscription(ctx context.Context, db *gorm.DB, row subscription, state int16, fields map[string]any) *gorm.DB {
	if fields == nil {
		fields = make(map[string]any, 3)
	}
	fields["status"], fields["update_user"], fields["update_time"] = state, 0, time.Now().UTC()
	return subscriptionRows(ctx, db).Where("id = ? AND status = ? AND lease_token = ?", row.ID, row.Status, row.LeaseToken).Updates(fields)
}

func logVPNSubscriptionError(ctx context.Context, row subscription, stage string, err error) {
	logVPNWorkerErrorWithSkip(ctx, 2, "VPN 订阅任务处理异常", "vpn.subscription.worker_failed", row.ID, row.TenantID, row.PanelKey, stage, vpnWorkerErrorCategory(err))
}

func logVPNSubscriptionReason(ctx context.Context, row subscription, stage, reason string) {
	logVPNWorkerErrorWithSkip(ctx, 2, "VPN 订阅任务处理异常", "vpn.subscription.worker_failed", row.ID, row.TenantID, row.PanelKey, stage, reason)
}

// logVPNWorkerError 输出脱敏后的结构化 VPN 后台任务异常日志，仅允许非敏感标识与错误分类。
func logVPNWorkerError(ctx context.Context, msg string, subscriptionID snowflake.ID, tenantID, panelKey, stage, reason string) {
	event := "vpn.subscription.worker_failed"
	if strings.Contains(stage, "traffic") {
		event = "vpn.traffic.worker_failed"
	}
	logVPNWorkerErrorWithSkip(ctx, 2, msg, event, subscriptionID, tenantID, panelKey, stage, reason)
}

func logVPNWorkerErrorWithSkip(ctx context.Context, callerSkip int, msg, event string, subscriptionID snowflake.ID, tenantID, panelKey, stage, reason string) {
	attrs := make([]logger.Attr, 0, 6)
	if event != "" {
		attrs = append(attrs, logger.Event(event))
	}
	if subscriptionID != 0 {
		attrs = append(attrs, logger.String("subscription_id", subscriptionID.String()))
	}
	if tenantID == "" {
		tenantID = tenant.FromTenant(ctx)
	}
	if tenantID != "" {
		attrs = append(attrs, logger.String(logger.FieldTenantID, tenantID))
	}
	if panelKey != "" {
		attrs = append(attrs, logger.String("panel_key", panelKey))
	}
	attrs = append(attrs,
		logger.String("stage", stage),
		logger.String("reason", reason),
	)
	vpnWorkerLogger.WithCallerSkip(callerSkip).Error(ctx, msg, attrs...)
}

// vpnWorkerErrorCategory 将 VPN 后台任务的底层错误归并为安全枚举分类，严禁透传原始错误正文、凭据、响应体或订阅链接。
func vpnWorkerErrorCategory(err error) string {
	if err == nil {
		return "none"
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "context_deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "context_canceled"
	case errors.Is(err, marzban.ErrAuthentication):
		return "panel_authentication"
	case errors.Is(err, marzban.ErrUnavailable):
		return "panel_unavailable"
	case errors.Is(err, marzban.ErrResponse):
		return "panel_response"
	case errors.Is(err, marzban.ErrNotFound):
		return "panel_not_found"
	case errors.Is(err, marzban.ErrUnsafeChange):
		return "panel_unsafe_change"
	case errors.Is(err, marzban.ErrWriteRejected):
		return "panel_write_rejected"
	case errors.Is(err, marzban.ErrWriteNotSent):
		return "panel_write_not_sent"
	case errors.Is(err, marzban.ErrWriteConflict):
		return "panel_write_conflict"
	case errors.Is(err, gorm.ErrRecordNotFound):
		return "db_not_found"
	}
	switch database.ClassifyError(err) {
	case database.ErrorDuplicateKey:
		return "db_duplicate_key"
	case database.ErrorDeadlock:
		return "db_deadlock"
	case database.ErrorSerialization:
		return "db_serialization"
	case database.ErrorLockUnavailable:
		return "db_lock_unavailable"
	}
	var sqlState interface{ SQLState() string }
	if errors.As(err, &sqlState) {
		if code := sqlState.SQLState(); isSafeVPNSQLState(code) {
			return "db_sqlstate_" + code
		}
		return "db_error"
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.OK {
		return "grpc_" + strings.ToLower(st.Code().String())
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return "network_timeout"
		}
		return "network_error"
	}
	return "internal_error"
}

func isSafeVPNSQLState(code string) bool {
	if len(code) != 5 {
		return false
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		if !((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
			return false
		}
	}
	return true
}
