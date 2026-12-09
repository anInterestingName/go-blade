//go:build integration

// Package server 在真实 PostgreSQL 数据库上验证 VPN 后台 Worker 的日志脱敏、worked 上报与 FOR UPDATE SKIP LOCKED 并发原子认领。
package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
)

type concurrentVPNPanel struct {
	mu                 sync.Mutex
	accounts           map[string]marzban.AccountSnapshot
	createCounts       map[string]int
	changeCounts       map[string]int
	createDelay        time.Duration
	changeDelay        time.Duration
	inFlight           atomic.Int32
	maxInFlight        atomic.Int32
	totalCreates       atomic.Int32
	totalTrafficChange atomic.Int32
}

func newConcurrentVPNPanel(createDelay, changeDelay time.Duration) *concurrentVPNPanel {
	return &concurrentVPNPanel{
		accounts:     make(map[string]marzban.AccountSnapshot),
		createCounts: make(map[string]int),
		changeCounts: make(map[string]int),
		createDelay:  createDelay,
		changeDelay:  changeDelay,
	}
}

func (p *concurrentVPNPanel) trackInFlight() func() {
	cur := p.inFlight.Add(1)
	for {
		prev := p.maxInFlight.Load()
		if cur <= prev || p.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func() {
		p.inFlight.Add(-1)
	}
}

func (p *concurrentVPNPanel) Version(context.Context) (string, error) { return "0.8.4", nil }

func (p *concurrentVPNPanel) Account(_ context.Context, username string) (marzban.AccountSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	snap, ok := p.accounts[username]
	if !ok {
		return marzban.AccountSnapshot{}, marzban.ErrNotFound
	}
	return snap, nil
}

func (p *concurrentVPNPanel) Accounts(context.Context, []string) (map[string]marzban.AccountSnapshot, error) {
	return nil, nil
}

func (p *concurrentVPNPanel) SearchUsernames(context.Context, string, int32) ([]string, *int32, error) {
	return nil, nil, nil
}

func (p *concurrentVPNPanel) AccountUsage(context.Context, string, string) (int64, error) {
	return 0, nil
}

func (p *concurrentVPNPanel) CreateAccount(_ context.Context, username, _ string, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
	done := p.trackInFlight()
	defer done()
	if p.createDelay > 0 {
		time.Sleep(p.createDelay)
	}
	createdAt := time.Now().UTC().Truncate(time.Millisecond).Format(time.RFC3339Nano)
	var quota, expiry *int64
	if change.QuotaBytes != nil {
		v := *change.QuotaBytes
		quota = &v
	}
	if change.ExpiresAt != nil {
		v := *change.ExpiresAt
		expiry = &v
	}
	used := int64(0)
	lifetime := int64(0)
	snap := marzban.AccountSnapshot{
		Username:          username,
		CreatedAt:         createdAt,
		Status:            "active",
		UsedBytes:         &used,
		LifetimeUsedBytes: &lifetime,
		QuotaBytes:        quota,
		ExpiresAt:         expiry,
		ResetStrategy:     "no_reset",
	}
	p.mu.Lock()
	p.accounts[username] = snap
	p.createCounts[username]++
	p.mu.Unlock()
	p.totalCreates.Add(1)
	return snap, nil
}

func (p *concurrentVPNPanel) FindCreatedAccount(_ context.Context, username, _ string, _ string, _ marzban.AccountChange) (marzban.AccountSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	snap, ok := p.accounts[username]
	if !ok {
		return marzban.AccountSnapshot{}, marzban.ErrNotFound
	}
	return snap, nil
}

func (p *concurrentVPNPanel) ChangeAccount(_ context.Context, username, createdAt string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
	done := p.trackInFlight()
	defer done()
	if p.changeDelay > 0 {
		time.Sleep(p.changeDelay)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	snap, ok := p.accounts[username]
	if !ok || snap.CreatedAt != createdAt {
		return marzban.AccountSnapshot{}, marzban.ErrNotFound
	}
	if change.QuotaBytes != nil {
		v := *change.QuotaBytes
		snap.QuotaBytes = &v
	}
	if change.ExpiresAt != nil {
		v := *change.ExpiresAt
		snap.ExpiresAt = &v
	}
	if change.DisableAutomaticReset {
		snap.ResetStrategy = "no_reset"
	}
	p.accounts[username] = snap
	p.changeCounts[username]++
	if change.QuotaBytes != nil {
		p.totalTrafficChange.Add(1)
	}
	return snap, nil
}

func (p *concurrentVPNPanel) ResetAccountUsage(_ context.Context, username, createdAt string) (marzban.AccountSnapshot, error) {
	done := p.trackInFlight()
	defer done()
	p.mu.Lock()
	defer p.mu.Unlock()
	snap, ok := p.accounts[username]
	if !ok || snap.CreatedAt != createdAt {
		return marzban.AccountSnapshot{}, marzban.ErrNotFound
	}
	zero := int64(0)
	snap.UsedBytes = &zero
	if snap.Status == "limited" {
		snap.Status = "active"
	}
	p.accounts[username] = snap
	return snap, nil
}

// TestPostgreSQLVPNWorkerLoggingAndWorkedSemantics 验证真实 PostgreSQL 下面板异常脱敏告警与 worked=true 语义。
func TestPostgreSQLVPNWorkerLoggingAndWorkedSemantics(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	now := time.Now().UTC()
	dueAt := now.Add(-time.Minute)

	// 空队列应返回 worked=false 且零告警日志。
	logs := captureVPNLogs(t)
	emptySrv := New(nil, stubWorkerPanel{}, db)
	emptySrv.EnableAccountManagement(stubWorkerWriter{}, "vless")
	worked, err := emptySrv.processDueSubscriptions(t.Context())
	require.NoError(t, err)
	require.False(t, worked)
	require.Empty(t, logs.Entries())

	// 写入一条到期 QUEUED 订阅，注入含敏感凭据与订阅链接的面板 Version 故障，验证脱敏日志且 worked=true。
	subID := snowflake.ID(9955001)
	require.NoError(t, db.Exec(`INSERT INTO blade_vpn_subscription
		(id, source, request_id, owner_user_id, owner_dept_id, version_id, plan_id, version_no, plan_name,
		 duration_days, quota_bytes, panel_id, panel_key, protocol, creation_marker, holds_slot,
		 next_attempt, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
		VALUES (?, 'operator', 'req-pg-worker-log-01', 22, 12, 19, 18, 1, 'PG测试套餐',
		 30, 1073741824, 0, 'hk', 'vless', 'marker-pg-01', 1,
		 ?, 'shop', 7, 12, ?, 0, ?, ?, 0)`,
		subID, dueAt, now, now, subscriptionQueued).Error)

	logs.Reset()
	failingPanel := stubWorkerPanel{
		versionFn: func(context.Context) (string, error) {
			return "", fmt.Errorf("password=%s token=%s link=%s: %w",
				vpnTestSecretPassword, vpnTestSecretToken, vpnTestSecretSubLink, marzban.ErrAuthentication)
		},
	}
	srv := New(nil, failingPanel, db)
	srv.EnableAccountManagement(stubWorkerWriter{}, "vless")
	worked, err = srv.processDueSubscriptions(t.Context())
	require.Error(t, err)
	require.True(t, worked)
	assertVPNWorkerLog(t, logs, "vpn.subscription.worker_failed", "9955001", "shop", "hk", "panel_version", "panel_authentication")
}

// TestPostgreSQLVPNSkipLockedSkipsLockedRow 直接验证订阅与流量认领 SQL 在 PostgreSQL 上通过 FOR UPDATE SKIP LOCKED 零阻塞跳过被锁定行。
func TestPostgreSQLVPNSkipLockedSkipsLockedRow(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	now := time.Now().UTC()
	earlier := now.Add(-2 * time.Minute)
	later := now.Add(-time.Minute)

	// 插入两条到期订阅（sub1 排在最前，sub2 在后）和两条到期流量任务（t1 在前，t2 在后）。
	sub1, sub2 := snowflake.ID(9961001), snowflake.ID(9961002)
	for i, item := range []struct {
		id  snowflake.ID
		due time.Time
	}{{sub1, earlier}, {sub2, later}} {
		require.NoError(t, db.Exec(`INSERT INTO blade_vpn_subscription
			(id, source, request_id, owner_user_id, owner_dept_id, version_id, plan_id, version_no, plan_name,
			 duration_days, quota_bytes, panel_id, panel_key, protocol, creation_marker, holds_slot,
			 next_attempt, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, 'operator', ?, ?, 12, 19, 18, 1, 'PG测试套餐',
			 30, 1024, 0, 'hk', 'vless', 'marker-skip', 1,
			 ?, 'shop', 7, 12, ?, 0, ?, ?, 0)`,
			item.id, fmt.Sprintf("req-skip-sub-%d", i), int64(2100+i), item.due, now, now, subscriptionQueued).Error)
	}

	t1, t2 := snowflake.ID(9962001), snowflake.ID(9962002)
	for i, item := range []struct {
		id  snowflake.ID
		due time.Time
	}{{t1, earlier}, {t2, later}} {
		require.NoError(t, db.Exec(`INSERT INTO blade_vpn_subscription
			(id, source, request_id, owner_user_id, owner_dept_id, version_id, plan_id, version_no, plan_name,
			 duration_days, quota_bytes, panel_id, panel_key, protocol, creation_marker, holds_slot,
			 traffic_state, traffic_next_attempt, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, 'operator', ?, ?, 12, 19, 18, 1, 'PG流量套餐',
			 30, 1024, 0, 'hk', 'vless', 'marker-skip-traffic', 0,
			 ?, ?, 'shop', 7, 12, ?, 0, ?, ?, 0)`,
			item.id, fmt.Sprintf("req-skip-traffic-%d", i), int64(2200+i), trafficPrepared, item.due, now, now, subscriptionDelivered).Error)
	}

	srv := New(nil, stubWorkerPanel{}, db)

	// 1. 事务持锁锁住 sub1，claimNextSubscriptionPG 必须零阻塞跳过 sub1 直接原子认领 sub2。
	tx1 := db.Begin()
	require.NoError(t, tx1.Error)
	defer tx1.Rollback()
	var lockedID int64
	require.NoError(t, tx1.Raw("SELECT id FROM blade_vpn_subscription WHERE id = ? FOR UPDATE", sub1).Scan(&lockedID).Error)
	require.Equal(t, sub1.Int64(), lockedID)

	start := time.Now()
	subToken := snowflake.NextID()
	claimedSub, ok, err := srv.claimNextSubscriptionPG(t.Context(), subToken, now)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, sub2, claimedSub.ID)
	require.Equal(t, subToken, claimedSub.LeaseToken)
	require.Less(t, time.Since(start), 2*time.Second, "SKIP LOCKED 认领不应等待已锁定的队头行")
	require.NoError(t, tx1.Rollback().Error)

	// 2. 事务持锁锁住 t1，claimNextTrafficPG 必须零阻塞跳过 t1 直接原子认领 t2。
	tx2 := db.Begin()
	require.NoError(t, tx2.Error)
	defer tx2.Rollback()
	require.NoError(t, tx2.Raw("SELECT id FROM blade_vpn_subscription WHERE id = ? FOR UPDATE", t1).Scan(&lockedID).Error)
	require.Equal(t, t1.Int64(), lockedID)

	start = time.Now()
	trafficToken := snowflake.NextID()
	claimedTraffic, ok, err := srv.claimNextTrafficPG(t.Context(), trafficToken, now)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, t2, claimedTraffic.ID)
	require.Equal(t, trafficToken, claimedTraffic.LeaseToken)
	require.Less(t, time.Since(start), 2*time.Second, "SKIP LOCKED 流量认领不应等待已锁定的队头行")
	require.NoError(t, tx2.Rollback().Error)
}

// TestPostgreSQLVPNSubscriptionWorkerConcurrentSkipLocked 验证多并发 Worker 在 PG 下均匀无重复认领并完成一批跨租户订阅，无死锁、无双发且遵守软删隔离。
func TestPostgreSQLVPNSubscriptionWorkerConcurrentSkipLocked(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	now := time.Now().UTC()
	dueAt := now.Add(-time.Minute)

	const (
		totalActive  = 16
		totalDeleted = 2
		workerCount  = 4
	)
	activeIDs := make([]snowflake.ID, 0, totalActive)
	for i := range totalActive {
		id := snowflake.ID(9971001 + i)
		activeIDs = append(activeIDs, id)
		tid := "shop"
		if i%2 == 1 {
			tid = "other"
		}
		require.NoError(t, db.Exec(`INSERT INTO blade_vpn_subscription
			(id, source, request_id, owner_user_id, owner_dept_id, version_id, plan_id, version_no, plan_name,
			 duration_days, quota_bytes, panel_id, panel_key, protocol, creation_marker, holds_slot,
			 next_attempt, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, 'operator', ?, ?, 12, 19, 18, 1, '并发订阅套餐',
			 30, 1073741824, 0, 'hk', 'vless', ?, 1,
			 ?, ?, 7, 12, ?, 0, ?, ?, 0)`,
			id, fmt.Sprintf("req-conc-sub-%d", i), int64(3100+i), fmt.Sprintf("marker-conc-%d", i),
			dueAt.Add(time.Duration(i)*time.Millisecond), tid, now, now, subscriptionQueued).Error)
	}
	// 写入已逻辑删除记录，验证原生 SKIP LOCKED SQL 严格排除 is_deleted != 0。
	deletedIDs := make([]snowflake.ID, 0, totalDeleted)
	for i := range totalDeleted {
		id := snowflake.ID(9971901 + i)
		deletedIDs = append(deletedIDs, id)
		require.NoError(t, db.Exec(`INSERT INTO blade_vpn_subscription
			(id, source, request_id, owner_user_id, owner_dept_id, version_id, plan_id, version_no, plan_name,
			 duration_days, quota_bytes, panel_id, panel_key, protocol, creation_marker, holds_slot,
			 next_attempt, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, 'operator', ?, ?, 12, 19, 18, 1, '已删订阅套餐',
			 30, 1073741824, 0, 'hk', 'vless', 'marker-del', 0,
			 ?, 'shop', 7, 12, ?, 0, ?, ?, 1)`,
			id, fmt.Sprintf("req-del-sub-%d", i), int64(3900+i), dueAt, now, now, subscriptionQueued).Error)
	}

	panel := newConcurrentVPNPanel(15*time.Millisecond, 0)
	workerHits := make([]atomic.Int32, workerCount)
	errCh := make(chan error, workerCount)
	startGate := make(chan struct{})

	var wg sync.WaitGroup
	for w := range workerCount {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			srv := New(nil, panel, db)
			srv.EnableAccountManagement(panel, "vless")
			<-startGate
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				worked, err := srv.processDueSubscriptions(t.Context())
				if err != nil {
					errCh <- err
					return
				}
				if worked {
					workerHits[idx].Add(1)
					continue
				}
				var remaining int64
				if qErr := db.Table("blade_vpn_subscription").
					Where("id IN ? AND status <> ?", activeIDs, subscriptionDelivered).Count(&remaining).Error; qErr != nil {
					errCh <- qErr
					return
				}
				if remaining == 0 {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
	close(startGate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	// 1. 全部 16 条有效订阅均收敛至 Delivered 且无多余租约；每个订阅严格创建 1 次。
	var deliveredCount int64
	require.NoError(t, db.Table("blade_vpn_subscription").
		Where("id IN ? AND status = ? AND next_attempt IS NULL AND lease_token = 0", activeIDs, subscriptionDelivered).
		Count(&deliveredCount).Error)
	require.Equal(t, int64(totalActive), deliveredCount)

	var accountCount int64
	require.NoError(t, db.Table("blade_vpn_account").Where("id IN ?", activeIDs).Count(&accountCount).Error)
	require.Equal(t, int64(totalActive), accountCount)

	require.Equal(t, int32(totalActive), panel.totalCreates.Load(), "每个订阅应仅触发一次面板创建，严禁双发")
	panel.mu.Lock()
	for _, id := range activeIDs {
		uname := fmt.Sprintf("bladevpn_%d", id.Int64())
		require.Equal(t, 1, panel.createCounts[uname], "订阅 %s 发生重复创建", uname)
	}
	for _, id := range deletedIDs {
		uname := fmt.Sprintf("bladevpn_%d", id.Int64())
		require.Equal(t, 0, panel.createCounts[uname], "逻辑删除订阅 %s 不应被认领", uname)
	}
	panel.mu.Unlock()

	// 2. 证明外部面板调用在 DB 锁释放后并行执行且多个 Worker 共同分担任务。
	require.GreaterOrEqual(t, panel.maxInFlight.Load(), int32(2), "多副本并发认领应在锁外并行调用面板")
	activeWorkers := 0
	for i := range workerHits {
		if workerHits[i].Load() > 0 {
			activeWorkers++
		}
	}
	require.GreaterOrEqual(t, activeWorkers, 2, "队列任务应被多个并发 Worker 均匀分担")

	// 3. 验证软删记录零改动。
	var untouchedDeleted int64
	require.NoError(t, db.Table("blade_vpn_subscription").
		Where("id IN ? AND status = ? AND lease_token = 0", deletedIDs, subscriptionQueued).
		Count(&untouchedDeleted).Error)
	require.Equal(t, int64(totalDeleted), untouchedDeleted)
}

// TestPostgreSQLVPNTrafficWorkerConcurrentSkipLocked 验证多并发 Worker 在 PG 下均匀无重复处理到期流量周期任务。
func TestPostgreSQLVPNTrafficWorkerConcurrentSkipLocked(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	now := time.Now().UTC()
	dueAt := now.Add(-time.Minute)
	futureExpiry := now.Add(24 * time.Hour).Unix()
	remoteCreated := now.Add(-2 * time.Hour).Format(time.RFC3339Nano)

	const (
		totalActive  = 12
		totalDeleted = 2
		workerCount  = 4
	)

	panel := newConcurrentVPNPanel(0, 15*time.Millisecond)
	activeIDs := make([]snowflake.ID, 0, totalActive)
	for i := range totalActive {
		subID := snowflake.ID(9981001 + i)
		accID := snowflake.ID(9982001 + i)
		activeIDs = append(activeIDs, subID)
		tid := "shop"
		if i%2 == 1 {
			tid = "other"
		}
		uname := fmt.Sprintf("bladevpn_%d", accID.Int64())
		used := int64(100)
		oldQuota := int64(500)
		panel.mu.Lock()
		panel.accounts[uname] = marzban.AccountSnapshot{
			Username:      uname,
			CreatedAt:     remoteCreated,
			Status:        "active",
			UsedBytes:     &used,
			QuotaBytes:    &oldQuota,
			ExpiresAt:     &futureExpiry,
			ResetStrategy: "no_reset",
		}
		panel.mu.Unlock()

		require.NoError(t, db.Exec(`INSERT INTO blade_vpn_account
			(id, panel_key, username, remote_created_at, owner_user_id, owner_dept_id, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, 'hk', ?, ?, ?, 12, ?, 7, 12, ?, 0, ?, 1, 0)`,
			accID, uname, remoteCreated, int64(4100+i), tid, now, now).Error)

		require.NoError(t, db.Exec(`INSERT INTO blade_vpn_subscription
			(id, source, request_id, owner_user_id, owner_dept_id, vpn_account_id, version_id, plan_id, version_no, plan_name,
			 duration_days, quota_bytes, usage_baseline, panel_id, panel_key, protocol, creation_marker, remote_created_at,
			 starts_at, expires_at, holds_slot, traffic_state, traffic_next_attempt,
			 tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, 'operator', ?, ?, 12, ?, 19, 18, 1, '并发流量套餐',
			 30, 2048, 100, 0, 'hk', 'vless', 'marker-t', ?,
			 ?, ?, 0, ?, ?,
			 ?, 7, 12, ?, 0, ?, ?, 0)`,
			subID, fmt.Sprintf("req-conc-traffic-%d", i), int64(4100+i), accID, remoteCreated,
			now.Add(-time.Hour).Unix(), futureExpiry, trafficPrepared, dueAt.Add(time.Duration(i)*time.Millisecond),
			tid, now, now, subscriptionDelivered).Error)
	}

	deletedIDs := make([]snowflake.ID, 0, totalDeleted)
	for i := range totalDeleted {
		subID := snowflake.ID(9981901 + i)
		deletedIDs = append(deletedIDs, subID)
		require.NoError(t, db.Exec(`INSERT INTO blade_vpn_subscription
			(id, source, request_id, owner_user_id, owner_dept_id, version_id, plan_id, version_no, plan_name,
			 duration_days, quota_bytes, panel_id, panel_key, protocol, creation_marker, holds_slot,
			 traffic_state, traffic_next_attempt, tenant_id, create_user, create_dept, create_time, update_user, update_time, status, is_deleted)
			VALUES (?, 'operator', ?, ?, 12, 19, 18, 1, '已删流量套餐',
			 30, 2048, 0, 'hk', 'vless', 'marker-tdel', 0,
			 ?, ?, 'shop', 7, 12, ?, 0, ?, ?, 1)`,
			subID, fmt.Sprintf("req-del-traffic-%d", i), int64(4900+i), trafficPrepared, dueAt, now, now, subscriptionDelivered).Error)
	}

	workerHits := make([]atomic.Int32, workerCount)
	errCh := make(chan error, workerCount)
	startGate := make(chan struct{})

	var wg sync.WaitGroup
	for w := range workerCount {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			srv := New(nil, panel, db)
			srv.EnableAccountManagement(panel, "vless")
			<-startGate
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				worked, err := srv.processDueSubscriptions(t.Context())
				if err != nil {
					errCh <- err
					return
				}
				if worked {
					workerHits[idx].Add(1)
					continue
				}
				var remaining int64
				if qErr := db.Table("blade_vpn_subscription").
					Where("id IN ? AND traffic_state <> ?", activeIDs, trafficApplied).Count(&remaining).Error; qErr != nil {
					errCh <- qErr
					return
				}
				if remaining == 0 {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(w)
	}
	close(startGate)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	var appliedCount int64
	require.NoError(t, db.Table("blade_vpn_subscription").
		Where("id IN ? AND traffic_state = ? AND traffic_next_attempt IS NULL AND lease_token = 0", activeIDs, trafficApplied).
		Count(&appliedCount).Error)
	require.Equal(t, int64(totalActive), appliedCount)

	require.Equal(t, int32(totalActive), panel.totalTrafficChange.Load(), "每条流量周期应仅触发一次面板配额写入")
	panel.mu.Lock()
	for i := range totalActive {
		uname := fmt.Sprintf("bladevpn_%d", 9982001+i)
		require.Equal(t, 1, panel.changeCounts[uname], "账户 %s 流量切换发生重复写入", uname)
	}
	panel.mu.Unlock()

	require.GreaterOrEqual(t, panel.maxInFlight.Load(), int32(2), "流量切换并发认领应在锁外并行调用面板")
	activeWorkers := 0
	for i := range workerHits {
		if workerHits[i].Load() > 0 {
			activeWorkers++
		}
	}
	require.GreaterOrEqual(t, activeWorkers, 2, "流量任务应被多个并发 Worker 均匀分担")

	var untouchedDeleted int64
	require.NoError(t, db.Table("blade_vpn_subscription").
		Where("id IN ? AND traffic_state = ? AND lease_token = 0", deletedIDs, trafficPrepared).
		Count(&untouchedDeleted).Error)
	require.Equal(t, int64(totalDeleted), untouchedDeleted)
}
