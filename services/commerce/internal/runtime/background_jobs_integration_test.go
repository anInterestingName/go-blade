//go:build integration

// Package runtime 在真实 PostgreSQL 18 上验证商城 river_commerce 与 river_auth 多实例单 Leader 隔离及停机取消。
package runtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/job"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/svc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type integrationUserDirClient struct {
	calls atomic.Int32
	users []*systemv1.CommerceUser
}

func (c *integrationUserDirClient) ListCommerceUsers(_ context.Context, req *systemv1.ListCommerceUsersRequest, _ ...grpc.CallOption) (*systemv1.ListCommerceUsersResponse, error) {
	c.calls.Add(1)
	out := &systemv1.ListCommerceUsersResponse{}
	for _, u := range c.users {
		if u.GetId() > req.GetAfterId() {
			out.Users = append(out.Users, u)
		}
	}
	return out, nil
}

type integrationRefundNotifier struct {
	mu           sync.Mutex
	pendingCalls []snowflake.ID
}

func (n *integrationRefundNotifier) NotifyRefundPending(_ context.Context, refundID snowflake.ID, _ *commercev1.AdminRechargeOrder, _ *commercev1.RechargeRefund) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pendingCalls = append(n.pendingCalls, refundID)
}

func (n *integrationRefundNotifier) NotifyRefundResolved(context.Context, snowflake.ID, snowflake.ID, snowflake.ID, int64, int64, string, int64, string, string) {
}

func (n *integrationRefundNotifier) NotifyManualConfirmRequired(context.Context, snowflake.ID, *commercev1.AdminRechargeOrder, *commercev1.RechargeRefund) {
}

func (n *integrationRefundNotifier) NotifyManualRefundResolved(context.Context, snowflake.ID, snowflake.ID, snowflake.ID, int64, int64, string, int64, string) {
}

func (n *integrationRefundNotifier) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.pendingCalls)
}

type integrationBillAdapter struct {
	channel.Adapter
	tradeBillFn func(ctx context.Context, day time.Time) ([]byte, error)
}

func (a integrationBillAdapter) TradeBill(ctx context.Context, day time.Time) ([]byte, error) {
	if a.tradeBillFn != nil {
		return a.tradeBillFn(ctx, day)
	}
	return nil, nil
}

type integrationAuthProbeArgs struct{}

func (integrationAuthProbeArgs) Kind() string {
	return "auth_cross_schema_probe"
}

func openIsolatedCommerceRiverPG(t *testing.T) (*gorm.DB, database.Config, *pgxpool.Pool) {
	t.Helper()
	root := os.Getenv("COMMERCE_TEST_REPO")
	if root == "" {
		root = filepath.Join("..", "..", "..", "..")
	}
	db := testkit.PostgreSQLDatabase(t, filepath.Join(root, "deploy", "sql", "postgresql", "migrations"))
	dsn := db.Dialector.(*postgres.Dialector).DSN
	dbCfg := database.Config{
		Driver:   database.DriverPostgres,
		DSN:      dsn,
		LogLevel: "silent",
	}
	adminPool, err := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
	require.NoError(t, err)
	t.Cleanup(adminPool.Close)

	require.NoError(t, job.MigrateRiverSchemas(t.Context(), adminPool, job.RiverSchemaAuth, job.RiverSchemaCommerce))
	return db, dbCfg, adminPool
}

func seedActiveTestMerchant(t *testing.T, cfgSvc configuration.Service) string {
	t.Helper()
	adminCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), cfgSvc.Tenant), &jwt.BladeClaims{
		TenantID: cfgSvc.Tenant, UserID: 9001, DeptID: 8,
	})
	req := &commercev1.SavePaymentMerchantRequest{
		Channel: channel.WeChat, Name: "river-test-wx", MerchantRef: "mch_river_01", AppRef: "app_river_01", Revision: "0",
		AllowRefund: true, AllowUserRefund: true,
	}
	m, err := cfgSvc.SavePaymentMerchant(adminCtx, req)
	require.NoError(t, err)
	m, err = cfgSvc.ReplacePaymentCredential(adminCtx, &commercev1.ReplacePaymentCredentialRequest{
		Id: m.Id, Revision: m.Revision, CredentialFields: map[string]string{"private_key": "simulated"},
	})
	require.NoError(t, err)
	req.Id, req.Revision, req.Enabled = m.Id, m.Revision, true
	m, err = cfgSvc.SavePaymentMerchant(adminCtx, req)
	require.NoError(t, err)
	return m.Id
}

// TestIntegrationCommerceAndAuthRiver_MultiReplicaSingleLeaderIsolation 验证 auth（river_auth）与 commerce（river_commerce）
// 多实例并发启动时，各自仅由本 Schema Leader 触发一次周期作业且跨 Schema 互不阻塞。
func TestIntegrationCommerceAndAuthRiver_MultiReplicaSingleLeaderIsolation(t *testing.T) {
	db, dbCfg, adminPool := openIsolatedCommerceRiverPG(t)

	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	keyring, err := configuration.NewKeyring("k1", map[string]string{"k1": key})
	require.NoError(t, err)

	cfgSvc := configuration.Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keyring,
		Supports:            channel.Supports,
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}
	merchantIDStr := seedActiveTestMerchant(t, cfgSvc)
	merchantIDRaw, err := strconv.ParseInt(merchantIDStr, 10, 64)
	require.NoError(t, err)
	merchantID := snowflake.ID(merchantIDRaw)

	// 准备一笔 24 小时内 PENDING_REVIEW 的用户退款单，用于验证 commerce_refund_notify_compensate 单次补发通知。
	now := domain.Now()
	accountID := snowflake.ID(71001)
	rechargeID := snowflake.ID(72001)
	paymentID := snowflake.ID(73001)
	refundID := snowflake.ID(74001)
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(map[string]any{
		"id": accountID, "owner_id": 8801, "owner_dept_id": 8, "asset_type": "POINTS",
		"available": 0, "lock_version": 1, "state_revision": 1, "tenant_id": "shop",
		"create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": rechargeID, "buyer_id": 8801, "buyer_dept_id": 8, "account_id": accountID,
		"request_id": "req-river-commerce-001", "request_hash": bytes.Repeat([]byte{1}, 32),
		"pricing_mode": "PACKAGE", "package_id": snowflake.ID(70001), "package_revision": 1, "package_name": "测试包",
		"amount_fen": 1000, "original_amount_fen": 1000, "currency": channel.CNY, "points": 100,
		"credit_state": "CREDITED", "tenant_id": "shop",
		"create_time": now.Add(-10 * time.Minute), "update_time": now.Add(-10 * time.Minute), "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": paymentID, "recharge_id": rechargeID, "merchant_id": merchantID, "channel": channel.WeChat,
		"merchant_revision": 1, "credential_version": 1, "method": channel.WeChat, "terminal": "WEB",
		"merchant_order_no": "ORDRIVERCOMM001", "channel_trade_no": "TRRIVERCOMM001",
		"state": "PAID", "paid_at": now.Add(-10 * time.Minute), "expires_at": now.Add(time.Hour),
		"tenant_id": "shop", "create_time": now.Add(-10 * time.Minute), "update_time": now.Add(-10 * time.Minute),
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id": refundID, "payment_id": paymentID, "merchant_id": merchantID,
		"request_id": "ref-river-commerce-001", "reason": "误购", "merchant_refund_no": "REFRIVERCOMM001",
		"state": "PENDING_REVIEW", "initiator_type": "USER", "hold_mode": "NONE", "revision": 1,
		"tenant_id": "shop", "create_user": 8801, "create_time": now.Add(-5 * time.Minute),
		"update_user": 8801, "update_time": now.Add(-5 * time.Minute),
	}).Error)

	userDir := &integrationUserDirClient{
		users: []*systemv1.CommerceUser{
			{Id: 9101, DeptId: 11, Account: "sync_u1", Name: "同步一", Status: 1},
			{Id: 9102, DeptId: 12, Account: "sync_u2", Name: "同步二", Status: 1},
		},
	}
	notifier := &integrationRefundNotifier{}
	var tradeBillCalls atomic.Int32
	reconcileHolding := make(chan struct{})
	releaseCommerceHold := make(chan struct{})
	var holdOnce sync.Once

	newCommerceReplica := func() (*lifecycle.Manager, *pgxpool.Pool) {
		pool, pErr := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
		require.NoError(t, pErr)

		s := &svc.ServiceContext{
			Config: config.Config{
				OperatingTenantID: "shop",
				BackgroundJobs: config.BackgroundJobsConfig{
					UserAccountSyncIntervalSeconds:        3600,
					ReconciliationIntervalSeconds:         3600,
					RefundNotifyCompensateIntervalSeconds: 3600,
					RiverSchema:                           job.RiverSchemaCommerce,
					RiverMaxWorkers:                       4,
				},
			},
			DB:     db,
			Health: health.NewChecker(),
			UserDirectory: asset.UserDirectory{
				Client:         userDir,
				BackgroundSync: true,
			},
			Payment:        cfgSvc,
			RefundNotifier: notifier,
		}
		payments := recharge.Service{
			Configuration:  cfgSvc,
			RefundNotifier: notifier,
			NewAdapter: func(channel.Merchant) (channel.Adapter, error) {
				return integrationBillAdapter{
					tradeBillFn: func(ctx context.Context, _ time.Time) ([]byte, error) {
						tradeBillCalls.Add(1)
						holdOnce.Do(func() { close(reconcileHolding) })
						select {
						case <-releaseCommerceHold:
							return nil, nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					},
				}, nil
			},
		}
		services := CommercePeriodicServices{
			Accounts: asset.Service{DB: db, Tenant: "shop", Directory: s.UserDirectory},
			Payments: payments,
		}
		lc := lifecycle.NewManager()
		lc.Register("commerce-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
			pool.Close()
			return nil
		})
		jobs, startErr := StartCommerceBackgroundJobs(
			t.Context(),
			s,
			services,
			pool,
			lc,
			WithCommerceRiverTestOnly(true),
			WithCommerceRiverMetrics(metrics.NewCollector()),
			WithCommerceRiverFetchTimings(20*time.Millisecond, 50*time.Millisecond),
		)
		require.NoError(t, startErr)
		require.NotNil(t, jobs.River)
		require.ElementsMatch(t, []string{
			recharge.PaymentReconcileRiverKind,
			recharge.RefundNotifyCompensateRiverKind,
			asset.UserAccountSyncRiverKind,
		}, jobs.Registered)
		return lc, pool
	}

	// 启动 2 个 commerce 副本共享 river_commerce。
	commerceLC1, commercePool1 := newCommerceReplica()
	defer func() {
		_ = commerceLC1.Shutdown(context.Background())
		commercePool1.Close()
	}()
	commerceLC2, commercePool2 := newCommerceReplica()
	defer func() {
		_ = commerceLC2.Shutdown(context.Background())
		commercePool2.Close()
	}()

	// 等待 commerce 对账作业进入在途阻塞态，再并发启动 2 个 auth 副本共享 river_auth，验证跨 Schema 互不阻塞。
	select {
	case <-reconcileHolding:
	case <-time.After(10 * time.Second):
		t.Fatal("commerce_payment_reconcile did not start in time")
	}

	var authExecs atomic.Int32
	startAuthSchemaReplica := func() (*job.RiverRuntime, *pgxpool.Pool) {
		pool, pErr := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
		require.NoError(t, pErr)
		rt, rtErr := job.NewRiverRuntime(pool, job.RiverRuntimeConfig{
			Schema:            job.RiverSchemaAuth,
			ServiceName:       "auth",
			FetchCooldown:     20 * time.Millisecond,
			FetchPollInterval: 50 * time.Millisecond,
			Metrics:           metrics.NewCollector(),
			TestOnly:          true,
		})
		require.NoError(t, rtErr)
		require.NoError(t, job.AddRiverTask[integrationAuthProbeArgs](rt, func(context.Context) error {
			authExecs.Add(1)
			return nil
		}, 10*time.Second))
		require.NoError(t, rt.AddPeriodicInterval(time.Hour, func() (river.JobArgs, *river.InsertOpts) {
			return integrationAuthProbeArgs{}, &river.InsertOpts{
				MaxAttempts: 2,
				UniqueOpts:  river.UniqueOpts{ByPeriod: time.Hour, ByQueue: true},
			}
		}, &job.PeriodicJobOptions{
			ID:         "auth_cross_schema_probe",
			RunOnStart: true,
		}))
		require.NoError(t, rt.Start(t.Context()))
		return rt, pool
	}

	authRT1, authPool1 := startAuthSchemaReplica()
	defer func() {
		_ = authRT1.StopAndCancel(context.Background())
		authPool1.Close()
	}()
	authRT2, authPool2 := startAuthSchemaReplica()
	defer func() {
		_ = authRT2.StopAndCancel(context.Background())
		authPool2.Close()
	}()

	// 当 commerce_payment_reconcile 仍被阻滞在途时，river_auth 必须独立选主并完成一次周期作业。
	require.Eventually(t, func() bool {
		var completed int
		_ = adminPool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_auth.river_job WHERE kind = 'auth_cross_schema_probe' AND state = 'completed'`).
			Scan(&completed)
		return completed == 1 && authExecs.Load() == 1
	}, 10*time.Second, 50*time.Millisecond, "river_auth 应独立于 river_commerce 完成一次周期作业")

	// 放行 commerce 对账并等待三类商城周期任务全部完成。
	close(releaseCommerceHold)
	require.Eventually(t, func() bool {
		var completed int
		_ = adminPool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_commerce.river_job WHERE state = 'completed'`).
			Scan(&completed)
		return completed == 3
	}, 10*time.Second, 50*time.Millisecond, "river_commerce 三类周期任务均应完成一次")

	// 短暂观察窗口，确认多副本无二次重复触发。
	time.Sleep(400 * time.Millisecond)

	for _, kind := range []string{
		recharge.PaymentReconcileRiverKind,
		recharge.RefundNotifyCompensateRiverKind,
		asset.UserAccountSyncRiverKind,
	} {
		var total int
		require.NoError(t, adminPool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_commerce.river_job WHERE kind = $1`, kind).Scan(&total))
		require.Equal(t, 1, total, "river_commerce 多副本下周期任务 %s 应仅触发一次", kind)
	}

	var authTotal int
	require.NoError(t, adminPool.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM river_auth.river_job WHERE kind = 'auth_cross_schema_probe'`).Scan(&authTotal))
	require.Equal(t, 1, authTotal, "river_auth 多副本下周期任务应仅触发一次")
	require.EqualValues(t, 1, authExecs.Load())

	// 校验真实业务副作用：账户同步一次（2 个用户入库）、通知补偿一次、支付对账一次（两天账单各查一次）。
	require.EqualValues(t, 1, userDir.calls.Load())
	var syncedAccounts int64
	require.NoError(t, db.Table("blade_commerce_asset_account").
		Where("tenant_id = ? AND owner_id IN ?", "shop", []int64{9101, 9102}).
		Count(&syncedAccounts).Error)
	require.EqualValues(t, 2, syncedAccounts)
	require.Equal(t, 1, notifier.count())
	require.EqualValues(t, 2, tradeBillCalls.Load())
}

// TestIntegrationCommerceRiver_StopAndCancelInFlightReconciliation 验证 lifecycle 停机时 StopAndCancel 能在预算内取消在途支付对账，随后安全关闭 PGX 连接池。
func TestIntegrationCommerceRiver_StopAndCancelInFlightReconciliation(t *testing.T) {
	db, dbCfg, _ := openIsolatedCommerceRiverPG(t)

	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32))
	keyring, err := configuration.NewKeyring("k1", map[string]string{"k1": key})
	require.NoError(t, err)

	cfgSvc := configuration.Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                keyring,
		Supports:            channel.Supports,
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}
	_ = seedActiveTestMerchant(t, cfgSvc)

	started := make(chan struct{})
	cancelled := make(chan error, 1)
	var startOnce sync.Once

	pool, err := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
	require.NoError(t, err)
	defer pool.Close()

	disabled := false
	s := &svc.ServiceContext{
		Config: config.Config{
			OperatingTenantID: "shop",
			BackgroundJobs: config.BackgroundJobsConfig{
				ReconciliationIntervalSeconds: 3600,
				RefundNotifyCompensateEnabled: &disabled,
				UserAccountSyncEnabled:        &disabled,
				RiverSchema:                   job.RiverSchemaCommerce,
			},
		},
		DB:      db,
		Health:  health.NewChecker(),
		Payment: cfgSvc,
	}
	services := CommercePeriodicServices{
		Payments: recharge.Service{
			Configuration: cfgSvc,
			NewAdapter: func(channel.Merchant) (channel.Adapter, error) {
				return integrationBillAdapter{
					tradeBillFn: func(ctx context.Context, _ time.Time) ([]byte, error) {
						startOnce.Do(func() { close(started) })
						<-ctx.Done()
						select {
						case cancelled <- ctx.Err():
						default:
						}
						return nil, ctx.Err()
					},
				}, nil
			},
		},
	}

	var poolClosed atomic.Bool
	lc := lifecycle.NewManager()
	lc.Register("commerce-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
		pool.Close()
		poolClosed.Store(true)
		return nil
	})

	jobs, err := StartCommerceBackgroundJobs(
		t.Context(),
		s,
		services,
		pool,
		lc,
		WithCommerceRiverTestOnly(true),
		WithCommerceRiverMetrics(metrics.NewCollector()),
		WithCommerceRiverFetchTimings(20*time.Millisecond, 50*time.Millisecond),
	)
	require.NoError(t, err)
	require.NotNil(t, jobs.River)
	require.Equal(t, []string{recharge.PaymentReconcileRiverKind}, jobs.Registered)

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("in-flight payment reconciliation did not start in time")
	}

	shutdownStart := time.Now()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, lc.Shutdown(shutdownCtx))
	require.Less(t, time.Since(shutdownStart), 4*time.Second, "StopAndCancel 应在预算内迅速结束")

	select {
	case err := <-cancelled:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight reconciliation did not observe context cancellation")
	}
	require.True(t, poolClosed.Load(), "PhaseObservability 阶段应关闭独立 PGX 连接池")
}

func readCommerceBacklogGauge(t *testing.T, collector *metrics.Collector, service, queue, state string) float64 {
	t.Helper()
	families, err := collector.Registry.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() != "blade_job_backlog_items" {
			continue
		}
		for _, m := range fam.GetMetric() {
			labels := make(map[string]string, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["service"] == service && labels["queue"] == queue && labels["state"] == state {
				return m.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("blade_job_backlog_items metric not found for service=%q queue=%q state=%q", service, queue, state)
	return 0
}

// TestIntegrationCommerceRiver_OptInOutboxCleanupAndDefaultDisabled 在真实 PostgreSQL 18（含 000025 与 river_commerce）上验证：
// 1. 默认 OutboxCleanup.Enabled=false 时不注册 commerce_outbox_cleanup；
// 2. 独立库模式显式开启 OutboxCleanup 后，即使其他三类商城周期任务关闭，多副本共享 river_commerce 仅单 Leader 触发一次清理并上报死信指标。
func TestIntegrationCommerceRiver_OptInOutboxCleanupAndDefaultDisabled(t *testing.T) {
	db, dbCfg, adminPool := openIsolatedCommerceRiverPG(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	rows := []mq.OutboxRecord{
		{ID: snowflake.ID(9101), TenantID: "shop", Topic: "commerce.sent.old", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusSent, NextRetryAt: now.Add(-10 * 24 * time.Hour), CreatedAt: now.Add(-10 * 24 * time.Hour), UpdatedAt: now.Add(-10 * 24 * time.Hour)},
		{ID: snowflake.ID(9102), TenantID: "shop", Topic: "commerce.sent.fresh", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusSent, NextRetryAt: now.Add(-1 * 24 * time.Hour), CreatedAt: now.Add(-1 * 24 * time.Hour), UpdatedAt: now.Add(-1 * 24 * time.Hour)},
		{ID: snowflake.ID(9103), TenantID: "shop", Topic: "commerce.dlq.keep", Payload: `{}`, Headers: `{}`, Status: mq.OutboxStatusFailed, RetryCount: 5, MaxRetries: 5, NextRetryAt: now.Add(-10 * 24 * time.Hour), CreatedAt: now.Add(-10 * 24 * time.Hour), UpdatedAt: now.Add(-10 * 24 * time.Hour)},
	}
	for _, r := range rows {
		require.NoError(t, db.Table((mq.OutboxRecord{}).TableName()).Create(&r).Error)
	}

	disabled := false
	enabled := true
	// 1. 默认 OutboxCleanup.Enabled=false 且其他三类关闭时不启动 River。
	offSvc := &svc.ServiceContext{
		Config: config.Config{
			OperatingTenantID: "shop",
			BackgroundJobs: config.BackgroundJobsConfig{
				UserAccountSyncEnabled:        &disabled,
				ReconciliationEnabled:         &disabled,
				RefundNotifyCompensateEnabled: &disabled,
			},
		},
		DB:     db,
		Health: health.NewChecker(),
	}
	require.False(t, HasEnabledCommerceBackgroundJobs(offSvc, CommercePeriodicServices{}))
	lcOff := lifecycle.NewManager()
	jobsOff, err := StartCommerceBackgroundJobs(t.Context(), offSvc, CommercePeriodicServices{}, adminPool, lcOff)
	require.NoError(t, err)
	require.Nil(t, jobsOff.River)
	require.Empty(t, jobsOff.Registered)
	require.NoError(t, lcOff.Shutdown(context.Background()))

	// 2. 显式开启 OutboxCleanup，启动 2 个 commerce 副本共享 river_commerce。
	collector := metrics.NewCollector()
	startReplica := func() *lifecycle.Manager {
		pool, pErr := database.OpenPGXPool(t.Context(), dbCfg, database.WithPGXMaxConns(4), database.WithPGXMinConns(1))
		require.NoError(t, pErr)
		s := &svc.ServiceContext{
			Config: config.Config{
				OperatingTenantID: "shop",
				BackgroundJobs: config.BackgroundJobsConfig{
					UserAccountSyncEnabled:        &disabled,
					ReconciliationEnabled:         &disabled,
					RefundNotifyCompensateEnabled: &disabled,
					RiverSchema:                   job.RiverSchemaCommerce,
					RiverMaxWorkers:               2,
				},
				OutboxCleanup: config.OutboxCleanupConfig{
					Enabled:         &enabled,
					IntervalSeconds: 3600,
				},
			},
			DB:     db,
			Health: health.NewChecker(),
		}
		require.True(t, HasEnabledCommerceBackgroundJobs(s, CommercePeriodicServices{}))
		lc := lifecycle.NewManager()
		lc.Register("commerce-river-pgx-pool-close", lifecycle.PhaseObservability, func(context.Context) error {
			pool.Close()
			return nil
		})
		jobs, startErr := StartCommerceBackgroundJobs(
			t.Context(),
			s,
			CommercePeriodicServices{},
			pool,
			lc,
			WithCommerceRiverTestOnly(true),
			WithCommerceRiverMetrics(collector),
			WithCommerceRiverFetchTimings(20*time.Millisecond, 50*time.Millisecond),
			WithCommerceCleanerClock(func() time.Time { return now }),
		)
		require.NoError(t, startErr)
		require.NotNil(t, jobs.River)
		require.Equal(t, []string{OutboxCleanupRiverKind}, jobs.Registered)
		t.Cleanup(func() {
			_ = lc.Shutdown(context.Background())
			pool.Close()
		})
		return lc
	}

	lc1 := startReplica()
	lc2 := startReplica()

	require.Eventually(t, func() bool {
		var completed int
		_ = adminPool.QueryRow(t.Context(),
			`SELECT COUNT(*) FROM river_commerce.river_job WHERE kind = $1 AND state = 'completed'`,
			OutboxCleanupRiverKind).Scan(&completed)
		return completed == 1
	}, 10*time.Second, 50*time.Millisecond)

	time.Sleep(300 * time.Millisecond)

	var totalJobs int
	require.NoError(t, adminPool.QueryRow(t.Context(),
		`SELECT COUNT(*) FROM river_commerce.river_job WHERE kind = $1`, OutboxCleanupRiverKind).Scan(&totalJobs))
	require.Equal(t, 1, totalJobs, "river_commerce 多副本仅应触发一次 commerce_outbox_cleanup")

	var remainingIDs []int64
	require.NoError(t, db.Table((mq.OutboxRecord{}).TableName()).Order("id ASC").Pluck("id", &remainingIDs).Error)
	require.Equal(t, []int64{9102, 9103}, remainingIDs)
	require.Equal(t, float64(1), readCommerceBacklogGauge(t, collector, ServiceName, mq.OutboxBacklogQueueLabel, mq.OutboxBacklogStateDeadLetter))

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, lc1.Shutdown(stopCtx))
	require.NoError(t, lc2.Shutdown(stopCtx))
}
