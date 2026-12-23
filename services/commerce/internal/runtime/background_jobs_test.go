// Package runtime 验证商城后台周期任务的开关门控、SQLite 回退调度与生命周期优雅停机。
package runtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/health"
	"github.com/go-blade/pkg/lifecycle"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/go-blade/services/commerce/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type noopDirectoryClient struct{}

func (noopDirectoryClient) ListCommerceUsers(context.Context, *systemv1.ListCommerceUsersRequest, ...grpc.CallOption) (*systemv1.ListCommerceUsersResponse, error) {
	return &systemv1.ListCommerceUsersResponse{}, nil
}

type noopRefundNotifier struct{}

func (noopRefundNotifier) NotifyRefundPending(context.Context, snowflake.ID, *commercev1.AdminRechargeOrder, *commercev1.RechargeRefund) {
}

func (noopRefundNotifier) NotifyRefundResolved(context.Context, snowflake.ID, snowflake.ID, snowflake.ID, int64, int64, string, int64, string, string) {
}

func (noopRefundNotifier) NotifyManualConfirmRequired(context.Context, snowflake.ID, *commercev1.AdminRechargeOrder, *commercev1.RechargeRefund) {
}

func (noopRefundNotifier) NotifyManualRefundResolved(context.Context, snowflake.ID, snowflake.ID, snowflake.ID, int64, int64, string, int64, string) {
}

func testCommerceBackgroundFixture(t *testing.T, bg config.BackgroundJobsConfig) (*svc.ServiceContext, CommercePeriodicServices) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	keyring, err := configuration.NewKeyring("k1", map[string]string{"k1": key})
	require.NoError(t, err)

	cfg := config.Config{
		OperatingTenantID: "shop",
		BackgroundJobs:    bg,
	}
	s := &svc.ServiceContext{
		Config: cfg,
		DB:     db,
		Health: health.NewChecker(),
		UserDirectory: asset.UserDirectory{
			Client:         noopDirectoryClient{},
			BackgroundSync: true,
		},
		Payment: configuration.Service{
			DB:       db,
			Tenant:   "shop",
			Keys:     keyring,
			Supports: channel.Supports,
		},
		RefundNotifier: noopRefundNotifier{},
	}
	services := CommercePeriodicServices{
		Accounts: asset.Service{DB: db, Tenant: "shop", Directory: s.UserDirectory},
		Payments: recharge.Service{Configuration: s.Payment, RefundNotifier: s.RefundNotifier},
	}
	return s, services
}

// TestStartCommerceBackgroundJobs_DisabledFlagsRegisterNothing 验证 BackgroundJobs 开关关闭时不注册任何本地或周期触发。
func TestStartCommerceBackgroundJobs_DisabledFlagsRegisterNothing(t *testing.T) {
	disabled := false
	s, services := testCommerceBackgroundFixture(t, config.BackgroundJobsConfig{
		UserAccountSyncEnabled:        &disabled,
		ReconciliationEnabled:         &disabled,
		RefundNotifyCompensateEnabled: &disabled,
	})

	require.False(t, HasEnabledCommerceBackgroundJobs(s, services))

	lc := lifecycle.NewManager()
	jobs, err := StartCommerceBackgroundJobs(context.Background(), s, services, nil, lc)
	require.NoError(t, err)
	require.Nil(t, jobs.River)
	require.Nil(t, jobs.Fallback)
	require.Empty(t, jobs.Registered)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, lc.Shutdown(shutdownCtx))
}

// TestStartCommerceBackgroundJobs_SelectiveFallbackSwitchesAndGracefulStop 验证三项开关可独立控制并接入优雅停机。
func TestStartCommerceBackgroundJobs_SelectiveFallbackSwitchesAndGracefulStop(t *testing.T) {
	enabled := true
	disabled := false

	cases := []struct {
		name string
		bg   config.BackgroundJobsConfig
		want []string
	}{
		{
			name: "all_enabled_by_default",
			bg: config.BackgroundJobsConfig{
				UserAccountSyncIntervalSeconds:        3600,
				ReconciliationIntervalSeconds:         3600,
				RefundNotifyCompensateIntervalSeconds: 3600,
			},
			want: []string{
				recharge.PaymentReconcileTaskName,
				recharge.RefundNotifyCompensateTaskName,
				asset.UserAccountSyncTaskName,
			},
		},
		{
			name: "only_reconcile_enabled",
			bg: config.BackgroundJobsConfig{
				ReconciliationEnabled:         &enabled,
				ReconciliationIntervalSeconds: 3600,
				RefundNotifyCompensateEnabled: &disabled,
				UserAccountSyncEnabled:        &disabled,
			},
			want: []string{recharge.PaymentReconcileTaskName},
		},
		{
			name: "only_refund_notify_enabled",
			bg: config.BackgroundJobsConfig{
				ReconciliationEnabled:                 &disabled,
				RefundNotifyCompensateEnabled:         &enabled,
				RefundNotifyCompensateIntervalSeconds: 3600,
				UserAccountSyncEnabled:                &disabled,
			},
			want: []string{recharge.RefundNotifyCompensateTaskName},
		},
		{
			name: "only_user_sync_enabled",
			bg: config.BackgroundJobsConfig{
				ReconciliationEnabled:          &disabled,
				RefundNotifyCompensateEnabled:  &disabled,
				UserAccountSyncEnabled:         &enabled,
				UserAccountSyncIntervalSeconds: 3600,
			},
			want: []string{asset.UserAccountSyncTaskName},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, services := testCommerceBackgroundFixture(t, tc.bg)
			require.True(t, HasEnabledCommerceBackgroundJobs(s, services))

			lc := lifecycle.NewManager()
			jobs, err := StartCommerceBackgroundJobs(context.Background(), s, services, nil, lc)
			require.NoError(t, err)
			require.Nil(t, jobs.River)
			require.NotNil(t, jobs.Fallback)
			require.Equal(t, tc.want, jobs.Registered)

			shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			require.NoError(t, lc.Shutdown(shutdownCtx))
		})
	}
}

// TestStartCommerceBackgroundJobs_OptInOutboxCleanupOnly 验证仅显式启用 OutboxCleanup 时可独立激活调度且默认保持关闭。
func TestStartCommerceBackgroundJobs_OptInOutboxCleanupOnly(t *testing.T) {
	require.Equal(t, "commerce_outbox_cleanup", (OutboxCleanupArgs{}).Kind())

	disabled := false
	enabled := true
	s, services := testCommerceBackgroundFixture(t, config.BackgroundJobsConfig{
		UserAccountSyncEnabled:        &disabled,
		ReconciliationEnabled:         &disabled,
		RefundNotifyCompensateEnabled: &disabled,
	})
	// 零配置下 OutboxCleanup 默认关闭。
	require.False(t, s.Config.OutboxCleanup.IsEnabled())
	require.False(t, HasEnabledCommerceBackgroundJobs(s, services))

	// 显式开启 OutboxCleanup（即使其他三类周期任务均关闭），应单独激活。
	s.Config.OutboxCleanup = config.OutboxCleanupConfig{
		Enabled:         &enabled,
		IntervalSeconds: 3600,
	}
	require.True(t, HasEnabledCommerceBackgroundJobs(s, services))

	lc := lifecycle.NewManager()
	jobs, err := StartCommerceBackgroundJobs(context.Background(), s, services, nil, lc)
	require.NoError(t, err)
	require.Nil(t, jobs.River)
	require.NotNil(t, jobs.Fallback)
	require.Equal(t, []string{OutboxCleanupTaskName}, jobs.Registered)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, lc.Shutdown(shutdownCtx))
}

type unifiedNoopRefundNotifier struct{ noopRefundNotifier }

func (unifiedNoopRefundNotifier) UsesUnifiedNotification() bool { return true }

// TestRefundNotifyCompensateConvergesWithUnifiedNotification 验证 DispatchEvent 仍为直调 RPC（无本地 Outbox）时，
// 无论是否启用统一通知中台均默认保持 24h 补偿开启；仅在显式配置 RefundNotifyCompensateEnabled: false 时关闭。
func TestRefundNotifyCompensateConvergesWithUnifiedNotification(t *testing.T) {
	disabled := false

	// 1. 统一通知启用且未显式配置 RefundNotifyCompensateEnabled -> 默认保持开启（防 desk 重启丢单）。
	s1, services1 := testCommerceBackgroundFixture(t, config.BackgroundJobsConfig{
		ReconciliationEnabled:  &disabled,
		UserAccountSyncEnabled: &disabled,
	})
	services1.Payments.RefundNotifier = unifiedNoopRefundNotifier{}
	require.True(t, shouldRunRefundNotifyCompensate(s1, services1))
	require.True(t, HasEnabledCommerceBackgroundJobs(s1, services1))

	// 2. 统一通知启用且显式配置 RefundNotifyCompensateEnabled: false -> 允许关闭。
	s2, services2 := testCommerceBackgroundFixture(t, config.BackgroundJobsConfig{
		ReconciliationEnabled:         &disabled,
		UserAccountSyncEnabled:        &disabled,
		RefundNotifyCompensateEnabled: &disabled,
	})
	services2.Payments.RefundNotifier = unifiedNoopRefundNotifier{}
	require.False(t, shouldRunRefundNotifyCompensate(s2, services2))
	require.False(t, HasEnabledCommerceBackgroundJobs(s2, services2))

	// 3. 回退旧路径且未显式配置 -> 保持默认开启兼容。
	s3, services3 := testCommerceBackgroundFixture(t, config.BackgroundJobsConfig{
		ReconciliationEnabled:  &disabled,
		UserAccountSyncEnabled: &disabled,
	})
	require.True(t, shouldRunRefundNotifyCompensate(s3, services3))
}
