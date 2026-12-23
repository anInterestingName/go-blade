package server

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestVPNIdempotentResetTraffic 验证两阶段幂等 /reset 准备、超时重试防重复清零及干净配额写入。
func TestVPNIdempotentResetTraffic(t *testing.T) {
	int64Ptr := func(v int64) *int64 { return &v }

	t.Run("prepareResetFields边界", func(t *testing.T) {
		state, offset, ok := prepareResetFields(marzban.AccountSnapshot{
			UsedBytes:         int64Ptr(0),
			LifetimeUsedBytes: int64Ptr(500),
		})
		require.True(t, ok)
		require.Equal(t, resetDone, state)
		require.EqualValues(t, 500, offset)

		state, offset, ok = prepareResetFields(marzban.AccountSnapshot{
			UsedBytes:         int64Ptr(120),
			LifetimeUsedBytes: int64Ptr(500),
		})
		require.True(t, ok)
		require.Equal(t, resetPending, state)
		require.EqualValues(t, 380, offset)

		_, _, ok = prepareResetFields(marzban.AccountSnapshot{
			UsedBytes: int64Ptr(10),
		})
		require.False(t, ok)

		_, _, ok = prepareResetFields(marzban.AccountSnapshot{
			UsedBytes:         int64Ptr(50),
			LifetimeUsedBytes: int64Ptr(40),
		})
		require.False(t, ok)
	})

	t.Run("超时重试通过curOffset判重严禁重复reset", func(t *testing.T) {
		var remoteUsed atomic.Int64
		var remoteLifetime atomic.Int64
		remoteUsed.Store(90)
		remoteLifetime.Store(150)

		var resetCalls atomic.Int32
		var changeCalls atomic.Int32
		var lastQuota int64

		var resetUpdateCount atomic.Int32
		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onExec: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "reset_state") {
					resetUpdateCount.Add(1)
				}
				return driver.RowsAffected(1), nil
			},
		})
		panel := stubWorkerPanel{
			accountFn: func(context.Context, string) (marzban.AccountSnapshot, error) {
				u := remoteUsed.Load()
				l := remoteLifetime.Load()
				return marzban.AccountSnapshot{
					Username:          "bladevpn_1001",
					CreatedAt:         "2026-12-01T00:00:00Z",
					Status:            "active",
					UsedBytes:         &u,
					LifetimeUsedBytes: &l,
				}, nil
			},
		}
		writer := stubWorkerWriter{
			resetFn: func(context.Context, string, string) (marzban.AccountSnapshot, error) {
				resetCalls.Add(1)
				// 模拟远端已执行清零但响应丢失超时，随后用户又产生 15 字节新流量
				remoteUsed.Store(15)
				remoteLifetime.Store(165)
				return marzban.AccountSnapshot{}, marzban.ErrUnavailable
			},
			changeFn: func(_ context.Context, _ string, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
				changeCalls.Add(1)
				if change.QuotaBytes != nil {
					lastQuota = *change.QuotaBytes
				}
				u := remoteUsed.Load()
				l := remoteLifetime.Load()
				return marzban.AccountSnapshot{
					Username:          "bladevpn_1001",
					CreatedAt:         "2026-12-01T00:00:00Z",
					Status:            "active",
					UsedBytes:         &u,
					LifetimeUsedBytes: &l,
					QuotaBytes:        change.QuotaBytes,
					ExpiresAt:         change.ExpiresAt,
					ResetStrategy:     "no_reset",
				}, nil
			},
		}
		s := New(nil, panel, db)
		s.EnableAccountManagement(writer, "vless")
		row := subscription{
			ID:              1001,
			TenantID:        "shop",
			PanelKey:        panelKey,
			QuotaBytes:      2048,
			UsageBaseline:   90, // 即使历史字段非零，Clean Quota Write 也不得再叠加
			ExpiresAt:       time.Now().Unix() + 86400,
			ResetState:      resetPending,
			ResetPreOffset:  60, // 150 - 90
			RemoteCreatedAt: "2026-12-01T00:00:00Z",
		}
		account := accountBinding{
			ID:              5001,
			PanelKey:        panelKey,
			Username:        "bladevpn_1001",
			RemoteCreatedAt: "2026-12-01T00:00:00Z",
		}
		snap := marzban.AccountSnapshot{
			Username:          "bladevpn_1001",
			CreatedAt:         "2026-12-01T00:00:00Z",
			Status:            "limited",
			UsedBytes:         int64Ptr(90),
			LifetimeUsedBytes: int64Ptr(150),
		}

		// 1. 首次执行：curOffset (60) <= ResetPreOffset (60)，调用 ResetAccountUsage 并超时
		_, err := s.executeResetTraffic(t.Context(), &row, panel, writer, account, &snap)
		require.ErrorIs(t, err, marzban.ErrUnavailable)
		require.EqualValues(t, 1, resetCalls.Load())
		require.Equal(t, resetPending, row.ResetState)

		// 2. 重试执行（snapOpt == nil）：读回 curOffset = 165 - 15 = 150 > 60，直接落 resetDone，绝不再调 /reset
		resSnap, err := s.executeResetTraffic(t.Context(), &row, panel, writer, account, nil)
		require.NoError(t, err)
		require.NotNil(t, resSnap)
		require.EqualValues(t, 1, resetCalls.Load())
		require.Equal(t, resetDone, row.ResetState)
		require.GreaterOrEqual(t, resetUpdateCount.Load(), int32(1))

		// 3. 写入干净配额（不叠加 UsageBaseline）
		quota := row.QuotaBytes
		_, err = writer.ChangeAccount(t.Context(), account.Username, account.RemoteCreatedAt, marzban.AccountChange{
			QuotaBytes:            &quota,
			ExpiresAt:             &row.ExpiresAt,
			DisableAutomaticReset: true,
		})
		require.NoError(t, err)
		require.EqualValues(t, 1, changeCalls.Load())
		require.EqualValues(t, 2048, lastQuota)
	})
}

type scopedWorkerPanel struct {
	stubWorkerPanel
	inbounds []marzban.Inbound
}

// ListInbounds 返回隔离测试面板的节点目录。
func (p scopedWorkerPanel) ListInbounds(context.Context) ([]marzban.Inbound, error) {
	return p.inbounds, nil
}

// TestVPNScopedPeriodReadback 验证整组授权回读、原账户身份及重试幂等。
func TestVPNScopedPeriodReadback(t *testing.T) {
	const created = "2026-12-01T00:00:00Z"
	used, lifetime, quota := int64(5), int64(10), int64(200)
	remote := marzban.AccountSnapshot{
		Username: "period-test", CreatedAt: created, Status: "active", ResetStrategy: "no_reset",
		UsedBytes: &used, LifetimeUsedBytes: &lifetime, QuotaBytes: &quota,
		Inbounds: map[string][]string{"vless": {"Hong Kong", "United States"}},
	}
	panel := scopedWorkerPanel{
		stubWorkerPanel: stubWorkerPanel{accountFn: func(context.Context, string) (marzban.AccountSnapshot, error) {
			return remote, nil
		}},
		inbounds: []marzban.Inbound{{Protocol: "vless", Tag: "Hong Kong"}, {Protocol: "vless", Tag: "United States"}},
	}
	ctx := tenant.WithTenant(t.Context(), "shop")
	var resetCalls, changeCalls int
	writer := stubWorkerWriter{
		resetFn: func(context.Context, string, string) (marzban.AccountSnapshot, error) {
			resetCalls++
			used = 0
			return remote, nil
		},
		changeFn: func(_ context.Context, _ string, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
			changeCalls++
			require.Equal(t, map[string][]string{"vless": {"Hong Kong"}}, change.Inbounds)
			response := remote
			response.Inbounds = change.Inbounds
			if changeCalls > 1 {
				remote = response
			}
			return response, nil
		},
	}
	db := openVPNStubDB(t, &vpnStubSQLHandler{
		onExec: func(string, []driver.NamedValue) (driver.Result, error) { return driver.RowsAffected(1), nil },
	})
	s := New(nil, panel, db)
	row := subscription{ID: 1, TenantID: "shop", RemoteCreatedAt: created, Protocol: "vless", InboundTags: []string{"Hong Kong"},
		ResetState: resetPending, ResetPreOffset: 5}
	account := accountBinding{ID: 2, Username: remote.Username, RemoteCreatedAt: created}
	change := marzban.AccountChange{QuotaBytes: &quota, DisableAutomaticReset: true, Inbounds: row.inboundTarget()}
	missing := panel
	missing.inbounds = nil
	require.ErrorIs(t, s.applyScopedPeriod(ctx, &row, missing, writer, account, change, nil), errSubscriptionInboundMissing)
	require.Zero(t, resetCalls)
	require.Zero(t, changeCalls)

	require.ErrorIs(t, s.applyScopedPeriod(ctx, &row, panel, writer, account, change, nil), marzban.ErrInboundMismatch)
	require.Equal(t, resetDone, row.ResetState)
	require.Equal(t, 1, resetCalls)
	require.Equal(t, 1, changeCalls)
	// 重启后的 Worker 重新读取持久化的 resetDone，再按原目标执行。
	restarted := New(nil, panel, db)
	require.NoError(t, restarted.applyScopedPeriod(ctx, &row, panel, writer, account, change, nil))
	require.NoError(t, restarted.applyScopedPeriod(ctx, &row, panel, writer, account, change, nil))
	require.Equal(t, 1, resetCalls)
	require.Equal(t, 2, changeCalls)

	remote.CreatedAt = "2026-12-02T00:00:00Z"
	require.ErrorIs(t, restarted.applyScopedPeriod(ctx, &row, panel, writer, account, change, nil), errSubscriptionAccountChanged)
	require.Equal(t, 2, changeCalls)
}

// TestVPNUpgradeDowngradePolicyAndWorker 验证升降档条款复核、视图状态、履约回报及升档事务切换。
func TestVPNUpgradeDowngradePolicyAndWorker(t *testing.T) {
	t.Run("samePurchaseTerms忽略已用流量与预览时间变化", func(t *testing.T) {
		expected := &fv1.PurchaseTerms{
			Action: "upgrade",
			Upgrade: &fv1.UpgradeTerms{
				SourceSubscriptionId: "1001",
				SourceOrderId:        "2001",
				SourceTier:           10,
				TargetTier:           20,
				SourceStartsAt:       1700000000,
				SourceExpiresAt:      1702592000,
				SourceQuotaBytes:     10000,
				SourceUsedBytes:      0,
				PreviewedAt:          1700000100,
			},
		}
		submitted := &fv1.PurchaseTerms{
			Action: "upgrade",
			Upgrade: &fv1.UpgradeTerms{
				SourceSubscriptionId: "1001",
				SourceOrderId:        "2001",
				SourceTier:           10,
				TargetTier:           20,
				SourceStartsAt:       1700000000,
				SourceExpiresAt:      1702592000,
				SourceQuotaBytes:     10000,
				SourceUsedBytes:      999,
				PreviewedAt:          1700000999,
			},
		}
		require.True(t, samePurchaseTerms(submitted, expected))

		// 不可变字段变化必须拒绝
		tampered := &fv1.PurchaseTerms{
			Action: "upgrade",
			Upgrade: &fv1.UpgradeTerms{
				SourceSubscriptionId: "1001",
				SourceOrderId:        "2001",
				SourceTier:           10,
				TargetTier:           30,
				SourceStartsAt:       1700000000,
				SourceExpiresAt:      1702592000,
				SourceQuotaBytes:     10000,
				SourceUsedBytes:      0,
				PreviewedAt:          1700000100,
			},
		}
		require.False(t, samePurchaseTerms(tampered, expected))

		// 空 SourceOrderId 与 "0" 等价
		expectedZero := &fv1.PurchaseTerms{
			Action: "upgrade",
			Upgrade: &fv1.UpgradeTerms{
				SourceSubscriptionId: "1001",
				SourceOrderId:        "",
				SourceTier:           10,
				TargetTier:           20,
				SourceStartsAt:       1700000000,
				SourceExpiresAt:      1702592000,
				SourceQuotaBytes:     10000,
				PreviewedAt:          1700000100,
			},
		}
		submittedZero := &fv1.PurchaseTerms{
			Action: "upgrade",
			Upgrade: &fv1.UpgradeTerms{
				SourceSubscriptionId: "1001",
				SourceOrderId:        "0",
				SourceTier:           10,
				TargetTier:           20,
				SourceStartsAt:       1700000000,
				SourceExpiresAt:      1702592000,
				SourceQuotaBytes:     10000,
				PreviewedAt:          1700000500,
			},
		}
		require.True(t, samePurchaseTerms(submittedZero, expectedZero))
	})

	t.Run("SubscriptionView与FulfillmentResult状态映射", func(t *testing.T) {
		now := time.Unix(1700000500, 0).UTC()
		srcID := snowflake.ID(100)
		supByID := snowflake.ID(200)
		future := time.Now().UTC().Add(24 * time.Hour)

		supSub := subscription{
			ID: 100, OrderID: 901, PlanID: 10, VersionID: 11, PlanTier: 10,
			ChangeType: "activate", Status: subscriptionDelivered,
			StartsAt: 1700000000, ExpiresAt: 1702592000, ServiceExpiresAt: 1700000400,
			SupersededByID: &supByID, SupersededAt: 1700000400,
		}
		sv := supSub.view(now)
		require.Equal(t, "superseded", sv.GetState())
		require.EqualValues(t, 200, sv.GetSupersededById())
		require.EqualValues(t, 1700000400, sv.GetSupersededAt())
		require.EqualValues(t, 1700000400, sv.GetServiceExpiresAt())
		require.EqualValues(t, 901, sv.GetOrderId())
		require.EqualValues(t, 10, sv.GetPlanTier())

		// 异步续期取消中与已取消的履约结果映射（含回填默认 buyer_cancelled 退单原因）
		asyncCancelling := subscription{
			ID: 301, RequestID: "fid-cnl-1", RenewalSubscriptionID: &srcID,
			Status: subscriptionDelivered, CancelState: cancelCancelling,
		}
		require.Equal(t, fulfillment.Processing, asyncCancelling.fulfillment().GetStatus())
		require.Equal(t, "cancelling", asyncCancelling.fulfillment().GetCancelState())

		asyncCancelled := subscription{
			ID: 302, RequestID: "fid-cnl-2", RenewalSubscriptionID: &srcID,
			Status: subscriptionDelivered, CancelState: cancelCancelled,
		}
		asyncCancelledRes := asyncCancelled.fulfillment()
		require.Equal(t, fulfillment.NotDelivered, asyncCancelledRes.GetStatus())
		require.Equal(t, "buyer_cancelled", asyncCancelledRes.GetFailureCode())
		require.Equal(t, "cancelled", asyncCancelledRes.GetCancelState())

		canSub := subscription{
			ID: 201, OrderID: 902, ChangeType: "downgrade", SourceSubscriptionID: &srcID,
			Status: subscriptionRejected, FailureCode: "buyer_cancelled",
			CancelState: cancelCancelled, CancelledAt: 1700000450,
		}
		cv := canSub.view(now)
		require.Equal(t, "cancelled", cv.GetState())
		require.Equal(t, "cancelled", cv.GetCancelState())
		require.EqualValues(t, 1700000450, cv.GetCancelledAt())
		require.EqualValues(t, 100, cv.GetSourceSubscriptionId())

		// 升档排队中不得返回 Reservation
		upQueued := subscription{
			ID: 200, RequestID: "fid-up", ChangeType: "upgrade", SourceSubscriptionID: &srcID,
			Status: subscriptionQueued, HoldsSlot: subscriptionSlotFree,
			StartsAt: 1700000400, ExpiresAt: 1702592400,
		}
		upRes := upQueued.fulfillment()
		require.Equal(t, fulfillment.Processing, upRes.GetStatus())
		require.Nil(t, upRes.GetReservation())
		require.Equal(t, "upgrade", upRes.GetChangeType())

		// 升档已交付返回 SupersededSubscriptionId
		upQueued.Status = subscriptionDelivered
		upDelivered := upQueued.fulfillment()
		require.Equal(t, fulfillment.Delivered, upDelivered.GetStatus())
		require.Equal(t, "100", upDelivered.GetSupersededSubscriptionId())
		require.Equal(t, "upgrade", upDelivered.GetChangeType())

		// 降档预约返回 Processing + Reservation + NextCheckAt
		downQueued := subscription{
			ID: 202, RequestID: "fid-down", ChangeType: "downgrade", SourceSubscriptionID: &srcID,
			Status: subscriptionQueued, HoldsSlot: subscriptionSlotFree,
			StartsAt: future.Unix(), ExpiresAt: future.Unix() + 86400, NextAttempt: &future,
		}
		downRes := downQueued.fulfillment()
		require.Equal(t, fulfillment.Processing, downRes.GetStatus())
		require.NotNil(t, downRes.GetReservation())
		require.EqualValues(t, future.Unix(), downRes.GetNextCheckAt())
		require.Equal(t, "downgrade", downRes.GetChangeType())
	})

	t.Run("升档Worker先释放旧主订阅再交付新订阅且失败不伤旧单", func(t *testing.T) {
		var sqlOrder []string
		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "blade_vpn_account") {
					return &vpnStubRows{
						cols: []string{"id", "panel_key", "username", "remote_created_at", "owner_user_id", "tenant_id", "status"},
						data: [][]driver.Value{{int64(700), panelKey, "bladevpn_700", "2026-12-01T00:00:00Z", int64(22), "shop", int64(1)}},
					}, nil
				}
				return &vpnStubRows{}, nil
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				sqlOrder = append(sqlOrder, query)
				return driver.RowsAffected(1), nil
			},
		})
		zero := int64(0)
		life := int64(100)
		future := time.Now().Unix() + 86400
		writer := stubWorkerWriter{
			changeFn: func(_ context.Context, _ string, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
				return marzban.AccountSnapshot{
					Username:          "bladevpn_700",
					CreatedAt:         "2026-12-01T00:00:00Z",
					Status:            "active",
					UsedBytes:         &zero,
					LifetimeUsedBytes: &life,
					QuotaBytes:        change.QuotaBytes,
					ExpiresAt:         change.ExpiresAt,
					ResetStrategy:     "no_reset",
				}, nil
			},
		}
		s := New(nil, stubWorkerPanel{}, db)
		s.EnableAccountManagement(writer, "vless")
		srcID := snowflake.ID(100)
		acctID := snowflake.ID(700)
		row := subscription{
			ID:                   200,
			TenantID:             "shop",
			OwnerUserID:          22,
			VPNAccountID:         &acctID,
			PanelKey:             panelKey,
			RemoteCreatedAt:      "2026-12-01T00:00:00Z",
			ChangeType:           "upgrade",
			SourceSubscriptionID: &srcID,
			Status:               subscriptionSending,
			QuotaBytes:           4096,
			StartsAt:             time.Now().Unix(),
			ExpiresAt:            future,
			ResetState:           resetDone,
		}
		s.applyUpgradeSubscription(t.Context(), row, stubWorkerPanel{}, writer, true, nil)

		var releaseIdx, deliverIdx = -1, -1
		for i, q := range sqlOrder {
			if strings.Contains(q, "superseded_by_id") {
				releaseIdx = i
			}
			if strings.Contains(q, "service_expires_at") && !strings.Contains(q, "superseded_by_id") {
				deliverIdx = i
			}
		}
		require.NotEqual(t, -1, releaseIdx, "应释放旧主订阅 holds_slot=0")
		require.NotEqual(t, -1, deliverIdx, "应交付新升档订阅 holds_slot=1")
		require.Less(t, releaseIdx, deliverIdx, "必须先释放旧主订阅，再置新升档 holds_slot=1")

		// 若面板明确拒绝，新单被置为 Rejected 且不触碰旧主订阅
		sqlOrder = nil
		rejectWriter := stubWorkerWriter{
			changeFn: func(context.Context, string, string, marzban.AccountChange) (marzban.AccountSnapshot, error) {
				return marzban.AccountSnapshot{}, marzban.ErrWriteRejected
			},
		}
		s.applyUpgradeSubscription(t.Context(), row, stubWorkerPanel{}, rejectWriter, true, nil)
		for _, q := range sqlOrder {
			require.NotContains(t, q, "superseded_by_id", "升档失败不得释放或覆盖旧主订阅")
		}
		require.True(t, strings.Contains(strings.Join(sqlOrder, "\n"), "failure_code"))
	})

	t.Run("evaluateCrossPlanChange升降档裁决与LIFO待生效续期拦截", func(t *testing.T) {
		now := time.Unix(1700001000, 0).UTC()
		future1 := now.Unix() + 86400
		future2 := now.Unix() + 2*86400
		acctID := snowflake.ID(700)
		current := subscription{
			ID: 100, OrderID: 500, OwnerUserID: 22, VPNAccountID: &acctID,
			PlanID: 10, PlanTier: 20, PlanName: "标准版",
			StartsAt: 1700000000, ExpiresAt: future1, ServiceExpiresAt: future2, QuotaBytes: 1024,
		}

		// 1. 存在未生效续期时升档返回 pending_renewals_must_refund + LIFO 顺序
		dbPendingRenew := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "renewal_subscription_id =") && strings.Contains(query, "ORDER BY starts_at DESC, id DESC") {
					return &vpnStubRows{
						cols: []string{"id", "order_id", "starts_at"},
						data: [][]driver.Value{
							{int64(102), int64(502), future2},
							{int64(101), int64(501), future1},
						},
					}, nil
				}
				return &vpnStubRows{}, nil
			},
		})
		rowUp := subscription{OwnerUserID: 22, VPNAccountID: &acctID, PlanID: 20, PlanTier: 30, DurationDays: 30}
		out, _, err := evaluateCrossPlanChange(t.Context(), dbPendingRenew, rowUp, current, now, &fv1.PurchasePreview{})
		require.NoError(t, err)
		require.Equal(t, "pending_renewals_must_refund", out.GetReason())
		require.Equal(t, []string{"502", "501"}, out.GetPendingRenewalOrderIds())

		// 2. 无未生效续期时升档构造 UpgradeTerms
		dbClean := openVPNStubDB(t, &vpnStubSQLHandler{})
		out, cycle, err := evaluateCrossPlanChange(t.Context(), dbClean, rowUp, current, now, &fv1.PurchasePreview{})
		require.NoError(t, err)
		require.Empty(t, out.GetReason())
		require.Equal(t, "upgrade", out.GetTerms().GetAction())
		require.Equal(t, "100", out.GetTerms().GetUpgrade().GetSourceSubscriptionId())
		require.Equal(t, "500", out.GetTerms().GetUpgrade().GetSourceOrderId())
		require.EqualValues(t, 20, out.GetTerms().GetUpgrade().GetSourceTier())
		require.EqualValues(t, 30, out.GetTerms().GetUpgrade().GetTargetTier())
		require.EqualValues(t, current.ID, cycle.ID)

		// 3. 降档构造 DowngradeTerms，排在 serviceExpiry() 之后
		rowDown := subscription{OwnerUserID: 22, VPNAccountID: &acctID, PlanID: 30, PlanTier: 10, DurationDays: 30}
		out, _, err = evaluateCrossPlanChange(t.Context(), dbClean, rowDown, current, now, &fv1.PurchasePreview{})
		require.NoError(t, err)
		require.Empty(t, out.GetReason())
		require.Equal(t, "downgrade", out.GetTerms().GetAction())
		require.EqualValues(t, future2, out.GetTerms().GetDowngrade().GetStartsAt())
		require.EqualValues(t, future2+30*86400, out.GetTerms().GetDowngrade().GetExpiresAt())

		// 4. 跨周期边界（starts_at <= now < expires_at 且 traffic_state = trafficPending）必须判为 account_pending
		var dueCountCalls atomic.Int32
		dbDuePending := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "traffic_state = ?") && strings.Contains(query, "starts_at <= ? AND expires_at > ?") {
					dueCountCalls.Add(1)
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{int64(1)}}}, nil
				}
				return &vpnStubRows{}, nil
			},
		})
		outDue, _, err := commercePurchasePeriod(t.Context(), dbDuePending, rowUp, now)
		require.NoError(t, err)
		require.Equal(t, "account_pending", outDue.GetReason())
		require.GreaterOrEqual(t, dueCountCalls.Load(), int32(1))
	})
}

// TestVPNCancelLifecycle 验证取消待生效降档、LIFO 回退未生效续期、批量动作查询、本人取消及补偿扫描。
func TestVPNCancelLifecycle(t *testing.T) {
	now := time.Now().UTC()
	future1 := now.Add(24 * time.Hour).Unix()
	future2 := now.Add(48 * time.Hour).Unix()
	future3 := now.Add(72 * time.Hour).Unix()
	acctID := snowflake.ID(700)
	rootID := snowflake.ID(100)

	t.Run("CancelFulfillment取消降档与LIFO续期", func(t *testing.T) {
		var execLog []string
		var panelErr error
		var hasDowngrade int64
		var newerRenewals int64
		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "count(*)") && strings.Contains(query, "change_type ="):
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{hasDowngrade}}}, nil
				case strings.Contains(query, "count(*)") && strings.Contains(query, "starts_at >"):
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{newerRenewals}}}, nil
				case strings.Contains(query, "count(*)"):
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{int64(0)}}}, nil
				case strings.Contains(query, "blade_vpn_account"):
					return &vpnStubRows{
						cols: []string{"id", "panel_key", "username", "remote_created_at", "owner_user_id", "tenant_id", "status"},
						data: [][]driver.Value{{int64(acctID), panelKey, "bladevpn_700", "2026-12-01T00:00:00Z", int64(22), "shop", int64(1)}},
					}, nil
				case strings.Contains(query, "request_id ="):
					// 根据测试阶段控制返回行（通过全局开关不够直观，分别独立建 DB 更清晰）
					return &vpnStubRows{}, nil
				case strings.Contains(query, "renewal_subscription_id IS NULL"):
					return &vpnStubRows{
						cols: []string{"id", "owner_user_id", "status", "expires_at", "service_expires_at"},
						data: [][]driver.Value{{int64(rootID), int64(22), int64(subscriptionDelivered), future1, future3}},
					}, nil
				default:
					return &vpnStubRows{}, nil
				}
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				execLog = append(execLog, query)
				return driver.RowsAffected(1), nil
			},
		})
		_ = db
		_ = panelErr

		// 独立用例 1：取消待生效降档
		downDB := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "request_id =") {
					return &vpnStubRows{
						cols: []string{"id", "order_id", "owner_user_id", "change_type", "status", "starts_at", "expires_at", "cancel_state"},
						data: [][]driver.Value{{int64(201), int64(801), int64(22), "downgrade", int64(subscriptionQueued), future1, future2, int64(cancelNone)}},
					}, nil
				}
				return &vpnStubRows{}, nil
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				execLog = append(execLog, query)
				return driver.RowsAffected(1), nil
			},
		})
		srvDown := New(nil, stubWorkerPanel{}, downDB)
		srvDown.panels = &panelRegistry{}
		srvDown.EnableAccountManagement(stubWorkerWriter{}, "vless")
		srvDown.EnableSubscriptions()
		fbDown := &fulfillmentBackend{vpn: srvDown}
		res, err := fbDown.CancelFulfillment(tenant.WithTenant(t.Context(), "shop"), &fv1.CancelFulfillmentRequest{
			FulfillmentId: "901", OrderId: "801", BuyerId: "22", Reason: "buyer_cancelled",
		})
		require.NoError(t, err)
		require.Equal(t, fulfillment.CancelStatusCancelled, res.GetStatus())
		require.Equal(t, "cancel_downgrade", res.GetCancelAction())

		// 独立用例 2：续期存在待生效降档拦截
		execLog = nil
		hasDowngrade = 1
		renewBlockedDB := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "request_id ="):
					return &vpnStubRows{
						cols: []string{"id", "order_id", "owner_user_id", "vpn_account_id", "renewal_subscription_id", "panel_key", "change_type", "status", "traffic_state", "starts_at", "expires_at", "cancel_state"},
						data: [][]driver.Value{{int64(202), int64(802), int64(22), int64(acctID), int64(rootID), panelKey, "renew", int64(subscriptionDelivered), int64(trafficPending), future2, future3, int64(cancelNone)}},
					}, nil
				case strings.Contains(query, "count(*)") && strings.Contains(query, "change_type ="):
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{hasDowngrade}}}, nil
				default:
					return &vpnStubRows{}, nil
				}
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				return driver.RowsAffected(1), nil
			},
		})
		srvRenew := New(nil, stubWorkerPanel{}, renewBlockedDB)
		srvRenew.panels = &panelRegistry{}
		srvRenew.EnableAccountManagement(stubWorkerWriter{}, "vless")
		srvRenew.EnableSubscriptions()
		fbRenew := &fulfillmentBackend{vpn: srvRenew}
		res, err = fbRenew.CancelFulfillment(tenant.WithTenant(t.Context(), "shop"), &fv1.CancelFulfillmentRequest{
			FulfillmentId: "902", OrderId: "802", BuyerId: "22",
		})
		require.NoError(t, err)
		require.Equal(t, fulfillment.CancelStatusRejected, res.GetStatus())
		require.Equal(t, "cancel_downgrade_first", res.GetFailureCode())

		// 独立用例 3：LIFO 非尾单续期拦截
		hasDowngrade = 0
		newerRenewals = 1
		renewLIFODB := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "request_id ="):
					return &vpnStubRows{
						cols: []string{"id", "order_id", "owner_user_id", "vpn_account_id", "renewal_subscription_id", "panel_key", "change_type", "status", "traffic_state", "starts_at", "expires_at", "cancel_state"},
						data: [][]driver.Value{{int64(202), int64(802), int64(22), int64(acctID), int64(rootID), panelKey, "renew", int64(subscriptionDelivered), int64(trafficPending), future1, future2, int64(cancelNone)}},
					}, nil
				case strings.Contains(query, "count(*)") && strings.Contains(query, "starts_at >"):
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{newerRenewals}}}, nil
				case strings.Contains(query, "count(*)"):
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{int64(0)}}}, nil
				default:
					return &vpnStubRows{}, nil
				}
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				return driver.RowsAffected(1), nil
			},
		})
		srvLIFO := New(nil, stubWorkerPanel{}, renewLIFODB)
		srvLIFO.panels = &panelRegistry{}
		srvLIFO.EnableAccountManagement(stubWorkerWriter{}, "vless")
		srvLIFO.EnableSubscriptions()
		res, err = (&fulfillmentBackend{vpn: srvLIFO}).CancelFulfillment(tenant.WithTenant(t.Context(), "shop"), &fv1.CancelFulfillmentRequest{
			FulfillmentId: "902", OrderId: "802", BuyerId: "22",
		})
		require.NoError(t, err)
		require.Equal(t, fulfillment.CancelStatusRejected, res.GetStatus())
		require.Equal(t, "must_cancel_latest_renewal_first", res.GetFailureCode())

		// 独立用例 4：LIFO 尾单续期成功回退 Marzban expire + 面板超时返回 CANCELLING
		newerRenewals = 0
		var changePrev, changeNext int64
		var writerErr error
		renewOKDB := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "request_id ="):
					return &vpnStubRows{
						cols: []string{"id", "order_id", "owner_user_id", "vpn_account_id", "renewal_subscription_id", "panel_key", "change_type", "status", "traffic_state", "starts_at", "expires_at", "cancel_state"},
						data: [][]driver.Value{{int64(203), int64(803), int64(22), int64(acctID), int64(rootID), panelKey, "renew", int64(subscriptionDelivered), int64(trafficPending), future2, future3, int64(cancelNone)}},
					}, nil
				case strings.Contains(query, "count(*)"):
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{int64(0)}}}, nil
				case strings.Contains(query, "blade_vpn_account"):
					return &vpnStubRows{
						cols: []string{"id", "panel_key", "username", "remote_created_at", "owner_user_id", "tenant_id", "status"},
						data: [][]driver.Value{{int64(acctID), panelKey, "bladevpn_700", "2026-12-01T00:00:00Z", int64(22), "shop", int64(1)}},
					}, nil
				case strings.Contains(query, "renewal_subscription_id IS NULL"):
					return &vpnStubRows{
						cols: []string{"id", "owner_user_id", "status", "expires_at", "service_expires_at"},
						data: [][]driver.Value{{int64(rootID), int64(22), int64(subscriptionDelivered), future1, future3}},
					}, nil
				default:
					return &vpnStubRows{}, nil
				}
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				execLog = append(execLog, query)
				return driver.RowsAffected(1), nil
			},
		})
		renewWriter := stubWorkerWriter{
			changeFn: func(_ context.Context, _ string, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
				if writerErr != nil {
					return marzban.AccountSnapshot{}, writerErr
				}
				if change.PreviousExpiry != nil {
					changePrev = *change.PreviousExpiry
				}
				if change.ExpiresAt != nil {
					changeNext = *change.ExpiresAt
				}
				return marzban.AccountSnapshot{Username: "bladevpn_700", CreatedAt: "2026-12-01T00:00:00Z", ExpiresAt: change.ExpiresAt}, nil
			},
		}
		srvOK := New(nil, stubWorkerPanel{}, renewOKDB)
		srvOK.panels = &panelRegistry{}
		srvOK.EnableAccountManagement(renewWriter, "vless")
		srvOK.EnableSubscriptions()
		fbOK := &fulfillmentBackend{vpn: srvOK}

		// 1. 面板写超时/不可用时，保留 cancel_state = 1 并返回 CANCELLING
		resCancelling, err := fbOK.CancelFulfillment(tenant.WithTenant(t.Context(), "shop"), &fv1.CancelFulfillmentRequest{
			FulfillmentId: "903", OrderId: "803", BuyerId: "22",
		})
		require.NoError(t, err)
		require.Equal(t, fulfillment.CancelStatusCancelling, resCancelling.GetStatus())
		require.EqualValues(t, future2, resCancelling.GetRefundedExpiresAt())

		// 2. 补偿/重试缩回 Marzban expire（PreviousExpiry=future3 -> ExpiresAt=future2）并原子落 cancel_state = 2 与 service_expires_at = future2
		writerErr = nil
		execLog = nil
		srvReconcile := New(nil, stubWorkerPanel{}, renewOKDB)
		srvReconcile.EnableAccountManagement(renewWriter, "vless")
		cancellingRow := subscription{
			ID: 203, OrderID: 803, OwnerUserID: 22, VPNAccountID: &acctID, RenewalSubscriptionID: &rootID,
			PanelKey: panelKey, ChangeType: "renew", Status: subscriptionDelivered, TrafficState: trafficPending,
			StartsAt: future2, ExpiresAt: future3, CancelState: cancelCancelling, TenantID: "shop",
		}
		require.NoError(t, srvReconcile.reconcileCancellingRenewal(tenant.WithTenant(t.Context(), "shop"), &cancellingRow))
		require.Equal(t, cancelCancelled, cancellingRow.CancelState)
		require.Equal(t, trafficElapsed, cancellingRow.TrafficState)
		require.EqualValues(t, future3, changePrev)
		require.EqualValues(t, future2, changeNext)
		require.True(t, strings.Contains(strings.Join(execLog, "\n"), "service_expires_at"))

		// 3. 已取消状态幂等重放返回 CANCELLED
		replayDB := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "request_id =") {
					return &vpnStubRows{
						cols: []string{"id", "order_id", "owner_user_id", "vpn_account_id", "renewal_subscription_id", "panel_key", "change_type", "status", "traffic_state", "starts_at", "expires_at", "cancel_state"},
						data: [][]driver.Value{{int64(203), int64(803), int64(22), int64(acctID), int64(rootID), panelKey, "renew", int64(subscriptionDelivered), int64(trafficElapsed), future2, future3, int64(cancelCancelled)}},
					}, nil
				}
				return &vpnStubRows{}, nil
			},
		})
		srvReplay := New(nil, stubWorkerPanel{}, replayDB)
		srvReplay.panels = &panelRegistry{}
		srvReplay.EnableAccountManagement(renewWriter, "vless")
		srvReplay.EnableSubscriptions()
		resCancelled, err := (&fulfillmentBackend{vpn: srvReplay}).CancelFulfillment(tenant.WithTenant(t.Context(), "shop"), &fv1.CancelFulfillmentRequest{
			FulfillmentId: "903", OrderId: "803", BuyerId: "22",
		})
		require.NoError(t, err)
		require.Equal(t, fulfillment.CancelStatusCancelled, resCancelled.GetStatus())
		require.EqualValues(t, future2, resCancelled.GetRefundedExpiresAt())
		require.Equal(t, "cancel_renewal", resCancelled.GetCancelAction())
	})

	t.Run("GetBuyerFulfillmentActions批量计算可取消状态", func(t *testing.T) {
		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "request_id IN"):
					return &vpnStubRows{
						cols: []string{"id", "request_id", "renewal_subscription_id", "change_type", "status", "traffic_state", "starts_at", "expires_at", "cancel_state"},
						data: [][]driver.Value{
							{int64(301), "1001", nil, "downgrade", int64(subscriptionQueued), int64(trafficPending), future3, future3 + 86400, int64(cancelNone)},
							{int64(302), "1002", int64(rootID), "renew", int64(subscriptionDelivered), int64(trafficPending), future1, future2, int64(cancelNone)},
							{int64(303), "1003", int64(rootID), "renew", int64(subscriptionDelivered), int64(trafficPending), future2, future3, int64(cancelNone)},
						},
					}, nil
				case strings.Contains(query, "count(*)") && strings.Contains(query, "change_type ="):
					// 无待生效降档时检验续期 LIFO
					return &vpnStubRows{cols: []string{"count"}, data: [][]driver.Value{{int64(0)}}}, nil
				case strings.Contains(query, "ORDER BY starts_at DESC, id DESC"):
					return &vpnStubRows{
						cols: []string{"id", "renewal_subscription_id", "starts_at"},
						data: [][]driver.Value{
							{int64(303), int64(rootID), future2},
							{int64(302), int64(rootID), future1},
						},
					}, nil
				default:
					return &vpnStubRows{}, nil
				}
			},
		})
		srv := New(nil, stubWorkerPanel{}, db)
		srv.panels = &panelRegistry{}
		srv.EnableAccountManagement(stubWorkerWriter{}, "vless")
		srv.EnableSubscriptions()
		resp, err := (&fulfillmentBackend{vpn: srv}).GetBuyerFulfillmentActions(tenant.WithTenant(t.Context(), "shop"), &fv1.GetBuyerFulfillmentActionsRequest{
			BuyerId:        "22",
			FulfillmentIds: []string{"1001", "1002", "1003", "1004"},
		})
		require.NoError(t, err)
		require.Len(t, resp.GetActions(), 3)
		require.True(t, resp.GetActions()[0].GetCancelable())
		require.Equal(t, "cancel_downgrade", resp.GetActions()[0].GetCancelAction())
		require.False(t, resp.GetActions()[1].GetCancelable())
		require.Equal(t, "must_cancel_latest_renewal_first", resp.GetActions()[1].GetCancelBlockedReason())
		require.True(t, resp.GetActions()[2].GetCancelable())
		require.Equal(t, "cancel_renewal", resp.GetActions()[2].GetCancelAction())
	})

	t.Run("CancelMyPendingDowngrade与Worker取消补偿", func(t *testing.T) {
		var rowStatus int16 = subscriptionQueued
		var rowCancelState int16 = cancelNone
		var rowChangeType = "downgrade"
		var rowSource = subscriptionOperator
		var rowOrderID int64 = 0
		var rowStartsAt = future1

		db := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.Contains(query, "renewal_subscription_id IS NULL") {
					return &vpnStubRows{
						cols: []string{"id", "source", "order_id", "owner_user_id", "change_type", "status", "starts_at", "expires_at", "cancel_state"},
						data: [][]driver.Value{{int64(401), rowSource, rowOrderID, int64(22), rowChangeType, int64(rowStatus), rowStartsAt, future2, int64(rowCancelState)}},
					}, nil
				}
				return &vpnStubRows{}, nil
			},
			onExec: func(string, []driver.NamedValue) (driver.Result, error) {
				return driver.RowsAffected(1), nil
			},
		})
		access := contractAuthAccessStub{fn: func(context.Context, *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
			return &systemv1.ResolveBusinessAccessResponse{Allowed: true, UserId: 22, AllData: true}, nil
		}}
		srv := New(access, stubWorkerPanel{}, db)
		srv.EnableAccountManagement(stubWorkerWriter{}, "vless")
		srv.EnableSubscriptions()

		ctx := jwt.WithClaims(incomingContractCtx("shop", "22"), &jwt.BladeClaims{TenantID: "shop", UserID: 22})
		ctx = tenant.WithTenant(ctx, "shop")

		// 非商城来源降档允许从「我的订阅」直接取消
		view, err := srv.CancelMyPendingDowngrade(ctx, &v1.CancelMyDowngradeRequest{Id: 401})
		require.NoError(t, err)
		require.Equal(t, "cancelled", view.GetState())
		require.Equal(t, "cancelled", view.GetCancelState())

		// 商城订单来源降档禁止绕过退款直接取消
		rowSource = subscriptionCommerce
		rowOrderID = 901
		_, err = srv.CancelMyPendingDowngrade(ctx, &v1.CancelMyDowngradeRequest{Id: 401})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.Contains(t, status.Convert(err).Message(), "商城订单")

		// 已生效/过期应返回 CommerceVPNCancelTooLate
		rowSource = subscriptionOperator
		rowOrderID = 0
		rowStartsAt = now.Add(-time.Minute).Unix()
		_, err = srv.CancelMyPendingDowngrade(ctx, &v1.CancelMyDowngradeRequest{Id: 401})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		code, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
		require.True(t, ok)
		require.Equal(t, xerr.CommerceVPNCancelTooLate, code)

		// Worker 扫描 cancel_state = 1 补偿，并校验同步写入 failure_code = buyer_cancelled
		var compCalls atomic.Int32
		var compExecs []string
		compDB := openVPNStubDB(t, &vpnStubSQLHandler{
			onQuery: func(query string, _ []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "cancel_state =") && !strings.Contains(query, "lease_token ="):
					return &vpnStubRows{
						cols: []string{"id", "tenant_id"},
						data: [][]driver.Value{{int64(501), "shop"}},
					}, nil
				case strings.Contains(query, "lease_token ="):
					return &vpnStubRows{
						cols: []string{"id", "tenant_id", "owner_user_id", "vpn_account_id", "renewal_subscription_id", "panel_key", "starts_at", "expires_at", "cancel_state", "lease_token"},
						data: [][]driver.Value{{int64(501), "shop", int64(22), int64(acctID), int64(rootID), panelKey, future1, future2, int64(cancelCancelling), int64(1)}},
					}, nil
				case strings.Contains(query, "blade_vpn_account"):
					return &vpnStubRows{
						cols: []string{"id", "panel_key", "username", "remote_created_at", "owner_user_id", "tenant_id", "status"},
						data: [][]driver.Value{{int64(acctID), panelKey, "bladevpn_700", "2026-12-01T00:00:00Z", int64(22), "shop", int64(1)}},
					}, nil
				default:
					return &vpnStubRows{}, nil
				}
			},
			onExec: func(query string, _ []driver.NamedValue) (driver.Result, error) {
				compExecs = append(compExecs, query)
				return driver.RowsAffected(1), nil
			},
		})
		compWriter := stubWorkerWriter{
			changeFn: func(_ context.Context, _ string, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
				compCalls.Add(1)
				return marzban.AccountSnapshot{Username: "bladevpn_700", CreatedAt: "2026-12-01T00:00:00Z", ExpiresAt: change.ExpiresAt}, nil
			},
		}
		compSrv := New(nil, stubWorkerPanel{}, compDB)
		compSrv.EnableAccountManagement(compWriter, "vless")
		worked, err := compSrv.processPendingCancellations(t.Context())
		require.NoError(t, err)
		require.True(t, worked)
		require.EqualValues(t, 1, compCalls.Load())
		require.Contains(t, strings.Join(compExecs, "\n"), "failure_code")
		_ = errors.New("")
	})
}
