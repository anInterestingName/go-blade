package recharge

import (
	"context"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	notificationv1 "github.com/go-blade/api/proto/notification/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubNotificationDispatcher struct {
	reqs      []*notificationv1.DispatchEventRequest
	hasClaims []bool
	tenants   []string
	err       error
}

func (d *stubNotificationDispatcher) DispatchEvent(
	ctx context.Context,
	in *notificationv1.DispatchEventRequest,
	_ ...grpc.CallOption,
) (*notificationv1.DispatchEventResponse, error) {
	d.reqs = append(d.reqs, in)
	d.hasClaims = append(d.hasClaims, jwt.FromClaims(ctx) != nil)
	d.tenants = append(d.tenants, tenant.FromTenant(ctx))
	if d.err != nil {
		return nil, d.err
	}
	return &notificationv1.DispatchEventResponse{
		EventRecordId: snowflake.NextID().Int64(),
		DispatchState: "ACCEPTED",
	}, nil
}

type spyLegacyRefundNotifier struct {
	pendingCalls  int
	resolvedCalls int
	manualCalls   int
	manualRes     int
}

func (s *spyLegacyRefundNotifier) NotifyRefundPending(context.Context, snowflake.ID, *v1.AdminRechargeOrder, *v1.RechargeRefund) {
	s.pendingCalls++
}

func (s *spyLegacyRefundNotifier) NotifyRefundResolved(context.Context, snowflake.ID, snowflake.ID, snowflake.ID, int64, int64, string, int64, string, string) {
	s.resolvedCalls++
}

func (s *spyLegacyRefundNotifier) NotifyManualConfirmRequired(context.Context, snowflake.ID, *v1.AdminRechargeOrder, *v1.RechargeRefund) {
	s.manualCalls++
}

func (s *spyLegacyRefundNotifier) NotifyManualRefundResolved(context.Context, snowflake.ID, snowflake.ID, snowflake.ID, int64, int64, string, int64, string) {
	s.manualRes++
}

type spyLegacyDirectNotifier struct {
	calls int
}

func (s *spyLegacyDirectNotifier) NotifyDirectPurchaseFallback(context.Context, DirectFulfillOutcome) {
	s.calls++
}

func assertNoSensitiveVars(t *testing.T, vars map[string]string) {
	t.Helper()
	forbidden := []string{"merchant_ref", "trade_no", "channel_trade_no", "checkout_value", "card_secret", "secret", "token", "email"}
	for _, key := range forbidden {
		_, exists := vars[key]
		require.Falsef(t, exists, "unexpected sensitive var key %q", key)
	}
}

func TestUnifiedRefundNotifier_DispatchEventAndRedaction(t *testing.T) {
	disp := &stubNotificationDispatcher{}
	desk := &stubDeskInbox{}
	legacy := &spyLegacyRefundNotifier{}
	notifier := NewUnifiedRefundNotifier("shop", disp, desk, legacy)

	svc := Service{RefundNotifier: notifier}
	require.True(t, svc.UsesUnifiedNotification())
	require.False(t, (Service{RefundNotifier: legacy}).UsesUnifiedNotification())
	require.False(t, (Service{}).UsesUnifiedNotification())

	userCtx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{
		TenantID: "shop", UserID: 999, Account: "buyer",
	})
	refundID := snowflake.ID(1890001002003)
	rechargeID := snowflake.ID(1890001001001)
	buyerID := snowflake.ID(701)
	order := &v1.AdminRechargeOrder{
		Order: &v1.RechargeOrder{
			AmountFen: "1234",
			Points:    "1200",
		},
	}

	// 1. 待审核通知 -> commerce.refund.pending (manual_confirm=false)
	notifier.NotifyRefundPending(userCtx, refundID, order, &v1.RechargeRefund{})
	// 2. 待人工核实 -> commerce.refund.pending (manual_confirm=true)
	notifier.NotifyManualConfirmRequired(userCtx, refundID, order, &v1.RechargeRefund{})
	// 3. 买家撤销 -> 仅归档待办，不发结果事件
	notifier.NotifyRefundResolved(userCtx, refundID, rechargeID, buyerID, 1234, 1200, "BUYER_CANCELLED", 701, "买家", "")
	// 4. 审核通过 -> 归档待办 + commerce.refund.result
	notifier.NotifyRefundResolved(userCtx, refundID, rechargeID, buyerID, 1234, 1200, "APPROVED", 88, "运营A", "已核实")
	// 5. 人工核实结案 -> 归档 PAYMENT_REFUND_MANUAL + commerce.refund.result
	notifier.NotifyManualRefundResolved(userCtx, refundID, rechargeID, buyerID, 1234, 1200, "CONFIRMED_SUCCEEDED", 88, "运营A")

	require.Len(t, disp.reqs, 4)
	for i := range disp.reqs {
		require.False(t, disp.hasClaims[i], "outbound machine DispatchEvent must strip user claims")
		require.Equal(t, "shop", disp.tenants[i])
		require.Equal(t, "shop", disp.reqs[i].GetTenantId())
		require.Equal(t, "commerce", disp.reqs[i].GetSourceService())
		assertNoSensitiveVars(t, disp.reqs[i].GetVars())
	}

	require.Equal(t, "refund_pending:1890001002003", disp.reqs[0].GetIdempotencyKey())
	require.Equal(t, notifEventRefundPending, disp.reqs[0].GetEventCode())
	require.Equal(t, v1.PermissionRechargeRefund, disp.reqs[0].GetAudience().GetPermission())
	require.Equal(t, "12.34", disp.reqs[0].GetVars()["amount_yuan"])
	require.Equal(t, "12.00", disp.reqs[0].GetVars()["points_yuan"])
	require.Equal(t, "false", disp.reqs[0].GetVars()["manual_confirm"])

	require.Equal(t, "refund_manual_pending:1890001002003", disp.reqs[1].GetIdempotencyKey())
	require.Equal(t, inboxBizTypeRefundManual, disp.reqs[1].GetBizType())
	require.Equal(t, "true", disp.reqs[1].GetVars()["manual_confirm"])

	require.Equal(t, "refund_result:1890001002003:APPROVED", disp.reqs[2].GetIdempotencyKey())
	require.Equal(t, notifEventRefundResult, disp.reqs[2].GetEventCode())
	require.Equal(t, []int64{701}, disp.reqs[2].GetAudience().GetUserIds())
	require.Equal(t, "APPROVED", disp.reqs[2].GetVars()["result"])
	require.Equal(t, "已核实", disp.reqs[2].GetVars()["review_note"])
	require.Equal(t, "1890001001001", disp.reqs[2].GetVars()["recharge_id"])

	require.Equal(t, "refund_manual_result:1890001002003:CONFIRMED_SUCCEEDED", disp.reqs[3].GetIdempotencyKey())
	require.Equal(t, inboxBizTypeRefundManual, disp.reqs[3].GetBizType())
	require.Equal(t, "CONFIRMED_SUCCEEDED", disp.reqs[3].GetVars()["result"])

	// 验证 ResolveInboxByBiz 保持低延迟直调（买家撤销 + 初审通过 + 人工结案 = 3 次）。
	require.Len(t, desk.resolved, 3)
	require.Equal(t, inboxBizTypeRefund, desk.resolved[0].GetBizType())
	require.Equal(t, "BUYER_CANCELLED", desk.resolved[0].GetHandleResult())
	require.Equal(t, inboxBizTypeRefund, desk.resolved[1].GetBizType())
	require.Equal(t, "APPROVED", desk.resolved[1].GetHandleResult())
	require.Equal(t, inboxBizTypeRefundManual, desk.resolved[2].GetBizType())
	require.Equal(t, "CONFIRMED_SUCCEEDED", desk.resolved[2].GetHandleResult())
	require.Empty(t, desk.sent, "unified path must not call legacy SendTargetedNotification")
	require.Equal(t, 0, legacy.pendingCalls)
}

func TestUnifiedDirectPurchaseNotifier_AndFallbackOnUnimplemented(t *testing.T) {
	disp := &stubNotificationDispatcher{}
	legacyDirect := &spyLegacyDirectNotifier{}
	notifier := NewUnifiedDirectPurchaseNotifier("shop", disp, legacyDirect)

	outcome := DirectFulfillOutcome{
		DirectID:       1890002003004,
		BuyerID:        702,
		ProductName:    "月卡会员",
		CashAmountFen:  2900,
		FallbackReason: "OUT_OF_STOCK",
	}
	notifier.NotifyDirectPurchaseFallback(context.Background(), outcome)
	require.Len(t, disp.reqs, 1)
	req := disp.reqs[0]
	require.Equal(t, "direct_fallback:1890002003004", req.GetIdempotencyKey())
	require.Equal(t, notifEventDirectFallback, req.GetEventCode())
	require.Equal(t, []int64{702}, req.GetAudience().GetUserIds())
	require.Equal(t, "1890002003004", req.GetVars()["direct_id"])
	require.Equal(t, "月卡会员", req.GetVars()["product_name"])
	require.Equal(t, "29.00", req.GetVars()["amount_yuan"])
	require.Equal(t, "商品库存不足", req.GetVars()["reason_text"])
	assertNoSensitiveVars(t, req.GetVars())
	require.Equal(t, 0, legacyDirect.calls)

	// 灰度混部时上游返回 Unimplemented，平滑回退旧路径。
	unimplDisp := &stubNotificationDispatcher{err: status.Error(codes.Unimplemented, "not ready")}
	fallbackRefund := &spyLegacyRefundNotifier{}
	fallbackDesk := &stubDeskInbox{}
	NewUnifiedRefundNotifier("shop", unimplDisp, fallbackDesk, fallbackRefund).
		NotifyRefundPending(context.Background(), 101, &v1.AdminRechargeOrder{}, &v1.RechargeRefund{})
	require.Equal(t, 1, fallbackRefund.pendingCalls)

	NewUnifiedDirectPurchaseNotifier("shop", unimplDisp, legacyDirect).
		NotifyDirectPurchaseFallback(context.Background(), outcome)
	require.Equal(t, 1, legacyDirect.calls)

	// 上游 Internal 错误不 panic 且不误触发旧路径双发。
	errDisp := &stubNotificationDispatcher{err: status.Error(codes.Internal, "boom")}
	NewUnifiedRefundNotifier("shop", errDisp, &stubDeskInbox{}, fallbackRefund).
		NotifyRefundPending(context.Background(), 102, &v1.AdminRechargeOrder{}, &v1.RechargeRefund{})
	require.Equal(t, 1, fallbackRefund.pendingCalls)
}

// TestCompensatePendingRefundNotifications_UnifiedDoesNotCacheOnFailure 验证统一通知路径下
// DispatchEvent 失败绝不写入 1 小时去重缓存，恢复后下一轮补偿可立即补发成功并命中去重。
func TestCompensatePendingRefundNotifications_UnifiedDoesNotCacheOnFailure(t *testing.T) {
	svc, _, _ := unitReviewServiceWithNotifier(t, nil)
	now := domainNowForTest()
	pendingID := snowflake.NextID()
	manualID := snowflake.NextID()
	seedSQLitePaidRecharge(t, svc, 911, 8, 1000, 1000, 1000, now.Add(-5*time.Minute), &pendingID, "PENDING_REVIEW", now.Add(-5*time.Minute), "USER")
	seedSQLitePaidRecharge(t, svc, 912, 8, 2000, 2000, 2000, now.Add(-5*time.Minute), &manualID, "MANUAL_CONFIRM", now.Add(-5*time.Minute), "USER")

	disp := &stubNotificationDispatcher{err: status.Error(codes.Unavailable, "desk restarting")}
	svc.RefundNotifier = NewUnifiedRefundNotifier("shop", disp, &stubDeskInbox{}, nil)

	// 第 1 轮：DispatchEvent 失败，不应标记去重缓存。
	require.NoError(t, svc.CompensatePendingRefundNotifications(context.Background()))
	require.Len(t, disp.reqs, 2)

	// 第 2 轮：desk 恢复，应立即重发两单且成功。
	disp.err = nil
	require.NoError(t, svc.CompensatePendingRefundNotifications(context.Background()))
	require.Len(t, disp.reqs, 4)

	// 第 3 轮：成功已写入 1 小时去重缓存，不应重复发送。
	require.NoError(t, svc.CompensatePendingRefundNotifications(context.Background()))
	require.Len(t, disp.reqs, 4)
}

func domainNowForTest() time.Time {
	return time.Now().UTC().Truncate(time.Millisecond)
}
