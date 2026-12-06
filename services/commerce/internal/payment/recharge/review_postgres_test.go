//go:build integration

// Package recharge 在真实 PostgreSQL 18 上验证买家充值退款申请/撤销、一屏上下文、并发审批与状态机约束。
package recharge

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/asset"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type spyRefundNotifier struct {
	mu             sync.Mutex
	pending        []snowflake.ID
	resolved       []string
	manualPending  []snowflake.ID
	manualResolved []string
}

func (n *spyRefundNotifier) NotifyRefundPending(_ context.Context, refundID snowflake.ID, _ *v1.AdminRechargeOrder, _ *v1.RechargeRefund) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pending = append(n.pending, refundID)
}

func (n *spyRefundNotifier) NotifyRefundResolved(_ context.Context, refundID, _, _ snowflake.ID, _, _ int64, handleResult string, _ int64, _, _ string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.resolved = append(n.resolved, fmt.Sprintf("%s:%s", refundID.String(), handleResult))
}

func (n *spyRefundNotifier) NotifyManualConfirmRequired(_ context.Context, refundID snowflake.ID, _ *v1.AdminRechargeOrder, _ *v1.RechargeRefund) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.manualPending = append(n.manualPending, refundID)
}

func (n *spyRefundNotifier) NotifyManualRefundResolved(_ context.Context, refundID, _, _ snowflake.ID, _, _ int64, outcome string, _ int64, _ string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.manualResolved = append(n.manualResolved, fmt.Sprintf("%s:%s", refundID.String(), outcome))
}

func seedPaidRechargeAt(t *testing.T, s Service, m *v1.PaymentMerchant, pkg *v1.RechargePackage, buyerCtx context.Context, key string, credit bool, paidAt time.Time) orderRow {
	t.Helper()
	ctx, session := s.systemSession(t.Context())
	payment := channel.Payment{
		State:       channel.PaymentPaid,
		TradeNo:     "trade-" + key,
		MerchantRef: m.MerchantRef,
		AppRef:      m.AppRef,
		AmountFen:   1000,
		Currency:    channel.CNY,
		PaidAt:      paidAt,
	}
	adapter := &refundFixture{confirmationFixture: confirmationFixture{fact: &payment, allowOldSignature: true}, outcome: channel.RefundNotFound}
	s.NewAdapter = func(channel.Merchant) (channel.Adapter, error) { return adapter, nil }
	checkout, err := s.Checkout(buyerCtx, &v1.CheckoutRechargeRequest{
		PackageId: pkg.Id, PackageRevision: pkg.Revision, Method: channel.WeChat, Terminal: channel.Desktop, RequestId: key,
	})
	require.NoError(t, err)
	var row orderRow
	require.NoError(t, orderQuery(session).Where("r.id = ?", checkout.Order.Id).Take(&row).Error)
	payment.OrderNo = row.MerchantOrderNo
	reply, err := s.Notify(ctx, &v1.PaymentNotificationRequest{Channel: channel.WeChat, MerchantId: m.Id, Body: []byte("old-valid")})
	require.NoError(t, err)
	require.EqualValues(t, 204, reply.Status)
	if credit {
		require.NoError(t, postCredit(ctx, session, row.ID))
	}
	require.NoError(t, orderQuery(session).Where("r.id = ?", row.ID).Take(&row).Error)
	return row
}

// TestPostgreSQLRefundReviewWorkflowAndConcurrency 验证 P1-BE-02/P1-BE-03 全链路逻辑、并发锁序与数据隔离。
func TestPostgreSQLRefundReviewWorkflowAndConcurrency(t *testing.T) {
	first, second, _ := rechargeFixture(t)
	notifier := &spyRefundNotifier{}
	first.RefundNotifier = notifier
	second.RefundNotifier = notifier

	buyerA := userContext(t.Context(), "shop", 801, 8)
	buyerB := userContext(t.Context(), "shop", 802, 9)
	buyerC := userContext(t.Context(), "shop", 803, 8)
	opsAll := database.WithDataScope(userContext(t.Context(), "shop", 901, 8), database.DataScope{Type: database.DataScopeAll})
	opsDept8 := database.WithDataScope(userContext(t.Context(), "shop", 902, 8), database.DataScope{Type: database.DataScopeDept, DeptID: 8})

	m := enableMerchantWithPolicy(t, opsAll, first, "review-wx", true, true)
	_, err := first.Configuration.SavePaymentBinding(opsAll, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(opsAll, &v1.SaveRechargePackageRequest{
		Name: "审核档位", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	// 1. 余额充足路径：ApplyMyRefund -> PENDING_REVIEW + REFUND_HOLD -> 并发双运营审批仅 1 人成功。
	rowA := seedPaidRechargeAt(t, first, m, pkg, buyerA, "review_order_a_001", true, domain.Now().Add(-2*time.Minute))
	assets := asset.Service{DB: first.Configuration.DB, Tenant: "shop"}

	_, err = first.ApplyMyRefund(buyerB, &v1.ApplyMyRefundRequest{
		RechargeId: rowA.ID.String(), RequestId: "apply_wrong_owner01", Reason: "越权申请",
	})
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	mineBefore, err := first.GetMine(buyerA, rowA.ID.String())
	require.NoError(t, err)
	require.True(t, mineBefore.Order.UserRefundable)
	require.Empty(t, mineBefore.Order.UserRefundDisabledReason)
	require.Nil(t, mineBefore.Order.UserRefundTicket)

	ticketA, err := first.ApplyMyRefund(buyerA, &v1.ApplyMyRefundRequest{
		RechargeId: rowA.ID.String(), RequestId: "apply_user_a_0001", Reason: "多充了一笔",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", ticketA.State)
	require.Equal(t, "1", ticketA.Revision)

	replayTicket, err := second.ApplyMyRefund(buyerA, &v1.ApplyMyRefundRequest{
		RechargeId: rowA.ID.String(), RequestId: "apply_user_a_0001", Reason: "多充了一笔",
	})
	require.NoError(t, err)
	require.Equal(t, ticketA.Id, replayTicket.Id)

	_, err = first.ApplyMyRefund(buyerA, &v1.ApplyMyRefundRequest{
		RechargeId: rowA.ID.String(), RequestId: "apply_user_a_0001", Reason: "篡改理由",
	})
	assertCode(t, err, xerr.CommerceRequestConflict)

	balA, err := assets.MyAsset(buyerA)
	require.NoError(t, err)
	require.Equal(t, "0", balA.Available)

	minePending, err := first.GetMine(buyerA, rowA.ID.String())
	require.NoError(t, err)
	require.False(t, minePending.Order.UserRefundable)
	require.Equal(t, "ACTIVE_REFUND_EXISTS", minePending.Order.UserRefundDisabledReason)
	require.NotNil(t, minePending.Order.UserRefundTicket)
	require.Equal(t, ticketA.Id, minePending.Order.UserRefundTicket.Id)
	require.NotContains(t, minePending.String(), m.MerchantRef)

	var wg sync.WaitGroup
	approveErrs := make([]error, 2)
	approveResults := make([]*v1.RechargeRefund, 2)
	start := make(chan struct{})
	for i := range 2 {
		wg.Go(func() {
			<-start
			svc := first
			if i == 1 {
				svc = second
			}
			approveResults[i], approveErrs[i] = svc.ApproveRefundReview(opsAll, &v1.ApproveRefundReviewRequest{
				Id: ticketA.Id, Revision: ticketA.Revision, Note: "核对无误同意退款",
			})
		})
	}
	close(start)
	wg.Wait()
	var approvedCount, handledConflictCount int
	for i := range 2 {
		if approveErrs[i] == nil {
			approvedCount++
			require.Equal(t, "PENDING", approveResults[i].State)
			require.Equal(t, "2", approveResults[i].Revision)
		} else {
			assertCode(t, approveErrs[i], xerr.CommerceRefundAlreadyHandled)
			handledConflictCount++
		}
	}
	require.Equal(t, 1, approvedCount)
	require.Equal(t, 1, handledConflictCount)

	// 2. 余额不足路径 + 一屏上下文聚合（含消费留痕、绝不读卡密密文）+ 硬阻断通过 + 驳回释分与 REJECTED < 1 限制。
	rowB := seedPaidRechargeAt(t, first, m, pkg, buyerB, "review_order_b_001", true, domain.Now().Add(-2*time.Minute))
	_, err = assets.Adjust(opsAll, &v1.AdjustPointsRequest{
		OwnerId: "802", AssetType: "POINTS", Delta: "-300", Reason: "消费扣分", RequestId: "debit_buyer_b_0001",
	}, 9)
	require.NoError(t, err)

	ctx, session := first.systemSession(t.Context())
	now := domain.Now()
	postOrderID := snowflake.NextID()
	postItemID := snowflake.NextID()
	require.NoError(t, session.DB.Table("blade_commerce_order").Create(map[string]any{
		"id": postOrderID, "order_no": "P" + postOrderID.String(), "buyer_id": 802, "buyer_dept_id": 9,
		"settlement_method": "POINTS", "unit": "POINT", "total_points": 300, "completed_time": now,
		"tenant_id": "shop", "create_user": 802, "create_dept": 9, "create_time": now,
		"update_user": 802, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	catID := snowflake.NextID()
	prodID := snowflake.NextID()
	skuID := snowflake.NextID()
	require.NoError(t, session.DB.Table("blade_commerce_category").Create(map[string]any{
		"id": catID, "name": "类目", "sort": 1, "lock_version": 1, "tenant_id": "shop",
		"create_user": 901, "create_dept": 8, "create_time": now, "update_user": 901, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, session.DB.Table("blade_commerce_product").Create(map[string]any{
		"id": prodID, "category_id": catID, "code": "p_review_card", "name": "消费卡密", "delivery_type": "CARD",
		"description": "", "sort": 1, "highlights": "[]", "notice_mode": "default", "exchange_notice": "",
		"refundable": false, "lock_version": 1, "tenant_id": "shop",
		"create_user": 901, "create_dept": 8, "create_time": now, "update_user": 901, "update_time": now, "status": 2, "is_deleted": 0,
	}).Error)
	require.NoError(t, session.DB.Table("blade_commerce_sku").Create(map[string]any{
		"id": skuID, "product_id": prodID, "code": "sku_review_card", "name": "月卡", "points_price": 300,
		"sale_revision": 1, "lock_version": 1, "sort": 1, "tenant_id": "shop",
		"create_user": 901, "create_dept": 8, "create_time": now, "update_user": 901, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, session.DB.Table("blade_commerce_order_item").Create(map[string]any{
		"id": postItemID, "order_id": postOrderID, "product_id": prodID, "sku_id": skuID,
		"product_name": "消费卡密", "sku_name": "月卡", "sku_code": "sku_review_card", "sale_revision": 1,
		"delivery_type": "CARD", "points_price": 300, "quantity": 1, "total_points": 300,
		"refundable": false, "tenant_id": "shop", "create_user": 802, "create_dept": 9, "create_time": now,
	}).Error)
	batchID := snowflake.NextID()
	cardID := snowflake.NextID()
	require.NoError(t, session.DB.Table("blade_commerce_card_batch").Create(map[string]any{
		"id": batchID, "sku_id": skuID, "request_id": "batch_review_001", "source_name": "test.txt",
		"content_digest": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "card_count": 1,
		"tenant_id": "shop", "create_user": 901, "create_dept": 8, "create_time": now,
		"update_user": 901, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, session.DB.Table("blade_commerce_card").Create(map[string]any{
		"id": cardID, "sku_id": skuID, "batch_id": batchID, "ciphertext": []byte("sealed-secret"),
		"key_version": "v1", "content_hash": "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
		"order_item_id": postItemID, "sold_time": now, "tenant_id": "shop",
		"create_user": 901, "create_dept": 8, "create_time": now, "update_user": 901, "update_time": now,
		"status": 2, "is_deleted": 0,
	}).Error)
	require.NoError(t, session.DB.Table("blade_commerce_delivery").Create(map[string]any{
		"id": snowflake.NextID(), "order_item_id": postItemID, "unit_no": 1, "delivery_type": "CARD",
		"card_id": cardID, "first_viewed_at": now, "tenant_id": "shop", "create_user": 802, "create_dept": 9, "create_time": now,
	}).Error)

	ticketB, err := first.ApplyMyRefund(buyerB, &v1.ApplyMyRefundRequest{
		RechargeId: rowB.ID.String(), RequestId: "apply_user_b_0001", Reason: "余额不足测试",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", ticketB.State)

	dept8List, err := first.ListRefundReviews(opsDept8, &v1.RefundReviewListRequest{State: "PENDING_REVIEW"})
	require.NoError(t, err)
	require.EqualValues(t, 0, dept8List.PendingCount)
	require.Empty(t, dept8List.Records)

	allList, err := first.ListRefundReviews(opsAll, &v1.RefundReviewListRequest{State: "PENDING_REVIEW"})
	require.NoError(t, err)
	require.EqualValues(t, 1, allList.PendingCount)
	require.Len(t, allList.Records, 1)
	require.Equal(t, "NONE", allList.Records[0].Refund.HoldMode)

	revCtx, err := first.GetRefundReviewContext(opsAll, ticketB.Id)
	require.NoError(t, err)
	require.Equal(t, "700", revCtx.Account.AvailablePoints)
	require.Equal(t, "1000", revCtx.Account.RequiredPoints)
	require.Equal(t, "0", revCtx.Account.HeldPoints)
	require.Equal(t, "300", revCtx.Account.ShortfallPoints)
	require.Len(t, revCtx.PostPaidOrders, 1)
	require.False(t, revCtx.PostPaidOrders[0].Refundable)
	require.EqualValues(t, 1, revCtx.PostPaidOrders[0].ViewedCardCount)
	require.NotEmpty(t, revCtx.PostPaidOrders[0].FirstViewedAt)

	_, err = first.ApproveRefundReview(opsAll, &v1.ApproveRefundReviewRequest{Id: ticketB.Id, Revision: ticketB.Revision})
	assertCode(t, err, xerr.CommercePointsInsufficient)

	_, err = first.RejectRefundReview(opsAll, &v1.RejectRefundReviewRequest{Id: ticketB.Id, Revision: ticketB.Revision, Reason: "   "})
	assertCode(t, err, xerr.RequestParamError)

	rejectedB, err := first.RejectRefundReview(opsAll, &v1.RejectRefundReviewRequest{
		Id: ticketB.Id, Revision: ticketB.Revision, Reason: "已消费卡密不支持退款",
	})
	require.NoError(t, err)
	require.Equal(t, "REJECTED", rejectedB.State)
	require.Equal(t, "已消费卡密不支持退款", rejectedB.ReviewNote)

	mineAfterReject, err := first.GetMine(buyerB, rowB.ID.String())
	require.NoError(t, err)
	require.False(t, mineAfterReject.Order.UserRefundable)
	require.Equal(t, "REFUND_LIMIT_REACHED", mineAfterReject.Order.UserRefundDisabledReason)
	require.Equal(t, "REJECTED", mineAfterReject.Order.UserRefundTicket.State)
	require.Equal(t, "已消费卡密不支持退款", mineAfterReject.Order.UserRefundTicket.ReviewNote)

	_, err = first.ApplyMyRefund(buyerB, &v1.ApplyMyRefundRequest{
		RechargeId: rowB.ID.String(), RequestId: "apply_user_b_0002", Reason: "被驳回后再次申请",
	})
	assertCode(t, err, xerr.CommerceRefundLimitReached)

	// 3. PENDING 未入账路径（<60s 拒绝，>=60s 锁定 REFUND_HELD）+ 买家撤销恢复入账 + 撤销 5 次上限。
	rowPendingRecent := seedPaidRechargeAt(t, first, m, pkg, buyerC, "review_order_c_recent", false, domain.Now().Add(-10*time.Second))
	_, err = first.ApplyMyRefund(buyerC, &v1.ApplyMyRefundRequest{
		RechargeId: rowPendingRecent.ID.String(), RequestId: "apply_recent_wait01", Reason: "刚支付就退",
	})
	assertCode(t, err, xerr.CommerceConflict)

	rowC := seedPaidRechargeAt(t, first, m, pkg, buyerC, "review_order_c_grace", false, domain.Now().Add(-90*time.Second))
	prevID := ""
	for i := range 5 {
		tk, err := first.ApplyMyRefund(buyerC, &v1.ApplyMyRefundRequest{
			RechargeId: rowC.ID.String(), RequestId: fmt.Sprintf("apply_c_cancel_%02d", i), Reason: "申请再撤销",
		})
		require.NoError(t, err)
		require.NotEqual(t, prevID, tk.Id, "每次申请必须生成全新雪花 ID")
		prevID = tk.Id

		var creditState string
		require.NoError(t, session.Live("recharge_order").Where("id = ?", rowC.ID).Pluck("credit_state", &creditState).Error)
		require.Equal(t, "REFUND_HELD", creditState)

		cancelled, err := second.CancelMyRefund(buyerC, &v1.CancelMyRefundRequest{Id: tk.Id, Revision: tk.Revision})
		require.NoError(t, err)
		require.Equal(t, "CANCELLED", cancelled.State)

		require.NoError(t, session.Live("recharge_order").Where("id = ?", rowC.ID).Pluck("credit_state", &creditState).Error)
		require.Equal(t, "PENDING", creditState)
	}
	// 第 6 次触发 CANCELLED < 5 上限拦截。
	_, err = first.ApplyMyRefund(buyerC, &v1.ApplyMyRefundRequest{
		RechargeId: rowC.ID.String(), RequestId: "apply_c_cancel_06", Reason: "超上限",
	})
	assertCode(t, err, xerr.CommerceRefundLimitReached)

	// 恢复入账可正常执行入账。
	require.NoError(t, postCredit(ctx, session, rowC.ID))
	balC, err := assets.MyAsset(buyerC)
	require.NoError(t, err)
	require.Equal(t, "1000", balC.Available)

	// 4. 30 天窗口拦截、以及运营关闭商户 AllowRefund 后阻断审批与运营直退。
	rowOld := seedPaidRechargeAt(t, first, m, pkg, buyerC, "review_order_c_old", true, domain.Now().Add(-31*24*time.Hour))
	_, err = first.ApplyMyRefund(buyerC, &v1.ApplyMyRefundRequest{
		RechargeId: rowOld.ID.String(), RequestId: "apply_c_expired_01", Reason: "超期申请",
	})
	assertCode(t, err, xerr.CommerceRefundWindowExpired)

	rowCancelRace := seedPaidRechargeAt(t, first, m, pkg, buyerC, "review_order_c_race", true, domain.Now().Add(-2*time.Minute))
	tkRace, err := first.ApplyMyRefund(buyerC, &v1.ApplyMyRefundRequest{
		RechargeId: rowCancelRace.ID.String(), RequestId: "apply_c_race_00001", Reason: "撤审竞态测试",
	})
	require.NoError(t, err)

	disabledM, err := first.Configuration.SavePaymentMerchant(opsAll, &v1.SavePaymentMerchantRequest{
		Id: m.Id, Channel: m.Channel, MerchantRef: m.MerchantRef, AppRef: m.AppRef,
		Name: m.Name, Revision: m.Revision, Enabled: m.Enabled, AllowRefund: false, AllowUserRefund: false,
	})
	require.NoError(t, err)

	adminViewDisabled, err := first.GetAdmin(opsAll, rowCancelRace.ID.String())
	require.NoError(t, err)
	require.False(t, adminViewDisabled.MerchantAllowRefund)
	require.False(t, adminViewDisabled.MerchantAllowUserRefund)
	require.Equal(t, "MERCHANT_DISABLED", adminViewDisabled.RefundBlockReason)

	_, err = first.ApproveRefundReview(opsAll, &v1.ApproveRefundReviewRequest{Id: tkRace.Id, Revision: tkRace.Revision})
	assertCode(t, err, xerr.CommerceRefundDisabled)

	_, err = first.Refund(opsAll, &v1.RefundRechargeRequest{
		RechargeId: rowOld.ID.String(), RequestId: "admin_disabled_ref1", Reason: "关闭后直退",
	})
	assertCode(t, err, xerr.CommerceRefundDisabled)

	// 重新开启 AllowRefund，测试 CancelMyRefund 与 ApproveRefundReview 并发竞态。
	_, err = first.Configuration.SavePaymentMerchant(opsAll, &v1.SavePaymentMerchantRequest{
		Id: disabledM.Id, Channel: disabledM.Channel, MerchantRef: disabledM.MerchantRef, AppRef: disabledM.AppRef,
		Name: disabledM.Name, Revision: disabledM.Revision, Enabled: disabledM.Enabled, AllowRefund: true, AllowUserRefund: true,
	})
	require.NoError(t, err)

	var raceWG sync.WaitGroup
	var cancelErr, appErr error
	raceStart := make(chan struct{})
	raceWG.Go(func() {
		<-raceStart
		_, cancelErr = first.CancelMyRefund(buyerC, &v1.CancelMyRefundRequest{Id: tkRace.Id, Revision: tkRace.Revision})
	})
	raceWG.Go(func() {
		<-raceStart
		_, appErr = second.ApproveRefundReview(opsAll, &v1.ApproveRefundReviewRequest{Id: tkRace.Id, Revision: tkRace.Revision})
	})
	close(raceStart)
	raceWG.Wait()
	require.True(t, (cancelErr == nil) != (appErr == nil), "撤销与审批并发只能有一个成功: cancel=%v approve=%v", cancelErr, appErr)
	if cancelErr != nil {
		assertCode(t, cancelErr, xerr.CommerceRefundAlreadyHandled)
	}
	if appErr != nil {
		assertCode(t, appErr, xerr.CommerceRefundAlreadyHandled)
	}

	// 验证异步通知回调挂接正常触发。
	notifier.mu.Lock()
	require.NotEmpty(t, notifier.pending)
	require.NotEmpty(t, notifier.resolved)
	notifier.mu.Unlock()
}

// TestPostgreSQLRefundNotifierAndCompensation 验证真实 PostgreSQL 上 DeskRefundNotifier 失败不回滚与 24h 补偿扫描。
func TestPostgreSQLRefundNotifierAndCompensation(t *testing.T) {
	first, _, _ := rechargeFixture(t)
	recipients := &stubRecipientResolver{userIDs: []int64{901, 902}}
	desk := &stubDeskInbox{sendErr: errors.New("desk offline")}
	first.RefundNotifier = NewDeskRefundNotifier("shop", recipients, desk)

	buyer := userContext(t.Context(), "shop", 811, 8)
	opsAll := database.WithDataScope(userContext(t.Context(), "shop", 901, 8), database.DataScope{Type: database.DataScopeAll})
	m := enableMerchantWithPolicy(t, opsAll, first, "notify-pg-wx", true, true)
	_, err := first.Configuration.SavePaymentBinding(opsAll, &v1.SavePaymentBindingRequest{
		MerchantId: m.Id, Method: channel.WeChat, Enabled: true, Revision: "0",
	})
	require.NoError(t, err)
	pkg, err := first.Configuration.SaveRechargePackage(opsAll, &v1.SaveRechargePackageRequest{
		Name: "通知补偿档位", AmountFen: "1000", Points: "1000", Enabled: true, Revision: "0",
	})
	require.NoError(t, err)

	rowFresh := seedPaidRechargeAt(t, first, m, pkg, buyer, "pg_notify_fresh_01", true, domain.Now().Add(-3*time.Minute))
	ticketFresh, err := first.ApplyMyRefund(buyer, &v1.ApplyMyRefundRequest{
		RechargeId: rowFresh.ID.String(), RequestId: "pg_notify_req_0001", Reason: "通知失败不回滚",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", ticketFresh.State)

	// 另插入一条超过 24 小时的 PENDING_REVIEW 工单，应被 24h 补偿扫描过滤。
	rowOld := seedPaidRechargeAt(t, first, m, pkg, buyer, "pg_notify_old_0001", true, domain.Now().Add(-48*time.Hour))
	ticketOld, err := first.ApplyMyRefund(buyer, &v1.ApplyMyRefundRequest{
		RechargeId: rowOld.ID.String(), RequestId: "pg_notify_req_old01", Reason: "超期测试",
	})
	require.NoError(t, err)
	_, session := first.systemSession(t.Context())
	require.NoError(t, session.Table("payment_refund").Where("id = ?", ticketOld.Id).
		UpdateColumn("create_time", domain.Now().Add(-25*time.Hour)).Error)

	desk.mu.Lock()
	desk.sendErr = nil
	before := len(desk.sent)
	desk.mu.Unlock()

	require.NoError(t, first.CompensatePendingRefundNotifications(t.Context()))

	desk.mu.Lock()
	defer desk.mu.Unlock()
	require.Len(t, desk.sent, before+1)
	require.Equal(t, ticketFresh.Id, snowflake.ID(desk.sent[before].GetBizId()).String())
	require.Equal(t, "/commerce/orders?tab=refund-review&refund_id="+ticketFresh.Id, desk.sent[before].GetActionUrl())
}
