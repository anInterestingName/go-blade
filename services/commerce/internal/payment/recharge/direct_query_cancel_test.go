package recharge

import (
	"context"
	"fmt"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubCancelChannelAdapter struct {
	channel.Adapter
	queryFn func(context.Context, string) (channel.Payment, error)
	closeFn func(context.Context, string) (channel.PaymentState, error)
}

func (a stubCancelChannelAdapter) QueryPayment(ctx context.Context, orderNo string) (channel.Payment, error) {
	return a.queryFn(ctx, orderNo)
}

func (a stubCancelChannelAdapter) ClosePayment(ctx context.Context, orderNo string) (channel.PaymentState, error) {
	return a.closeFn(ctx, orderNo)
}

func TestListAndGetMyDirectPurchases(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)

	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)
	// 开启商户退款与用户自助退款双开关，验证 FALLBACK_CREDITED 可退性。
	require.NoError(t, db.Table("blade_commerce_payment_merchant").
		Where("id = ?", merchant.ID).
		Updates(map[string]any{"allow_refund": true, "allow_user_refund": true}).Error)

	now := domain.Now()
	// 1. 买家 701：一笔 UNPAID（含二维码指令）、一笔 COMPLETED、一笔 FALLBACK_CREDITED（已入账且可自助退款）。
	recUnpaid, dpUnpaid, _ := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	kind, val := "QR", "https://qr.example.test/unpaid"
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("recharge_id = ?", recUnpaid).
		Updates(map[string]any{"checkout_kind": kind, "checkout_value": val, "expires_at": now.Add(10 * time.Minute)}).Error)

	recDone, dpDone, _ := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateCompleted, "CREDITED", "PAID")
	orderID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpDone).
		Updates(map[string]any{"order_id": orderID, "create_time": now.Add(time.Second)}).Error)
	_ = recDone

	recFB, dpFB, payFB := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateFallbackCredited, "CREDITED", "PAID")
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = ?", payFB).
		Updates(map[string]any{"paid_at": now.Add(-time.Minute)}).Error)
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpFB).
		Updates(map[string]any{"fallback_reason": model.FallbackReasonOutOfStock, "create_time": now.Add(2 * time.Second)}).Error)
	_ = recFB

	ctx701 := directPayBuyerCtx(701)
	listAll, err := svc.ListMyDirectPurchases(ctx701, &v1.DirectPurchaseListRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Equal(t, "3", listAll.Total)
	require.Len(t, listAll.Records, 3)
	// 按 create_time DESC, id DESC 排序：dpFB -> dpDone -> dpUnpaid。
	require.Equal(t, dpFB.String(), listAll.Records[0].Id)
	require.True(t, listAll.Records[0].UserRefundable)
	require.Equal(t, model.FallbackReasonOutOfStock, listAll.Records[0].FallbackReason)
	require.Equal(t, dpDone.String(), listAll.Records[1].Id)
	require.False(t, listAll.Records[1].UserRefundable)
	require.Equal(t, "DIRECT_ORDER_COMPLETED", listAll.Records[1].UserRefundDisabledReason)
	require.Equal(t, orderID.String(), listAll.Records[1].OrderId)
	require.Equal(t, dpUnpaid.String(), listAll.Records[2].Id)
	require.False(t, listAll.Records[2].UserRefundable)

	// 按 intent_state 筛选。
	listUnpaid, err := svc.ListMyDirectPurchases(ctx701, &v1.DirectPurchaseListRequest{
		Current: 1, Size: 10, IntentState: model.DirectPurchaseStateUnpaid,
	})
	require.NoError(t, err)
	require.Equal(t, "1", listUnpaid.Total)
	require.Equal(t, dpUnpaid.String(), listUnpaid.Records[0].Id)

	// 非法 intent_state 返回 400。
	_, err = svc.ListMyDirectPurchases(ctx701, &v1.DirectPurchaseListRequest{IntentState: "BAD_STATE"})
	assertCommerceCode(t, err, xerr.RequestParamError)

	// 跨买家隔离：702 无法看到 701 的直付记录。
	ctx702 := directPayBuyerCtx(702)
	list702, err := svc.ListMyDirectPurchases(ctx702, &v1.DirectPurchaseListRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Equal(t, "0", list702.Total)
	_, err = svc.GetMyDirectPurchase(ctx702, dpUnpaid.String())
	require.Error(t, err)

	// GetMyDirectPurchase 未过期 UNPAID 返回收银指令，过期后不返回。
	detailUnpaid, err := svc.GetMyDirectPurchase(ctx701, dpUnpaid.String())
	require.NoError(t, err)
	require.NotNil(t, detailUnpaid.Instruction)
	require.Equal(t, "QR", detailUnpaid.Instruction.Kind)
	require.Equal(t, val, detailUnpaid.Instruction.Value)

	require.NoError(t, db.Table("blade_commerce_payment_order").Where("recharge_id = ?", recUnpaid).
		Update("expires_at", now.Add(-time.Second)).Error)
	detailExpired, err := svc.GetMyDirectPurchase(ctx701, dpUnpaid.String())
	require.NoError(t, err)
	require.Nil(t, detailExpired.Instruction)
}

func TestCancelMyDirectPurchase(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)
	ctx := directPayBuyerCtx(701)

	// 1. 非 EPAY 渠道待支付单：先查单再 ClosePayment，原子置 CLOSED/CANCELLED。
	rec1, dp1, pay1 := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	closeCalls := 0
	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return stubCancelChannelAdapter{
			queryFn: func(_ context.Context, orderNo string) (channel.Payment, error) {
				require.Equal(t, pay1.String(), orderNo)
				return channel.Payment{State: channel.PaymentPending, OrderNo: orderNo}, nil
			},
			closeFn: func(_ context.Context, orderNo string) (channel.PaymentState, error) {
				closeCalls++
				return channel.PaymentClosed, nil
			},
		}, nil
	}
	canceled, err := svc.CancelMyDirectPurchase(ctx, dp1.String())
	require.NoError(t, err)
	require.Equal(t, model.DirectPurchaseStateClosed, canceled.IntentState)
	require.Equal(t, 1, closeCalls)

	var payState, creditState string
	var payRow struct {
		State string `gorm:"column:state"`
	}
	var recRow struct {
		CreditState string `gorm:"column:credit_state"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_order").Select("state").Where("id = ?", pay1).Take(&payRow).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Select("credit_state").Where("id = ?", rec1).Take(&recRow).Error)
	payState, creditState = payRow.State, recRow.CreditState
	require.Equal(t, "CLOSED", payState)
	require.Equal(t, "CANCELLED", creditState)

	// 幂等重入不重复调渠道关单。
	canceledAgain, err := svc.CancelMyDirectPurchase(ctx, dp1.String())
	require.NoError(t, err)
	require.Equal(t, model.DirectPurchaseStateClosed, canceledAgain.IntentState)
	require.Equal(t, 1, closeCalls)

	// 2. 取消瞬间渠道已实收：立即 confirmPaid 推进 PAID_PENDING_FULFILL 并返回 48205，不关单。
	rec2, dp2, pay2 := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return stubCancelChannelAdapter{
			queryFn: func(_ context.Context, orderNo string) (channel.Payment, error) {
				return channel.Payment{
					State:       channel.PaymentPaid,
					OrderNo:     pay2.String(),
					TradeNo:     "ali-paid-on-cancel",
					MerchantRef: "20880001",
					AppRef:      "20260001",
					Method:      channel.Alipay,
					AmountFen:   500,
					Currency:    channel.CNY,
					PaidAt:      domain.Now(),
				}, nil
			},
			closeFn: func(context.Context, string) (channel.PaymentState, error) {
				t.Fatal("已实收订单不得调用 ClosePayment")
				return channel.PaymentClosed, nil
			},
		}, nil
	}
	_, err = svc.CancelMyDirectPurchase(ctx, dp2.String())
	assertCommerceCode(t, err, xerr.CommerceConflict)
	var dp2Row struct {
		IntentState string `gorm:"column:intent_state"`
	}
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Select("intent_state").Where("id = ?", dp2).Take(&dp2Row).Error)
	require.Equal(t, model.DirectPurchaseStatePaidPendingFulfill, dp2Row.IntentState)
	_ = rec2

	// 3. 已成交订单禁止取消，返回 48205。
	_, dpDone, _ := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateCompleted, "CREDITED", "PAID")
	_, err = svc.CancelMyDirectPurchase(ctx, dpDone.String())
	assertCommerceCode(t, err, xerr.CommerceConflict)

	// 4. EPAY V1 渠道待支付单允许先本地关闭（不调用 ClosePayment）。
	epayMerchant, err := svc.Configuration.SavePaymentMerchant(ctx, &v1.SavePaymentMerchantRequest{
		Channel:          channel.Epay,
		MerchantRef:      "epay-m1",
		GatewayUrl:       "https://epay.example.test",
		Name:             "epay",
		Revision:         "0",
		Enabled:          true,
		CredentialFields: map[string]string{"merchant_key": "epay-key"},
	})
	require.NoError(t, err)
	epayMerchantID, err := domain.ID(epayMerchant.Id)
	require.NoError(t, err)
	_, dpEpay, payEpay := seedPaidDirectFixture(t, db, epayMerchantID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = ?", payEpay).
		Update("channel", channel.Epay).Error)
	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return stubCancelChannelAdapter{
			queryFn: func(_ context.Context, orderNo string) (channel.Payment, error) {
				return channel.Payment{State: channel.PaymentPending, OrderNo: orderNo}, nil
			},
			closeFn: func(context.Context, string) (channel.PaymentState, error) {
				t.Fatal("EPAY V1 不应调用 ClosePayment")
				return channel.PaymentClosed, nil
			},
		}, nil
	}
	epayCanceled, err := svc.CancelMyDirectPurchase(ctx, dpEpay.String())
	require.NoError(t, err)
	require.Equal(t, model.DirectPurchaseStateClosed, epayCanceled.IntentState)
}

func TestDirectPurchaseRefundGuardsAndScopedPermission(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)
	require.NoError(t, db.Table("blade_commerce_payment_merchant").
		Where("id = ?", merchant.ID).
		Updates(map[string]any{"allow_refund": true, "allow_user_refund": true}).Error)

	now := domain.Now()
	ctx := directPayBuyerCtx(701)

	// 1. COMPLETED 直付单调用 ApplyMyRefund 与运营 Refund 均返回 48236。
	recDone, _, _ := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateCompleted, "CREDITED", "PAID")
	_, err := svc.ApplyMyRefund(ctx, &v1.ApplyMyRefundRequest{
		RechargeId: recDone.String(),
		RequestId:  "direct-refund-done-01",
		Reason:     "想退货",
	})
	assertCommerceCode(t, err, xerr.CommerceDirectOrderRefundBlocked)

	adminCtx := database.WithDataScope(directPayBuyerCtx(1), database.DataScope{Type: database.DataScopeAll})
	_, err = svc.Refund(adminCtx, &v1.RefundRechargeRequest{
		RechargeId: recDone.String(),
		RequestId:  "admin-refund-done-01",
		Reason:     "运营误操作测试",
	})
	assertCommerceCode(t, err, xerr.CommerceDirectOrderRefundBlocked)

	// 2. PAID_PENDING_FULFILL 与 UNPAID 也拦截返回 48236。
	recPending, _, _ := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStatePaidPendingFulfill, "PENDING", "PAID")
	_, err = svc.ApplyMyRefund(ctx, &v1.ApplyMyRefundRequest{
		RechargeId: recPending.String(),
		RequestId:  "direct-refund-pend-01",
		Reason:     "等待成交中想退",
	})
	assertCommerceCode(t, err, xerr.CommerceDirectOrderRefundBlocked)

	// 3. FALLBACK_CREDITED 直付单允许自助申请与撤回，即使仅持 commerce:shop:redeem 权限（directOnly=true）。
	recFB, _, payFB := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateFallbackCredited, "CREDITED", "PAID")
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = ?", payFB).
		Update("paid_at", now.Add(-time.Minute)).Error)
	require.NoError(t, db.Table("blade_commerce_asset_account").
		Where("owner_id = ?", 701).
		Update("available", 500).Error)

	ticket, err := svc.ApplyMyRefundScoped(ctx, &v1.ApplyMyRefundRequest{
		RechargeId: recFB.String(),
		RequestId:  "direct-refund-fb-0001",
		Reason:     "商品售罄转余额，申请原路退款",
	}, true)
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", ticket.State)

	canceledTicket, err := svc.CancelMyRefundScoped(ctx, &v1.CancelMyRefundRequest{
		Id:       ticket.Id,
		Revision: ticket.Revision,
	}, true)
	require.NoError(t, err)
	require.Equal(t, "CANCELLED", canceledTicket.State)

	// 4. directOnly=true 禁止越权操作普通 RECHARGE 订单。
	recNorm := snowflake.NextID()
	payNorm := snowflake.NextID()
	accNorm := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accNorm, OwnerID: 701, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 1000, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 701, CreateDept: 10, CreateTime: now, UpdateUser: 701, UpdateTime: now, Status: model.AccountActive,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recNorm, "buyer_id": 701, "buyer_dept_id": 10, "account_id": accNorm,
		"request_id": fmt.Sprintf("norm-rec-%d", recNorm), "request_hash": make([]byte, 32),
		"package_id": nil, "package_revision": 0, "package_name": "普通充值",
		"pricing_mode": PricingModeCustom, "original_amount_fen": 1000, "amount_fen": 1000,
		"currency": channel.CNY, "points": 1000, "credit_state": "CREDITED",
		"order_scene": model.OrderSceneRecharge, "tenant_id": "shop",
		"create_user": 701, "create_dept": 10, "create_time": now, "update_user": 701, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": payNorm, "recharge_id": recNorm, "merchant_id": merchant.ID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": payNorm.String(), "state": "PAID", "paid_at": now.Add(-time.Minute),
		"expires_at": now.Add(15 * time.Minute), "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	_, err = svc.ApplyMyRefundScoped(ctx, &v1.ApplyMyRefundRequest{
		RechargeId: recNorm.String(),
		RequestId:  "norm-refund-forbid-01",
		Reason:     "越权尝试",
	}, true)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 具备充值权限时（directOnly=false）可正常提交普通充值单退款，且在 directOnly=true 时仍拒绝撤回。
	normTicket, err := svc.ApplyMyRefundScoped(ctx, &v1.ApplyMyRefundRequest{
		RechargeId: recNorm.String(),
		RequestId:  "norm-refund-allow-001",
		Reason:     "正常充值退款",
	}, false)
	require.NoError(t, err)
	_, err = svc.CancelMyRefundScoped(ctx, &v1.CancelMyRefundRequest{
		Id: normTicket.Id, Revision: normTicket.Revision,
	}, true)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}
