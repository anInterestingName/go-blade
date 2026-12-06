package recharge

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func TestRechargeQuerySceneIsolationAndDirectLinks(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)

	now := domain.Now()
	buyerID := snowflake.ID(701)
	accID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: buyerID, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 500, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: model.AccountActive,
	}).Error)

	seedRecharge := func(scene string, dpState string, orderID *snowflake.ID, secOffset int) (snowflake.ID, snowflake.ID) {
		recID := snowflake.NextID()
		payID := snowflake.NextID()
		ts := now.Add(time.Duration(secOffset) * time.Second)
		pricingMode := PricingModePackage
		pkgName := "百点充值包"
		if scene == model.OrderSceneDirectPurchase {
			pricingMode = PricingModeDirect
			pkgName = "直付测试商品"
		}
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": recID, "buyer_id": buyerID, "buyer_dept_id": 10, "account_id": accID,
			"request_id": fmt.Sprintf("req-q-%d", recID), "request_hash": make([]byte, 32),
			"package_id": nil, "package_revision": 0, "package_name": pkgName,
			"pricing_mode": pricingMode, "original_amount_fen": 500, "amount_fen": 500,
			"currency": channel.CNY, "points": 500, "credit_state": "CREDITED",
			"order_scene": scene, "tenant_id": "shop",
			"create_user": buyerID, "create_dept": 10, "create_time": ts, "update_user": buyerID, "update_time": ts,
			"status": 1, "is_deleted": 0,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": payID, "recharge_id": recID, "merchant_id": merchant.ID, "channel": channel.Alipay,
			"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
			"merchant_order_no": payID.String(), "channel_trade_no": "tr-" + payID.String(), "state": "PAID",
			"paid_at": ts, "expires_at": ts.Add(15 * time.Minute), "tenant_id": "shop",
			"create_time": ts, "update_time": ts,
		}).Error)
		var dpID snowflake.ID
		if scene == model.OrderSceneDirectPurchase {
			dpID = snowflake.NextID()
			require.NoError(t, db.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
				ID: dpID, RechargeID: recID, BuyerID: buyerID, BuyerDeptID: 10,
				ProductID: snowflake.NextID(), SKUID: snowflake.NextID(), SaleRevision: 1,
				DeliveryType: model.DeliveryCard, ProductName: "直付测试商品", SKUName: "月卡",
				Quantity: 1, UnitPoints: 500, TotalPoints: 500, CashPoints: 500, CashAmountFen: 500,
				CashMethod: channel.Alipay, IntentState: dpState, OrderID: orderID,
				TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: ts, UpdateUser: buyerID, UpdateTime: ts, Status: 1,
			}).Error)
		}
		return recID, dpID
	}

	directOrderID := snowflake.NextID()
	recNorm, _ := seedRecharge(model.OrderSceneRecharge, "", nil, 1)
	recDPDone, dpDone := seedRecharge(model.OrderSceneDirectPurchase, model.DirectPurchaseStateCompleted, &directOrderID, 2)
	recDPFallback, dpFallback := seedRecharge(model.OrderSceneDirectPurchase, model.DirectPurchaseStateFallbackCredited, nil, 3)

	buyerCtx := directPayBuyerCtx(buyerID.Int64())
	opsCtx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 10},
	)

	// 1. 买家 ListMine 强制隔离：仅返回 RECHARGE，绝不混入 DIRECT_PURCHASE。
	mine, err := svc.ListMine(buyerCtx, &v1.RechargeListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, "1", mine.Total)
	require.Len(t, mine.Records, 1)
	require.Equal(t, recNorm.String(), mine.Records[0].Id)
	require.Equal(t, model.OrderSceneRecharge, mine.Records[0].OrderScene)
	require.Empty(t, mine.Records[0].DirectPurchaseId)
	require.Empty(t, mine.Records[0].DirectOrderId)

	// 2. 运营端 ListAdmin 支持 order_scene="" / "RECHARGE" / "DIRECT_PURCHASE"，非法值返回 400。
	allAdmin, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, "3", allAdmin.Total)
	require.Len(t, allAdmin.Records, 3)

	onlyRecharge, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, OrderScene: model.OrderSceneRecharge})
	require.NoError(t, err)
	require.Equal(t, "1", onlyRecharge.Total)
	require.Equal(t, recNorm.String(), onlyRecharge.Records[0].Order.Id)
	require.Equal(t, model.OrderSceneRecharge, onlyRecharge.Records[0].Order.OrderScene)
	require.Empty(t, onlyRecharge.Records[0].Order.DirectPurchaseId)
	require.Empty(t, onlyRecharge.Records[0].Order.DirectOrderId)

	onlyDirect, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, OrderScene: model.OrderSceneDirectPurchase})
	require.NoError(t, err)
	require.Equal(t, "2", onlyDirect.Total)
	require.Len(t, onlyDirect.Records, 2)
	// 按 create_time DESC：先返回 recDPFallback，再返回 recDPDone。
	require.Equal(t, recDPFallback.String(), onlyDirect.Records[0].Order.Id)
	require.Equal(t, model.OrderSceneDirectPurchase, onlyDirect.Records[0].Order.OrderScene)
	require.Equal(t, dpFallback.String(), onlyDirect.Records[0].Order.DirectPurchaseId)
	require.Empty(t, onlyDirect.Records[0].Order.DirectOrderId)

	require.Equal(t, recDPDone.String(), onlyDirect.Records[1].Order.Id)
	require.Equal(t, model.OrderSceneDirectPurchase, onlyDirect.Records[1].Order.OrderScene)
	require.Equal(t, dpDone.String(), onlyDirect.Records[1].Order.DirectPurchaseId)
	require.Equal(t, directOrderID.String(), onlyDirect.Records[1].Order.DirectOrderId)

	_, err = svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, OrderScene: "INVALID_SCENE"})
	assertCommerceCode(t, err, xerr.RequestParamError)

	// 2.1 direct_purchase_state 服务端精确过滤与分页（FALLBACK_CREDITED）。
	recDPFallback2, dpFallback2 := seedRecharge(model.OrderSceneDirectPurchase, model.DirectPurchaseStateFallbackCredited, nil, 4)
	fallbackAll, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{
		Current: 1, Size: 20, DirectPurchaseState: model.DirectPurchaseStateFallbackCredited,
	})
	require.NoError(t, err)
	require.Equal(t, "2", fallbackAll.Total)
	require.Len(t, fallbackAll.Records, 2)
	require.Equal(t, recDPFallback2.String(), fallbackAll.Records[0].Order.Id)
	require.Equal(t, dpFallback2.String(), fallbackAll.Records[0].Order.DirectPurchaseId)
	require.Equal(t, recDPFallback.String(), fallbackAll.Records[1].Order.Id)

	fallbackPage2, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{
		Current: 2, Size: 1, OrderScene: model.OrderSceneDirectPurchase, DirectPurchaseState: model.DirectPurchaseStateFallbackCredited,
	})
	require.NoError(t, err)
	require.Equal(t, "2", fallbackPage2.Total)
	require.Len(t, fallbackPage2.Records, 1)
	require.Equal(t, recDPFallback.String(), fallbackPage2.Records[0].Order.Id)

	_, err = svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, DirectPurchaseState: "UNKNOWN"})
	assertCommerceCode(t, err, xerr.RequestParamError)

	// 3. 运营端 GetAdmin 同样填充 order_scene、direct_purchase_id、direct_order_id。
	detail, err := svc.GetAdmin(opsCtx, recDPDone.String())
	require.NoError(t, err)
	require.Equal(t, model.OrderSceneDirectPurchase, detail.Order.OrderScene)
	require.Equal(t, dpDone.String(), detail.Order.DirectPurchaseId)
	require.Equal(t, directOrderID.String(), detail.Order.DirectOrderId)
}

type mockRechargeBuyerDirectory struct {
	users []*systemv1.ReferencedUserLabel
	err   error
	calls [][]string
}

func (m *mockRechargeBuyerDirectory) ResolveReferencedUserLabels(_ context.Context, req *systemv1.ResolveReferencedUserLabelsRequest, _ ...grpc.CallOption) (*systemv1.ResolveReferencedUserLabelsResponse, error) {
	if req.GetPurpose() != systemv1.ReferencedUserPurpose_REFERENCED_USER_PURPOSE_COMMERCE_ORDER_BUYER {
		return nil, status.Error(codes.PermissionDenied, "unexpected purpose")
	}
	m.calls = append(m.calls, req.GetUserIds())
	if m.err != nil {
		return nil, m.err
	}
	kw := strings.TrimSpace(req.GetKeyword())
	var out []*systemv1.ReferencedUserLabel
	for _, u := range m.users {
		if len(req.UserIds) > 0 {
			matched := false
			for _, id := range req.UserIds {
				if u.GetId() == id {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		if kw != "" && !strings.HasPrefix(u.GetName(), kw) && !strings.HasPrefix(u.GetAccount(), kw) {
			continue
		}
		out = append(out, u)
	}
	return &systemv1.ResolveReferencedUserLabelsResponse{Users: out}, nil
}

func TestAdminRechargeBuyerKeywordAndLabels(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)

	now := domain.Now()
	seedBuyerRecharge := func(buyerID snowflake.ID, sec int) snowflake.ID {
		accID := snowflake.NextID()
		require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
			ID: accID, OwnerID: buyerID, OwnerDeptID: 10, AssetType: model.AssetPoints,
			Available: 500, LockVersion: 1, StateRevision: 1, TenantID: "shop",
			CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: model.AccountActive,
		}).Error)
		recID := snowflake.NextID()
		payID := snowflake.NextID()
		ts := now.Add(time.Duration(sec) * time.Second)
		require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
			"id": recID, "buyer_id": buyerID, "buyer_dept_id": 10, "account_id": accID,
			"request_id": fmt.Sprintf("req-b-%d", recID), "request_hash": make([]byte, 32),
			"package_id": nil, "package_revision": 0, "package_name": "测试档位",
			"pricing_mode": PricingModePackage, "original_amount_fen": 500, "amount_fen": 500,
			"currency": channel.CNY, "points": 500, "credit_state": "CREDITED",
			"order_scene": model.OrderSceneRecharge, "tenant_id": "shop",
			"create_user": buyerID, "create_dept": 10, "create_time": ts, "update_user": buyerID, "update_time": ts,
			"status": 1, "is_deleted": 0,
		}).Error)
		require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
			"id": payID, "recharge_id": recID, "merchant_id": merchant.ID, "channel": channel.Alipay,
			"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
			"merchant_order_no": payID.String(), "channel_trade_no": "tr-" + payID.String(), "state": "PAID",
			"paid_at": ts, "expires_at": ts.Add(15 * time.Minute), "tenant_id": "shop",
			"create_time": ts, "update_time": ts,
		}).Error)
		return recID
	}

	rec1 := seedBuyerRecharge(701, 1)
	rec2 := seedBuyerRecharge(702, 2)

	opsCtx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 10},
	)

	// 1. BuyerClient 为空时，ListAdmin 与 GetAdmin 优雅降级为空串；精确雪花 ID 仍可直接检索。
	noClientPage, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, BuyerKeyword: "701"})
	require.NoError(t, err)
	require.Equal(t, "1", noClientPage.Total)
	require.Equal(t, rec1.String(), noClientPage.Records[0].Order.Id)
	require.Empty(t, noClientPage.Records[0].BuyerName)
	require.Empty(t, noClientPage.Records[0].BuyerAccount)

	noClientDetail, err := svc.GetAdmin(opsCtx, rec2.String())
	require.NoError(t, err)
	require.Empty(t, noClientDetail.BuyerName)
	require.Empty(t, noClientDetail.BuyerAccount)

	// 2. 注入 BuyerClient 后：列表与详情附着买家显示名称与账号摘要。
	dir := &mockRechargeBuyerDirectory{
		users: []*systemv1.ReferencedUserLabel{
			{Id: "701", Account: "linxm", Name: "林晓明"},
			{Id: "702", Account: "chensy", Name: "陈思远"},
		},
	}
	svc.BuyerClient = dir

	allPage, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, "2", allPage.Total)
	require.Equal(t, "陈思远", allPage.Records[0].BuyerName)
	require.Equal(t, "chensy", allPage.Records[0].BuyerAccount)
	require.Equal(t, "林晓明", allPage.Records[1].BuyerName)
	require.Equal(t, "linxm", allPage.Records[1].BuyerAccount)

	detail, err := svc.GetAdmin(opsCtx, rec1.String())
	require.NoError(t, err)
	require.Equal(t, "林晓明", detail.BuyerName)
	require.Equal(t, "linxm", detail.BuyerAccount)

	// 3. 非 ID 关键词按批次检索并复用到结果附着；0 匹配直接返回空页。
	dir.calls = nil
	kwPage, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, BuyerKeyword: "陈思"})
	require.NoError(t, err)
	require.Equal(t, "1", kwPage.Total)
	require.Len(t, kwPage.Records, 1)
	require.Equal(t, rec2.String(), kwPage.Records[0].Order.Id)
	require.Equal(t, "陈思远", kwPage.Records[0].BuyerName)
	require.Equal(t, "chensy", kwPage.Records[0].BuyerAccount)
	require.Len(t, dir.calls, 1)

	emptyPage, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, BuyerKeyword: "不存在的用户"})
	require.NoError(t, err)
	require.Equal(t, "0", emptyPage.Total)
	require.Empty(t, emptyPage.Records)

	// 4. RPC 异常时：无关键词列表与详情优雅降级为空串；关键词搜索返回可用性错误。
	dir.err = status.Error(codes.Unavailable, "system down")
	degradedList, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Equal(t, "2", degradedList.Total)
	require.Empty(t, degradedList.Records[0].BuyerName)
	require.Empty(t, degradedList.Records[0].BuyerAccount)

	degradedDetail, err := svc.GetAdmin(opsCtx, rec1.String())
	require.NoError(t, err)
	require.Empty(t, degradedDetail.BuyerName)
	require.Empty(t, degradedDetail.BuyerAccount)

	_, err = svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, BuyerKeyword: "陈思"})
	require.Error(t, err)
	require.Equal(t, codes.Unavailable, status.Code(err))

	// 5. 纯数字关键词兼顾精确 buyer_id 与账号/昵称前缀匹配，并在 System 不可用时降级为精确 ID。
	degradedNumeric, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, BuyerKeyword: "701"})
	require.NoError(t, err)
	require.Equal(t, "1", degradedNumeric.Total)
	require.Len(t, degradedNumeric.Records, 1)
	require.Equal(t, rec1.String(), degradedNumeric.Records[0].Order.Id)

	dir.err = nil
	dir.users = []*systemv1.ReferencedUserLabel{
		{Id: "701", Account: "linxm", Name: "林晓明"},
		{Id: "702", Account: "70100", Name: "陈思远"},
	}
	numericBoth, err := svc.ListAdmin(opsCtx, &v1.AdminRechargeListRequest{Current: 1, Size: 20, BuyerKeyword: "701"})
	require.NoError(t, err)
	require.Equal(t, "2", numericBoth.Total)
	require.Len(t, numericBoth.Records, 2)
	require.Equal(t, rec2.String(), numericBoth.Records[0].Order.Id)
	require.Equal(t, "陈思远", numericBoth.Records[0].BuyerName)
	require.Equal(t, "70100", numericBoth.Records[0].BuyerAccount)
	require.Equal(t, rec1.String(), numericBoth.Records[1].Order.Id)
	require.Equal(t, "林晓明", numericBoth.Records[1].BuyerName)
	require.Equal(t, "linxm", numericBoth.Records[1].BuyerAccount)
}

func TestDirectPurchaseStateMachineAndRefundReviewFields(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	var merchant struct {
		ID snowflake.ID `gorm:"column:id"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_merchant").Select("id").Take(&merchant).Error)
	require.NoError(t, db.Table("blade_commerce_payment_merchant").
		Where("id = ?", merchant.ID).
		Updates(map[string]any{"allow_refund": true, "allow_user_refund": true}).Error)

	now := domain.Now()
	buyerCtx := directPayBuyerCtx(701)
	opsCtx := database.WithDataScope(directPayBuyerCtx(1), database.DataScope{Type: database.DataScopeAll})
	_, sysSession := svc.systemSession(t.Context())

	// 1. H20: GetMine 隔离 DIRECT_PURCHASE 订单；evaluateUserRefundEligibility 按场景与 intent_state 精确判定。
	recDone, _, payDone := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateCompleted, "CREDITED", "PAID")
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = ?", payDone).
		Update("paid_at", now.Add(-time.Minute)).Error)

	_, err := svc.GetMine(buyerCtx, recDone.String())
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	ok, reason := evaluateUserRefundEligibility(orderRow{
		OrderScene: model.OrderSceneDirectPurchase, DirectIntentState: model.DirectPurchaseStateCompleted,
		PaymentState: "PAID", CreditState: "CREDITED", PaidAt: &now,
		MerchantAllowRefund: true, MerchantAllowUserRefund: true,
	}, nil, model.AccountActive, now)
	require.False(t, ok)
	require.Equal(t, "DIRECT_ORDER_COMPLETED", reason)

	ok, reason = evaluateUserRefundEligibility(orderRow{
		OrderScene: model.OrderSceneDirectPurchase, DirectIntentState: model.DirectPurchaseStatePaidPendingFulfill,
		PaymentState: "PAID", CreditState: "PENDING", PaidAt: &now,
		MerchantAllowRefund: true, MerchantAllowUserRefund: true,
	}, nil, model.AccountActive, now)
	require.False(t, ok)
	require.Equal(t, "DIRECT_ORDER_NOT_REFUNDABLE", reason)

	ok, reason = evaluateUserRefundEligibility(orderRow{
		OrderScene: model.OrderSceneDirectPurchase, DirectIntentState: model.DirectPurchaseStateFallbackCredited,
		PaymentState: "PAID", CreditState: "CREDITED", PaidAt: &now,
		MerchantAllowRefund: true, MerchantAllowUserRefund: true,
	}, nil, model.AccountActive, now)
	require.True(t, ok)
	require.Empty(t, reason)

	ok, reason = evaluateUserRefundEligibility(orderRow{
		OrderScene:   model.OrderSceneRecharge,
		PaymentState: "PAID", CreditState: "CREDITED", PaidAt: &now,
		MerchantAllowRefund: true, MerchantAllowUserRefund: true,
	}, nil, model.AccountActive, now)
	require.True(t, ok)
	require.Empty(t, reason)

	// 2. H19: CancelMine 拒绝 DIRECT_PURCHASE 订单；closePaymentAndReleasePromo 关单同步置 direct_purchase.intent_state = CLOSED。
	recUnpaid, dpUnpaid, payUnpaid := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	_, err = svc.CancelMine(buyerCtx, recUnpaid.String())
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)

	lease := now.Add(time.Minute)
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = ?", payUnpaid).
		Update("next_check_at", lease).Error)
	require.NoError(t, closePaymentAndReleasePromo(t.Context(), sysSession, recUnpaid, payUnpaid, lease))

	var closedDP model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpUnpaid).Take(&closedDP).Error)
	require.Equal(t, model.DirectPurchaseStateClosed, closedDP.IntentState)
	var closedCreditState string
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = ?", recUnpaid).Pluck("credit_state", &closedCreditState).Error)
	require.Equal(t, "CANCELLED", closedCreditState)

	// 3. M5: confirmPaidInternal 遇 fact.HasRefund == true 时同样锁定并将 UNPAID direct_purchase 置为 CLOSED。
	recRefundFact, dpRefundFact, payRefundFact := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateUnpaid, "UNPAID", "PENDING")
	var rowRefundFact orderRow
	require.NoError(t, orderQuery(sysSession).Where("r.id = ?", recRefundFact).Take(&rowRefundFact).Error)
	route, err := svc.Configuration.ReadMerchantCredential(t.Context(), sysSession, merchant.ID, 0)
	require.NoError(t, err)
	isDirect, err := confirmPaidInternal(t.Context(), sysSession, rowRefundFact, route, channel.Payment{
		State:       channel.PaymentPaid,
		OrderNo:     rowRefundFact.MerchantOrderNo,
		TradeNo:     "tr-hasrefund-" + payRefundFact.String(),
		MerchantRef: route.MerchantRef,
		AppRef:      route.AppRef,
		Method:      rowRefundFact.Method,
		AmountFen:   rowRefundFact.AmountFen,
		Currency:    rowRefundFact.Currency,
		PaidAt:      now,
		HasRefund:   true,
	})
	require.NoError(t, err)
	require.True(t, isDirect)

	var closedAfterHasRefund model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpRefundFact).Take(&closedAfterHasRefund).Error)
	require.Equal(t, model.DirectPurchaseStateClosed, closedAfterHasRefund.IntentState)
	var heldCreditState string
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = ?", recRefundFact).Pluck("credit_state", &heldCreditState).Error)
	require.Equal(t, "REFUND_HELD", heldCreditState)

	// 4. M6: ListRefundReviews 与 GetRefundReviewContext 补全直付与优惠字段。
	recReview, dpReview, payReview := seedPaidDirectFixture(t, db, merchant.ID, model.DirectPurchaseStateFallbackCredited, "CREDITED", "PAID")
	directOrderID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpReview).
		Update("order_id", directOrderID).Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = ?", recReview).Updates(map[string]any{
		"original_amount_fen": 1000,
		"discount_amount_fen": 200,
		"amount_fen":          800,
		"promo_bonus_points":  50,
		"promo_code_snapshot": "SAVE20",
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Where("id = ?", payReview).
		Update("paid_at", now.Add(-time.Minute)).Error)

	refundID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_payment_refund").Create(map[string]any{
		"id":                 refundID,
		"tenant_id":          "shop",
		"payment_id":         payReview,
		"merchant_id":        merchant.ID,
		"request_id":         "review_m6_" + refundID.String(),
		"merchant_refund_no": "R" + refundID.String(),
		"reason":             "M6字段验证",
		"state":              "PENDING_REVIEW",
		"initiator_type":     "USER",
		"hold_mode":          "NONE",
		"revision":           1,
		"create_user":        701,
		"create_time":        now,
		"update_user":        701,
		"update_time":        now,
	}).Error)

	reviewList, err := svc.ListRefundReviews(opsCtx, &v1.RefundReviewListRequest{Current: 1, Size: 20, State: "PENDING_REVIEW"})
	require.NoError(t, err)
	require.Equal(t, "1", reviewList.Total)
	require.Len(t, reviewList.Records, 1)
	listOrder := reviewList.Records[0].Recharge.Order
	require.Equal(t, model.OrderSceneDirectPurchase, listOrder.OrderScene)
	require.Equal(t, dpReview.String(), listOrder.DirectPurchaseId)
	require.Equal(t, directOrderID.String(), listOrder.DirectOrderId)
	require.Equal(t, "1000", listOrder.OriginalAmountFen)
	require.Equal(t, "200", listOrder.DiscountAmountFen)
	require.Equal(t, "50", listOrder.PromoBonusPoints)
	require.Equal(t, "SAVE20", listOrder.PromoCode)

	reviewCtx, err := svc.GetRefundReviewContext(opsCtx, refundID.String())
	require.NoError(t, err)
	ctxOrder := reviewCtx.Recharge.Order
	require.Equal(t, model.OrderSceneDirectPurchase, ctxOrder.OrderScene)
	require.Equal(t, dpReview.String(), ctxOrder.DirectPurchaseId)
	require.Equal(t, directOrderID.String(), ctxOrder.DirectOrderId)
	require.Equal(t, "1000", ctxOrder.OriginalAmountFen)
	require.Equal(t, "200", ctxOrder.DiscountAmountFen)
	require.Equal(t, "50", ctxOrder.PromoBonusPoints)
	require.Equal(t, "SAVE20", ctxOrder.PromoCode)
}
