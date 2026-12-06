package recharge

import (
	"context"
	"fmt"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/stretchr/testify/require"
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

	// 3. 运营端 GetAdmin 同样填充 order_scene、direct_purchase_id、direct_order_id。
	detail, err := svc.GetAdmin(opsCtx, recDPDone.String())
	require.NoError(t, err)
	require.Equal(t, model.OrderSceneDirectPurchase, detail.Order.OrderScene)
	require.Equal(t, dpDone.String(), detail.Order.DirectPurchaseId)
	require.Equal(t, directOrderID.String(), detail.Order.DirectOrderId)
}
