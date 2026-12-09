package order

import (
	"context"
	"strings"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	pkgfulfillment "github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

type directFulfillSalesStub struct{}

func (directFulfillSalesStub) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Value: true, Version: 1}, nil
}

type directFulfillVPNClient struct {
	fv1.FulfillmentServiceClient
	preview *fv1.PurchasePreview
}

func (c directFulfillVPNClient) PreviewPurchase(context.Context, *fv1.PreviewPurchaseRequest, ...grpc.CallOption) (*fv1.PurchasePreview, error) {
	return c.preview, nil
}

func (c directFulfillVPNClient) GetEntitlementVersion(_ context.Context, req *fv1.GetEntitlementVersionRequest, _ ...grpc.CallOption) (*fv1.EntitlementVersion, error) {
	return &fv1.EntitlementVersion{
		VersionId:   req.GetVersionId(),
		Title:       "VPN 专业版",
		MaxQuantity: 1,
		DisplayItems: []*fv1.DisplayItem{
			{Label: "等级", Value: "专业版"},
		},
	}, nil
}

func seedDirectUpgradeScenario(
	t *testing.T,
	db *gorm.DB,
	quoteExpiresAt time.Time,
	sourceLocked bool,
	quoteConsumed bool,
) (rechargeID, dpID, accID, srcOrderID, quoteID snowflake.ID, providers servicefulfillment.Providers) {
	t.Helper()
	now := domain.Now()
	prodID := snowflake.NextID()
	skuID := snowflake.NextID()
	accID = snowflake.NextID()
	rechargeID = snowflake.NextID()
	dpID = snowflake.NextID()
	srcOrderID = snowflake.NextID()
	subID := snowflake.NextID()
	quoteID = snowflake.NextID()
	token := strings.Repeat("d", 64)

	require.NoError(t, db.Table("blade_commerce_product").Create(&model.Product{
		ID: prodID, CategoryID: 1, Code: "P-UP-" + prodID.String(), Name: "VPN 升档直付",
		DeliveryType: model.DeliveryService, Sort: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 10, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_sku").Create(&model.SKU{
		ID: skuID, ProductID: prodID, Code: "S-UP-" + skuID.String(), Name: "专业版",
		PointsPrice: 1500, SaleRevision: 2, LockVersion: 1, Sort: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 10, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID: skuID, ProviderCode: "vpn", VersionID: "ver-pro", DisplayJSON: `{"id":"ver-pro"}`,
		TenantID: "shop", CreateUser: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: 702, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 100, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 702, CreateDept: 10, CreateTime: now, UpdateUser: 702, UpdateTime: now, Status: model.AccountActive,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_order").Create(&model.Order{
		ID: srcOrderID, OrderNo: "P" + srcOrderID.String(), BuyerID: 702, BuyerDeptID: 10,
		SettlementMethod: model.AssetPoints, Unit: model.UnitPoint,
		TotalPoints: 500, BalancePoints: 500, OriginalPoints: 500,
		UpgradeCreditLocked: sourceLocked, CompletedTime: now,
		TenantID: "shop", CreateUser: 702, CreateDept: 10, CreateTime: now, UpdateUser: 702, UpdateTime: now, Status: 1,
	}).Error)

	var consumedBy *snowflake.ID
	if quoteConsumed {
		c := snowflake.NextID()
		consumedBy = &c
	}
	require.NoError(t, db.Table("blade_commerce_upgrade_quote").Create(&model.UpgradeQuote{
		ID: quoteID, QuoteToken: token, BuyerID: 702, ProductID: prodID, SKUID: skuID,
		SaleRevision: 2, VersionID: "ver-pro", SourceSubscriptionID: subID, SourceOrderID: srcOrderID,
		SourceTier: 1, TargetTier: 2, SourceStartsAt: now.Unix() - 100, SourceExpiresAt: now.Unix() + 1000,
		OriginalPoints: 1500, CreditPoints: 400, PayablePoints: 1100,
		DetailJSON:      `{"credit_points":400,"payable_points":1100}`,
		ConsumedOrderID: consumedBy, QuotedAt: now, ExpiresAt: quoteExpiresAt,
		TenantID: "shop", CreateUser: 702, CreateTime: now, UpdateUser: 702, UpdateTime: now, Status: 1,
	}).Error)

	// 直付充值入账：1100 分 -> 1100 积分（待入账成单）
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": rechargeID, "buyer_id": 702, "buyer_dept_id": 10, "account_id": accID,
		"request_id": "req-" + rechargeID.String(), "request_hash": make([]byte, 32),
		"package_id": nil, "package_revision": 0, "package_name": "VPN 升档直付",
		"pricing_mode": "DIRECT", "original_amount_fen": 1100, "amount_fen": 1100,
		"currency": "CNY", "points": 1100, "credit_state": "PENDING", "next_credit_at": now,
		"order_scene": model.OrderSceneDirectPurchase, "tenant_id": "shop",
		"create_user": 702, "create_dept": 10, "create_time": now, "update_user": 702, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	qExp := quoteExpiresAt
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpID, RechargeID: rechargeID, BuyerID: 702, BuyerDeptID: 10, ProductID: prodID, SKUID: skuID,
		SaleRevision: 2, DeliveryType: model.DeliveryService, ProductName: "VPN 升档直付", SKUName: "专业版",
		Quantity: 1, UnitPoints: 1500, OriginalPoints: 1500, CreditPoints: 400,
		CreditSourceOrderID: &srcOrderID, CreditSourceSubscriptionID: &subID,
		CreditDetailJSON: `{"credit_points":400,"payable_points":1100}`,
		QuoteExpiresAt:   &qExp, VPNChangeAction: "upgrade",
		TotalPoints: 1100, UseBalance: false, ExpectedBalancePoints: 0, CashPoints: 1100, CashAmountFen: 1100,
		CashMethod: "ALIPAY", VPNConfirmation: token, IntentState: model.DirectPurchaseStatePaidPendingFulfill,
		TenantID: "shop", CreateUser: 702, CreateDept: 10, CreateTime: now, UpdateUser: 702, UpdateTime: now, Status: 1, IsDeleted: 0,
	}).Error)

	providers = servicefulfillment.Providers{
		config.VPNProviderCode: {
			Config: config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}},
			Client: pkgfulfillment.NewClient(directFulfillVPNClient{
				preview: &fv1.PurchasePreview{
					Terms: &fv1.PurchaseTerms{
						Action: "upgrade",
						Upgrade: &fv1.UpgradeTerms{
							SourceSubscriptionId: subID.String(),
							SourceOrderId:        srcOrderID.String(),
							SourceTier:           1,
							TargetTier:           2,
							SourceStartsAt:       now.Unix() - 100,
							SourceExpiresAt:      now.Unix() + 1000,
							PreviewedAt:          now.Unix(),
						},
					},
					Version: &fv1.EntitlementVersion{
						VersionId:   "ver-pro",
						Title:       "VPN 专业版",
						MaxQuantity: 1,
						DisplayItems: []*fv1.DisplayItem{
							{Label: "等级", Value: "专业版"},
						},
					},
					DurationDays: 30,
				},
			}, []string{"shop"}),
			Settings: directFulfillSalesStub{},
		},
	}
	return rechargeID, dpID, accID, srcOrderID, quoteID, providers
}

// TestFulfillDirectPurchase_VPNUpgradeTimeoutAndConflictAndSuccess 验证：
// 1. 报价单过期后实收回调 -> 自动走 FALLBACK_CREDITED (QUOTE_EXPIRED)，实收现金安全入买家站内余额
// 2. 原单已锁定或报价已被消费 -> 自动走 FALLBACK_CREDITED (VPN_CONFLICT)，实收现金入买家余额
// 3. 正常升档直付成交 -> 原子锁原单、消费报价单，Order 保留折抵字段且 OrderItem.TotalPoints=1500
func TestFulfillDirectPurchase_VPNUpgradeTimeoutAndConflictAndSuccess(t *testing.T) {
	ctx := database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll})

	// 1. 报价过期兜底入余额
	svc1, db1, _ := setupDirectFulfillOrderService(t)
	recExp, dpExp, accExp, _, _, pExp := seedDirectUpgradeScenario(t, db1, domain.Now().Add(-time.Minute), false, false)
	svc1.Catalog = catalog.Service{DB: db1, Tenant: "shop", Providers: pExp}
	outExp, err := svc1.FulfillDirectPurchase(ctx, nil, recExp)
	require.NoError(t, err)
	require.True(t, outExp.Handled)
	require.True(t, outExp.Fallback)
	require.Equal(t, model.FallbackReasonQuoteExpired, outExp.FallbackReason)

	var dpRow model.DirectPurchase
	require.NoError(t, db1.Table("blade_commerce_direct_purchase").Where("id = ?", dpExp).Take(&dpRow).Error)
	require.Equal(t, model.DirectPurchaseStateFallbackCredited, dpRow.IntentState)
	require.Equal(t, model.FallbackReasonQuoteExpired, dpRow.FallbackReason)
	var accRow model.AssetAccount
	require.NoError(t, db1.Table("blade_commerce_asset_account").Where("id = ?", accExp).Take(&accRow).Error)
	require.Equal(t, int64(1200), accRow.Available, "100 原余额 + 1100 实收现金必须完整兜底转入余额")

	// 2. 并发冲突（原单已被锁定）兜底入余额
	svc2, db2, _ := setupDirectFulfillOrderService(t)
	recConf, dpConf, accConf, _, _, pConf := seedDirectUpgradeScenario(t, db2, domain.Now().Add(5*time.Minute), true, false)
	svc2.Catalog = catalog.Service{DB: db2, Tenant: "shop", Providers: pConf}
	outConf, err := svc2.FulfillDirectPurchase(ctx, nil, recConf)
	require.NoError(t, err)
	require.True(t, outConf.Handled)
	require.True(t, outConf.Fallback)
	require.Equal(t, model.FallbackReasonVPNConflict, outConf.FallbackReason)
	var dpRow2 model.DirectPurchase
	require.NoError(t, db2.Table("blade_commerce_direct_purchase").Where("id = ?", dpConf).Take(&dpRow2).Error)
	require.Equal(t, model.DirectPurchaseStateFallbackCredited, dpRow2.IntentState)
	var accRow2 model.AssetAccount
	require.NoError(t, db2.Table("blade_commerce_asset_account").Where("id = ?", accConf).Take(&accRow2).Error)
	require.Equal(t, int64(1200), accRow2.Available)

	// 3. 正常直付升档成交
	svc3, db3, _ := setupDirectFulfillOrderService(t)
	recOK, dpOK, _, srcOID, quoteID, pOK := seedDirectUpgradeScenario(t, db3, domain.Now().Add(5*time.Minute), false, false)
	svc3.Catalog = catalog.Service{DB: db3, Tenant: "shop", Providers: pOK}
	outOK, err := svc3.FulfillDirectPurchase(ctx, nil, recOK)
	require.NoError(t, err)
	require.True(t, outOK.Handled)
	require.True(t, outOK.Completed)
	require.False(t, outOK.Fallback)
	require.NotZero(t, outOK.OrderID)

	var ord model.Order
	require.NoError(t, db3.Table("blade_commerce_order").Where("id = ?", outOK.OrderID).Take(&ord).Error)
	require.Equal(t, int64(1500), ord.OriginalPoints)
	require.Equal(t, int64(400), ord.CreditPoints)
	require.Equal(t, int64(1100), ord.TotalPoints)
	require.Equal(t, "upgrade", ord.VPNChangeAction)
	require.NotNil(t, ord.CreditSourceOrderID)
	require.Equal(t, srcOID, *ord.CreditSourceOrderID)

	var item model.OrderItem
	require.NoError(t, db3.Table("blade_commerce_order_item").Where("order_id = ?", outOK.OrderID).Take(&item).Error)
	require.Equal(t, int64(1500), item.TotalPoints, "OrderItem.TotalPoints 必须保持折抵前原价")

	var srcLocked bool
	require.NoError(t, db3.Table("blade_commerce_order").Select("upgrade_credit_locked").Where("id = ?", srcOID).Take(&srcLocked).Error)
	require.True(t, srcLocked)

	var qRow struct {
		ConsumedOrderID *int64
	}
	require.NoError(t, db3.Table("blade_commerce_upgrade_quote").Select("consumed_order_id").Where("id = ?", quoteID).Take(&qRow).Error)
	require.NotNil(t, qRow.ConsumedOrderID)
	require.Equal(t, outOK.OrderID.Int64(), *qRow.ConsumedOrderID)
	var dpRow3 model.DirectPurchase
	require.NoError(t, db3.Table("blade_commerce_direct_purchase").Where("id = ?", dpOK).Take(&dpRow3).Error)
	require.Equal(t, model.DirectPurchaseStateCompleted, dpRow3.IntentState)
}
