package order

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

type directTestSettingsStub struct {
	enabled bool
	err     error
}

func (s directTestSettingsStub) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	if s.err != nil {
		return settings.BoolResult{}, s.err
	}
	return settings.BoolResult{Value: s.enabled, Version: 1}, nil
}

type directTestVPNClient struct {
	fv1.FulfillmentServiceClient
	preview *fv1.PurchasePreview
	err     error
}

func (c *directTestVPNClient) PreviewPurchase(context.Context, *fv1.PreviewPurchaseRequest, ...grpc.CallOption) (*fv1.PurchasePreview, error) {
	return c.preview, c.err
}

func (c *directTestVPNClient) GetEntitlementVersion(context.Context, *fv1.GetEntitlementVersionRequest, ...grpc.CallOption) (*fv1.EntitlementVersion, error) {
	return &fv1.EntitlementVersion{VersionId: "ver-1", Title: "30天会员", MaxQuantity: 1}, nil
}

func setupDirectFulfillOrderService(t *testing.T) (Service, *gorm.DB, *inventory.Keyring) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Discard})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS blade_commerce_recharge_order (
		id INTEGER PRIMARY KEY,
		buyer_id INTEGER NOT NULL,
		buyer_dept_id INTEGER NOT NULL DEFAULT 0,
		account_id INTEGER NOT NULL,
		request_id TEXT NOT NULL,
		request_hash BLOB NOT NULL,
		package_id INTEGER,
		package_revision INTEGER NOT NULL DEFAULT 0,
		package_name TEXT NOT NULL,
		pricing_mode TEXT NOT NULL DEFAULT 'PACKAGE',
		custom_policy_revision INTEGER NOT NULL DEFAULT 0,
		bonus_points INTEGER NOT NULL DEFAULT 0,
		original_amount_fen INTEGER NOT NULL DEFAULT 0,
		discount_amount_fen INTEGER NOT NULL DEFAULT 0,
		promo_bonus_points INTEGER NOT NULL DEFAULT 0,
		promo_usage_id INTEGER,
		promo_code_snapshot TEXT NOT NULL DEFAULT '',
		amount_fen INTEGER NOT NULL,
		currency TEXT NOT NULL DEFAULT 'CNY',
		points INTEGER NOT NULL,
		credit_state TEXT NOT NULL DEFAULT 'UNPAID',
		credit_entry_id INTEGER,
		credit_failure_code TEXT NOT NULL DEFAULT '',
		next_credit_at DATETIME,
		order_scene TEXT NOT NULL DEFAULT 'RECHARGE',
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 1,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`).Error)
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))
	require.NoError(t, db.AutoMigrate(&model.FulfillmentTask{}))
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS blade_commerce_service_binding (
		sku_id INTEGER PRIMARY KEY,
		provider_code TEXT NOT NULL,
		version_id TEXT NOT NULL,
		display_json TEXT NOT NULL,
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL
	)`).Error)

	keyB64 := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	hashKeyB64 := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	keys, err := inventory.NewKeyring("k1", map[string]string{"k1": keyB64}, hashKeyB64)
	require.NoError(t, err)

	now := domain.Now()
	require.NoError(t, db.Table("blade_commerce_category").Create(&model.Category{
		ID:          1,
		Name:        "默认分类",
		Sort:        1,
		LockVersion: 1,
		TenantID:    "shop",
		CreateUser:  1,
		CreateDept:  10,
		CreateTime:  now,
		UpdateUser:  1,
		UpdateTime:  now,
		Status:      1,
		IsDeleted:   0,
	}).Error)

	svc := Service{
		DB:        db,
		Tenant:    "shop",
		Inventory: inventory.Service{DB: db, Tenant: "shop", Keys: keys},
		Catalog:   catalog.Service{DB: db, Tenant: "shop"},
	}
	return svc, db, keys
}

func seedDirectFulfillScenario(
	t *testing.T,
	db *gorm.DB,
	keys *inventory.Keyring,
	deliveryType string,
	unitPoints int64,
	quantity int32,
	useBalance bool,
	expectedBalance int64,
	initialAccountAvailable int64,
	cardCount int,
) (rechargeID, dpID, accID, prodID, skuID snowflake.ID) {
	t.Helper()
	now := domain.Now()
	prodID = snowflake.NextID()
	skuID = snowflake.NextID()
	accID = snowflake.NextID()
	rechargeID = snowflake.NextID()
	dpID = snowflake.NextID()

	require.NoError(t, db.Table("blade_commerce_product").Create(&model.Product{
		ID:           prodID,
		CategoryID:   1,
		Code:         fmt.Sprintf("P-%d", prodID),
		Name:         "直付测试商品",
		DeliveryType: deliveryType,
		Description:  "描述",
		Sort:         1,
		TenantID:     "shop",
		CreateUser:   1,
		CreateDept:   10,
		CreateTime:   now,
		UpdateUser:   1,
		UpdateTime:   now,
		Status:       model.ProductPublished,
		IsDeleted:    0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_sku").Create(&model.SKU{
		ID:           skuID,
		ProductID:    prodID,
		Code:         fmt.Sprintf("S-%d", skuID),
		Name:         "标准规格",
		PointsPrice:  unitPoints,
		SaleRevision: 2,
		LockVersion:  1,
		Sort:         1,
		TenantID:     "shop",
		CreateUser:   1,
		CreateDept:   10,
		CreateTime:   now,
		UpdateUser:   1,
		UpdateTime:   now,
		Status:       model.SKUEnabled,
		IsDeleted:    0,
	}).Error)
	for i := 0; i < cardCount; i++ {
		encrypted, err := keys.Encrypt("shop", prodID, skuID, fmt.Sprintf("SECRET-%d-%d", skuID, i))
		require.NoError(t, err)
		encrypted.ID = snowflake.NextID()
		encrypted.BatchID = snowflake.NextID()
		encrypted.TenantID = "shop"
		encrypted.CreateUser = 1
		encrypted.CreateDept = 10
		encrypted.CreateTime = now
		encrypted.UpdateUser = 1
		encrypted.UpdateTime = now
		encrypted.Status = model.CardAvailable
		require.NoError(t, db.Table("blade_commerce_card").Create(&encrypted).Error)
	}
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID:            accID,
		OwnerID:       701,
		OwnerDeptID:   10,
		AssetType:     model.AssetPoints,
		Available:     initialAccountAvailable,
		LockVersion:   1,
		StateRevision: 1,
		TenantID:      "shop",
		CreateUser:    701,
		CreateDept:    10,
		CreateTime:    now,
		UpdateUser:    701,
		UpdateTime:    now,
		Status:        model.AccountActive,
		IsDeleted:     0,
	}).Error)

	totalPoints := unitPoints * int64(quantity)
	cashPoints := totalPoints - expectedBalance
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id":                  rechargeID,
		"buyer_id":            701,
		"buyer_dept_id":       10,
		"account_id":          accID,
		"request_id":          fmt.Sprintf("req-%d", rechargeID),
		"request_hash":        make([]byte, 32),
		"package_id":          nil,
		"package_revision":    0,
		"package_name":        "直付测试商品",
		"pricing_mode":        "DIRECT",
		"original_amount_fen": cashPoints,
		"amount_fen":          cashPoints,
		"currency":            "CNY",
		"points":              cashPoints,
		"credit_state":        "PENDING",
		"next_credit_at":      now,
		"order_scene":         model.OrderSceneDirectPurchase,
		"tenant_id":           "shop",
		"create_user":         701,
		"create_dept":         10,
		"create_time":         now,
		"update_user":         701,
		"update_time":         now,
		"status":              1,
		"is_deleted":          0,
	}).Error)

	require.NoError(t, db.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID:                    dpID,
		RechargeID:            rechargeID,
		BuyerID:               701,
		BuyerDeptID:           10,
		ProductID:             prodID,
		SKUID:                 skuID,
		SaleRevision:          2,
		DeliveryType:          deliveryType,
		ProductName:           "直付测试商品",
		SKUName:               "标准规格",
		Quantity:              quantity,
		UnitPoints:            unitPoints,
		TotalPoints:           totalPoints,
		UseBalance:            useBalance,
		ExpectedBalancePoints: expectedBalance,
		CashPoints:            cashPoints,
		CashAmountFen:         cashPoints,
		CashMethod:            "ALIPAY",
		IntentState:           model.DirectPurchaseStatePaidPendingFulfill,
		TenantID:              "shop",
		CreateUser:            701,
		CreateDept:            10,
		CreateTime:            now,
		UpdateUser:            701,
		UpdateTime:            now,
		Status:                1,
		IsDeleted:             0,
	}).Error)
	return rechargeID, dpID, accID, prodID, skuID
}

func TestFulfillDirectPurchase_CardDirectPayAndMixedSuccess(t *testing.T) {
	svc, db, keys := setupDirectFulfillOrderService(t)
	ctx := tenant.WithTenant(context.Background(), "shop")

	// 1. 纯现金直付 2 份卡密（2 * 500 = 1000），原余额 0。
	rec1, dp1, acc1, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 2, false, 0, 0, 3)
	out, err := svc.FulfillDirectPurchase(ctx, nil, rec1)
	require.NoError(t, err)
	require.True(t, out.Handled)
	require.True(t, out.Transitioned)
	require.True(t, out.Completed)
	require.False(t, out.Fallback)
	require.Equal(t, dp1, out.DirectID)
	require.NotZero(t, out.OrderID)

	var ord model.Order
	require.NoError(t, db.Table("blade_commerce_order").Where("id = ?", out.OrderID).Take(&ord).Error)
	require.Equal(t, model.SettlementDirectPay, ord.SettlementMethod)
	require.Equal(t, int64(1000), ord.TotalPoints)
	require.Equal(t, int64(0), ord.BalancePoints)
	require.Equal(t, int64(1000), ord.CashPoints)
	require.Equal(t, int64(1000), ord.CashAmountFen)
	require.Equal(t, "ALIPAY", ord.CashMethod)
	require.NotNil(t, ord.DirectPurchaseID)
	require.Equal(t, dp1, *ord.DirectPurchaseID)

	var avail1 int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("id = ?", acc1).Take(&avail1).Error)
	require.Equal(t, int64(0), avail1)

	var entries []model.AssetEntry
	require.NoError(t, db.Table("blade_commerce_asset_entry").Where("account_id = ?", acc1).Order("account_revision ASC").Find(&entries).Error)
	require.Len(t, entries, 2)
	require.Equal(t, model.SourceDirectPay, entries[0].SourceType)
	require.Equal(t, int64(1000), entries[0].Delta)
	require.Equal(t, "REDEMPTION", entries[1].SourceType)
	require.Equal(t, int64(-1000), entries[1].Delta)

	// 幂等重入：不重复入账、不重复建单。
	again, err := svc.FulfillDirectPurchase(ctx, nil, rec1)
	require.NoError(t, err)
	require.False(t, again.Transitioned)
	require.True(t, again.Completed)

	// 2. 组合支付（总价 1200，期望余额抵扣 400，现金实付 800，账户原有 500）。
	rec2, dp2, acc2, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 1200, 1, true, 400, 500, 1)
	out2, err := svc.FulfillDirectPurchase(ctx, nil, rec2)
	require.NoError(t, err)
	require.True(t, out2.Completed)

	var ord2 model.Order
	require.NoError(t, db.Table("blade_commerce_order").Where("id = ?", out2.OrderID).Take(&ord2).Error)
	require.Equal(t, model.SettlementMixed, ord2.SettlementMethod)
	require.Equal(t, int64(400), ord2.BalancePoints)
	require.Equal(t, int64(800), ord2.CashPoints)
	require.Equal(t, dp2, *ord2.DirectPurchaseID)

	var avail2 int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("id = ?", acc2).Take(&avail2).Error)
	require.Equal(t, int64(100), avail2)
}

func TestFulfillDirectPurchase_FileAndVPN(t *testing.T) {
	svc, db, keys := setupDirectFulfillOrderService(t)
	ctx := tenant.WithTenant(context.Background(), "shop")
	now := domain.Now()

	// 1. FILE 自动成交创建 Entitlement。
	recFile, _, _, _, fileSKU := seedDirectFulfillScenario(t, db, keys, model.DeliveryFile, 300, 1, false, 0, 0, 0)
	assetID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_product_asset").Create(&model.ProductAsset{
		ID:              assetID,
		SKUID:           fileSKU,
		Version:         1,
		AttachID:        snowflake.NextID(),
		ResourceVersion: "v1",
		DisplayName:     "指南.pdf",
		ContentSHA256:   strings.Repeat("a", 64),
		TenantID:        "shop",
		CreateUser:      1,
		CreateDept:      10,
		CreateTime:      now,
	}).Error)
	outFile, err := svc.FulfillDirectPurchase(ctx, nil, recFile)
	require.NoError(t, err)
	require.True(t, outFile.Completed)
	var entCnt int64
	require.NoError(t, db.Table("blade_commerce_entitlement").Where("product_asset_id = ?", assetID).Count(&entCnt).Error)
	require.Equal(t, int64(1), entCnt)

	// 2. SERVICE(VPN)：临时网络失败保留 PAID_PENDING_FULFILL；确定性冲突落入 FALLBACK_CREDITED(VPN_CONFLICT)；正常确认入队 FulfillmentTask。
	recVPN, dpVPN, accVPN, prodVPN, skuVPN := seedDirectFulfillScenario(t, db, keys, model.DeliveryService, 1500, 1, false, 0, 0, 0)
	require.NoError(t, db.Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID:        skuVPN,
		ProviderCode: "vpn",
		VersionID:    "ver-1",
		DisplayJSON:  `{"id":"ver-1","title":"30天"}`,
		TenantID:     "shop",
		CreateUser:   1,
		CreateTime:   now,
		UpdateUser:   1,
		UpdateTime:   now,
	}).Error)

	vpnClient := &directTestVPNClient{err: status.Error(codes.Unavailable, "dial failed")}
	svc.Catalog.Providers = servicefulfillment.Providers{
		"vpn": {
			Config:   config.FulfillmentProvider{TenantIDs: []string{"shop"}},
			Client:   fulfillment.NewClient(vpnClient, []string{"shop"}),
			Settings: directTestSettingsStub{enabled: true},
		},
	}

	_, err = svc.FulfillDirectPurchase(ctx, nil, recVPN)
	require.Error(t, err)
	var dpAfterTemp model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpVPN).Take(&dpAfterTemp).Error)
	require.Equal(t, model.DirectPurchaseStatePaidPendingFulfill, dpAfterTemp.IntentState)

	// 变为确定性 VPN 订阅冲突 -> 现金入账并 FALLBACK_CREDITED(VPN_CONFLICT)。
	vpnClient.err = nil
	vpnClient.preview = &fv1.PurchasePreview{Reason: "plan_conflict"}
	outVPNFallback, err := svc.FulfillDirectPurchase(ctx, nil, recVPN)
	require.NoError(t, err)
	require.True(t, outVPNFallback.Fallback)
	require.Equal(t, model.FallbackReasonVPNConflict, outVPNFallback.FallbackReason)
	var vpnAvail int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("id = ?", accVPN).Take(&vpnAvail).Error)
	require.Equal(t, int64(1500), vpnAvail)

	// 等付期间 VPN 账户被冻结 -> 确定性映射 48246 并现金入账 FALLBACK_CREDITED(VPN_CONFLICT)。
	recVPNFrozen, dpVPNFrozen, accVPNFrozen, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryService, 1500, 1, false, 0, 0, 0)
	var dpFrozenModel model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpVPNFrozen).Take(&dpFrozenModel).Error)
	require.NoError(t, db.Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID:        dpFrozenModel.SKUID,
		ProviderCode: "vpn",
		VersionID:    "ver-1",
		DisplayJSON:  `{"id":"ver-1","title":"30天"}`,
		TenantID:     "shop",
		CreateUser:   1,
		CreateTime:   now,
		UpdateUser:   1,
		UpdateTime:   now,
	}).Error)
	vpnClient.err = nil
	vpnClient.preview = &fv1.PurchasePreview{Reason: "account_frozen"}
	outVPNFrozen, err := svc.FulfillDirectPurchase(ctx, nil, recVPNFrozen)
	require.NoError(t, err)
	require.True(t, outVPNFrozen.Fallback)
	require.Equal(t, model.FallbackReasonVPNConflict, outVPNFrozen.FallbackReason)
	var vpnFrozenAvail int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("id = ?", accVPNFrozen).Take(&vpnFrozenAvail).Error)
	require.Equal(t, int64(1500), vpnFrozenAvail)

	// 新建一条可正常购买的 VPN 直付单 -> Enqueue FulfillmentTask 并 COMPLETED。
	recVPNOK, _, _, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryService, 1500, 1, false, 0, 0, 0)
	var dpOK model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("recharge_id = ?", recVPNOK).Take(&dpOK).Error)
	require.NoError(t, db.Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID:        dpOK.SKUID,
		ProviderCode: "vpn",
		VersionID:    "ver-1",
		DisplayJSON:  `{"id":"ver-1","title":"30天"}`,
		TenantID:     "shop",
		CreateUser:   1,
		CreateTime:   now,
		UpdateUser:   1,
		UpdateTime:   now,
	}).Error)
	_ = prodVPN
	vpnClient.preview = &fv1.PurchasePreview{
		DurationDays: 30,
		QuotaBytes:   1024,
		Version:      &fv1.EntitlementVersion{VersionId: "ver-1", Title: "30天", MaxQuantity: 1},
		Terms: &fv1.PurchaseTerms{
			Action: "activate",
		},
	}
	outVPNOK, err := svc.FulfillDirectPurchase(ctx, nil, recVPNOK)
	require.NoError(t, err)
	require.True(t, outVPNOK.Completed)
	var taskCnt int64
	require.NoError(t, db.Table("blade_commerce_fulfillment_task").Where("order_id = ?", outVPNOK.OrderID).Count(&taskCnt).Error)
	require.Equal(t, int64(1), taskCnt)
}

func TestFulfillDirectPurchase_FallbackMatrixAndFrozenRetry(t *testing.T) {
	svc, db, keys := setupDirectFulfillOrderService(t)
	ctx := tenant.WithTenant(context.Background(), "shop")

	// 1. OUT_OF_STOCK（0 库存）
	recOOS, _, accOOS, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 1, false, 0, 0, 0)
	outOOS, err := svc.FulfillDirectPurchase(ctx, nil, recOOS)
	require.NoError(t, err)
	require.True(t, outOOS.Fallback)
	require.Equal(t, model.FallbackReasonOutOfStock, outOOS.FallbackReason)
	var availOOS int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("id = ?", accOOS).Take(&availOOS).Error)
	require.Equal(t, int64(500), availOOS)

	// 2. SALE_CHANGED（修改 SKU 价格/sale_revision）
	recSale, _, _, _, skuSale := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 1, false, 0, 0, 1)
	require.NoError(t, db.Table("blade_commerce_sku").Where("id = ?", skuSale).Updates(map[string]any{"points_price": 600, "sale_revision": 3}).Error)
	outSale, err := svc.FulfillDirectPurchase(ctx, nil, recSale)
	require.NoError(t, err)
	require.True(t, outSale.Fallback)
	require.Equal(t, model.FallbackReasonSaleChanged, outSale.FallbackReason)

	// 3. NOT_SALEABLE（下架商品）
	recOff, _, _, prodOff, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 1, false, 0, 0, 1)
	require.NoError(t, db.Table("blade_commerce_product").Where("id = ?", prodOff).Update("status", 3).Error)
	outOff, err := svc.FulfillDirectPurchase(ctx, nil, recOff)
	require.NoError(t, err)
	require.True(t, outOff.Fallback)
	require.Equal(t, model.FallbackReasonNotSaleable, outOff.FallbackReason)

	// 4. INSUFFICIENT_BALANCE（组合支付等付期间余额被别处花光：total=1000, cash=600, 账户余额仅剩 100 -> 100+600=700 < 1000）
	recBal, _, accBal, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 1000, 1, true, 400, 100, 1)
	outBal, err := svc.FulfillDirectPurchase(ctx, nil, recBal)
	require.NoError(t, err)
	require.True(t, outBal.Fallback)
	require.Equal(t, model.FallbackReasonInsufficientBalance, outBal.FallbackReason)
	var availBal int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("id = ?", accBal).Take(&availBal).Error)
	require.Equal(t, int64(700), availBal)

	// 5. FILE_UNAVAILABLE（无资料版本）
	recFileMiss, _, _, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryFile, 300, 1, false, 0, 0, 0)
	outFileMiss, err := svc.FulfillDirectPurchase(ctx, nil, recFileMiss)
	require.NoError(t, err)
	require.True(t, outFileMiss.Fallback)
	require.Equal(t, model.FallbackReasonFileUnavailable, outFileMiss.FallbackReason)

	// 6. ACCOUNT_FROZEN 保留 PENDING + PAID_PENDING_FULFILL；解冻后再次触发可原子成交。
	recFrozen, dpFrozen, accFrozen, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 1, false, 0, 0, 1)
	require.NoError(t, db.Table("blade_commerce_asset_account").Where("id = ?", accFrozen).Update("status", 2).Error)
	_, err = svc.FulfillDirectPurchase(ctx, nil, recFrozen)
	require.Error(t, err)
	require.True(t, isOrderCode(err, xerr.CommerceAccountFrozen))
	var dpFrozenRow model.DirectPurchase
	require.NoError(t, db.Table("blade_commerce_direct_purchase").Where("id = ?", dpFrozen).Take(&dpFrozenRow).Error)
	require.Equal(t, model.DirectPurchaseStatePaidPendingFulfill, dpFrozenRow.IntentState)

	// 解冻后重试立即成交。
	require.NoError(t, db.Table("blade_commerce_asset_account").Where("id = ?", accFrozen).Update("status", model.AccountActive).Error)
	outUnfrozen, err := svc.FulfillDirectPurchase(ctx, nil, recFrozen)
	require.NoError(t, err)
	require.True(t, outUnfrozen.Completed)
	_ = time.Now()
}

func TestFulfillDirectPurchase_CardSKUDeliverySnapshot(t *testing.T) {
	svc, db, keys := setupDirectFulfillOrderService(t)
	ctx := tenant.WithTenant(context.Background(), "shop")

	recID, _, _, prodID, skuID := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 800, 1, false, 0, 0, 1)
	prodFormat := `{"mode":"structured","delimiter":"----","fields":[{"label":"卡号","required":true,"sensitive":false},{"label":"卡密","required":true,"sensitive":true}]}`
	skuFormat := `{"mode":"structured","delimiter":"|","fields":[{"label":"账号","required":true,"sensitive":false},{"label":"密码","required":true,"sensitive":true}]}`
	require.NoError(t, db.Table("blade_commerce_product").Where("id = ?", prodID).Updates(map[string]any{
		"usage_button_text": "SPU按钮",
		"redeem_url":        "https://spu.example.com/{code}",
		"usage_guide":       "SPU说明",
		"notice_mode":       "override",
		"exchange_notice":   "SPU须知",
		"card_format_json":  prodFormat,
		"refundable":        true,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_sku").Where("id = ?", skuID).Updates(map[string]any{
		"usage_button_text": "SKU定制按钮",
		"redeem_url":        "https://sku.example.com/{code}",
		"usage_guide_mode":  model.SKUUsageGuideCustom,
		"usage_guide":       "SKU定制使用步骤",
		"notice_mode":       model.SKUNoticePrepend,
		"exchange_notice":   "SKU前置提示",
		"card_format_mode":  model.SKUCardFormatCustom,
		"card_format_json":  skuFormat,
	}).Error)

	out, err := svc.FulfillDirectPurchase(ctx, nil, recID)
	require.NoError(t, err)
	require.True(t, out.Completed)

	var item model.OrderItem
	require.NoError(t, db.Table("blade_commerce_order_item").Where("order_id = ?", out.OrderID).Take(&item).Error)
	require.Equal(t, "SKU定制按钮", item.UsageButtonText)
	require.Equal(t, "https://sku.example.com/{code}", item.RedeemURL)
	require.Equal(t, "SKU定制使用步骤", item.UsageGuide)
	require.Contains(t, item.ExchangeNotice, "SKU前置提示")
	require.Contains(t, item.ExchangeNotice, "SPU须知")
	require.Equal(t, skuFormat, item.CardFormatJSON)
	require.True(t, item.Refundable)
}

// TestFulfillDirectPurchase_CoverSnapshotAndImmutability 验证直付与混合支付成单固化封面快照（SKU 优先/SPU 回退/无图留空），并在后续改图后历史单保持不变。
func TestFulfillDirectPurchase_CoverSnapshotAndImmutability(t *testing.T) {
	svc, db, keys := setupDirectFulfillOrderService(t)
	ctx := tenant.WithTenant(context.Background(), "shop")
	buyerCtx := jwt.WithClaims(
		database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 701, DeptID: 10},
	)

	// 1. 纯直付：商品主图 1000 + SKU 专属图 2002 -> 固化 2002。
	recSKU, _, _, prodSKU, skuSKU := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 1, false, 0, 0, 1)
	require.NoError(t, db.Table("blade_commerce_product").Where("id = ?", prodSKU).Update("cover_attach_id", 1000).Error)
	require.NoError(t, db.Table("blade_commerce_sku").Where("id = ?", skuSKU).Update("cover_attach_id", 2002).Error)

	outSKU, err := svc.FulfillDirectPurchase(ctx, nil, recSKU)
	require.NoError(t, err)
	require.True(t, outSKU.Completed)

	// 2. 混合支付：商品主图 1000 + SKU 无图 -> 回退固化 1000。
	recProd, _, _, prodFallback, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 800, 1, true, 200, 500, 1)
	require.NoError(t, db.Table("blade_commerce_product").Where("id = ?", prodFallback).Update("cover_attach_id", 1000).Error)

	outProd, err := svc.FulfillDirectPurchase(ctx, nil, recProd)
	require.NoError(t, err)
	require.True(t, outProd.Completed)

	// 3. 均无封面：固化 NULL。
	recEmpty, _, _, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 300, 1, false, 0, 0, 1)
	outEmpty, err := svc.FulfillDirectPurchase(ctx, nil, recEmpty)
	require.NoError(t, err)
	require.True(t, outEmpty.Completed)

	// 成交后立刻篡改原商品与规格封面（换图、清图）。
	require.NoError(t, db.Table("blade_commerce_product").Where("id IN ?", []snowflake.ID{prodSKU, prodFallback}).Update("cover_attach_id", 9999).Error)
	require.NoError(t, db.Table("blade_commerce_sku").Where("id = ?", skuSKU).Update("cover_attach_id", nil).Error)

	// 校验 Get（买家与管理端）和 List 均稳定返回成交瞬间冻结的封面快照。
	for _, isBuyer := range []bool{true, false} {
		dSKU, err := svc.Get(buyerCtx, outSKU.OrderID.String(), isBuyer)
		require.NoError(t, err)
		require.Equal(t, "/blade-commerce/shop/cover?id=2002", dSKU.GetItem().GetCoverUrl())
		require.Equal(t, "/blade-commerce/shop/cover?id=2002", dSKU.GetOrder().GetCoverUrl())

		dProd, err := svc.Get(buyerCtx, outProd.OrderID.String(), isBuyer)
		require.NoError(t, err)
		require.Equal(t, "/blade-commerce/shop/cover?id=1000", dProd.GetItem().GetCoverUrl())
		require.Equal(t, "/blade-commerce/shop/cover?id=1000", dProd.GetOrder().GetCoverUrl())

		dEmpty, err := svc.Get(buyerCtx, outEmpty.OrderID.String(), isBuyer)
		require.NoError(t, err)
		require.Empty(t, dEmpty.GetItem().GetCoverUrl())
		require.Empty(t, dEmpty.GetOrder().GetCoverUrl())

		listed, err := svc.List(buyerCtx, &v1.OrderListRequest{Current: 1, Size: 20}, isBuyer)
		require.NoError(t, err)
		byID := make(map[string]*v1.Order, len(listed.Records))
		for _, rec := range listed.Records {
			byID[rec.Id] = rec
		}
		require.Equal(t, "/blade-commerce/shop/cover?id=2002", byID[outSKU.OrderID.String()].GetCoverUrl())
		require.Equal(t, "/blade-commerce/shop/cover?id=1000", byID[outProd.OrderID.String()].GetCoverUrl())
		require.Empty(t, byID[outEmpty.OrderID.String()].GetCoverUrl())
	}
}

// TestFulfillDirectPurchase_ProductAndSKULockShare 验证直付履约对商品与规格只读校验仅加 FOR SHARE 而非 FOR UPDATE。
func TestFulfillDirectPurchase_ProductAndSKULockShare(t *testing.T) {
	svc, db, keys := setupDirectFulfillOrderService(t)
	ctx := tenant.WithTenant(context.Background(), "shop")

	recID, _, _, _, _ := seedDirectFulfillScenario(t, db, keys, model.DeliveryCard, 500, 1, false, 0, 0, 1)

	type lockEvent struct {
		table    string
		strength string
	}
	var events []lockEvent
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:direct_fulfill_lock_share", func(tx *gorm.DB) {
		if tx.Statement == nil {
			return
		}
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if locking, ok := c.Expression.(clause.Locking); ok {
				events = append(events, lockEvent{table: tx.Statement.Table, strength: locking.Strength})
			}
		}
	}))

	out, err := svc.FulfillDirectPurchase(ctx, nil, recID)
	require.NoError(t, err)
	require.True(t, out.Completed)
	require.Contains(t, events, lockEvent{table: "blade_commerce_product", strength: "SHARE"})
	require.Contains(t, events, lockEvent{table: "blade_commerce_sku", strength: "SHARE"})
	require.NotContains(t, events, lockEvent{table: "blade_commerce_product", strength: "UPDATE"})
	require.NotContains(t, events, lockEvent{table: "blade_commerce_sku", strength: "UPDATE"})
}
