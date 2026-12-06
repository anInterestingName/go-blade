package server

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/order"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/stretchr/testify/require"
)

type viewsDirectPaySettingsStub struct {
	directPayEnabled bool
}

func (s *viewsDirectPaySettingsStub) GetBool(_ context.Context, def settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	if def.Key == v1.PaymentDirectPayEnabled.Key {
		return settings.BoolResult{Value: s.directPayEnabled, Version: 1}, nil
	}
	return settings.BoolResult{}, nil
}

func (s *viewsDirectPaySettingsStub) GetManagedBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.GetBool(ctx, def, mode)
}

func (s *viewsDirectPaySettingsStub) UpdateManagedBool(context.Context, settings.Definition, bool, int64) (settings.BoolResult, error) {
	return settings.BoolResult{}, nil
}

func TestServer_OnlyRedeemableWithDirectPayConfiguration(t *testing.T) {
	db := sqliteDB(t)
	initPaymentServerTables(t, db)
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS blade_commerce_payment_binding (
		id INTEGER PRIMARY KEY,
		method TEXT NOT NULL,
		merchant_id INTEGER NOT NULL,
		channel TEXT NOT NULL,
		revision INTEGER NOT NULL DEFAULT 1,
		sort INTEGER NOT NULL DEFAULT 0,
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 2,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`).Error)
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS blade_commerce_payment_address (
		id INTEGER PRIMARY KEY,
		notify_origin TEXT NOT NULL,
		return_url TEXT NOT NULL DEFAULT '',
		revision INTEGER NOT NULL DEFAULT 1,
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 1,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`).Error)

	payKeys, err := configuration.NewKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("p", 32))),
	})
	require.NoError(t, err)
	settingsStub := &viewsDirectPaySettingsStub{directPayEnabled: true}
	cfgSvc := configuration.Service{
		DB:                  db,
		Tenant:              "shop",
		Keys:                payKeys,
		Settings:            settingsStub,
		DefaultNotifyOrigin: "https://gateway.example.test",
		Supports:            channel.Supports,
		ValidateCredentials: func(string, string, string, map[string]string) error { return nil },
	}

	s := service(t, db).WithDirectPayChecker(NewDirectPayChecker(cfgSvc))
	admin, buyer := actor(7), actor(8)

	// 上架一个 500 分有库存 CARD 商品与一个 10 分无库存 CARD 商品。
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "货架直付", Status: 1})
	require.NoError(t, err)
	pStock, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "有库存商品", DeliveryType: model.DeliveryCard,
		PointsPrice: "500", InitialCards: []string{"card-1"}, Publish: true,
	})
	require.NoError(t, err)
	_, err = s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "无库存商品", DeliveryType: model.DeliveryCard,
		PointsPrice: "10", Publish: true,
	})
	require.NoError(t, err)

	// 1. 开关虽开但尚无启用支付方式 -> 买家余额为 0，仍按原余额过滤返回空列表。
	resNoMethod, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	require.NoError(t, err)
	require.EqualValues(t, 0, resNoMethod.Total)

	// 2. 配置启用商户并绑定 ALIPAY -> 直付完全就绪，余额为 0 也可筛选出有库存商品。
	m, err := cfgSvc.SavePaymentMerchant(admin, &v1.SavePaymentMerchantRequest{
		Channel: channel.Epay, Name: "epay", MerchantRef: "m1001", GatewayUrl: "https://epay.example.test",
		Enabled: true, Revision: "0", CredentialFields: map[string]string{"pid": "1001", "key": "secret"},
	})
	require.NoError(t, err)
	_, err = cfgSvc.SavePaymentBinding(admin, &v1.SavePaymentBindingRequest{
		Method: channel.Alipay, MerchantId: m.Id, Enabled: true, Revision: "0", Sort: 1,
	})
	require.NoError(t, err)

	resReady, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	require.NoError(t, err)
	require.EqualValues(t, 1, resReady.Total)
	require.Equal(t, pStock.Id, resReady.Records[0].Id)

	// 3. 关闭 direct_pay_enabled -> 退回原余额过滤（余额 0 返回空）。
	settingsStub.directPayEnabled = false
	resDisabled, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	require.NoError(t, err)
	require.EqualValues(t, 0, resDisabled.Total)
}

func TestServer_DirectOrderViewsEntriesAndReconcile(t *testing.T) {
	db := sqliteDB(t)
	initPaymentServerTables(t, db)
	s := service(t, db)
	admin, buyer := actor(7), actor(8)

	// 创建 1 个有卡密库存的 CARD 商品（单价 500）。
	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "直付测试", Status: 1})
	require.NoError(t, err)
	pRes, err := s.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "高价月卡", DeliveryType: model.DeliveryCard,
		PointsPrice: "500", InitialCards: []string{"DIRECT-KEY-1", "DIRECT-KEY-2"}, Publish: true,
	})
	require.NoError(t, err)
	pDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: pRes.Id})
	require.NoError(t, err)
	sku := pDetail.Skus[0]

	// 给买家开户并充值余额 200（为后续 MIXED 测试留底）。
	fund(t, s, 8, "200", "views_rec_seed_01")
	accResp, err := s.GetMyAsset(buyer, &v1.Empty{})
	require.NoError(t, err)
	accID, err := domain.ID(accResp.Id)
	require.NoError(t, err)

	shopDB := db.WithContext(tenant.WithTenant(context.Background(), "shop"))
	now := domain.Now()
	merchantID := snowflake.NextID()
	require.NoError(t, shopDB.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": merchantID, "channel": channel.Alipay, "merchant_ref": "m1", "app_ref": "a1",
		"name": "ali", "revision": 1, "tenant_id": "shop", "create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)

	// 1. 模拟实收一笔纯直付单（balance=0, cash=500）后调用 FulfillDirectPurchase 成交。
	// 先模拟余额为 0 的另一位买家 9，确保纯直付（expected_balance_points = 0）且余额不变。
	fund(t, s, 9, "10", "views_rec_seed_9")
	acc9Resp, err := s.GetMyAsset(actor(9), &v1.Empty{})
	require.NoError(t, err)
	acc9ID, err := domain.ID(acc9Resp.Id)
	require.NoError(t, err)

	recPureID := snowflake.NextID()
	dpPureID := snowflake.NextID()
	payPureID := snowflake.NextID()
	prodID, _ := domain.ID(pRes.Id)
	skuID, _ := domain.ID(sku.Id)
	require.NoError(t, shopDB.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recPureID, "buyer_id": 9, "buyer_dept_id": 81, "account_id": acc9ID,
		"request_id": "srv-dp-pure-001", "request_hash": make([]byte, 32),
		"package_name": "高价月卡", "pricing_mode": "DIRECT", "original_amount_fen": 500, "amount_fen": 500,
		"currency": channel.CNY, "points": 500, "credit_state": "PENDING",
		"order_scene": model.OrderSceneDirectPurchase, "tenant_id": "shop",
		"create_user": 9, "create_dept": 81, "create_time": now, "update_user": 9, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, shopDB.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpPureID, RechargeID: recPureID, BuyerID: 9, BuyerDeptID: 81,
		ProductID: prodID, SKUID: skuID, SaleRevision: 1, DeliveryType: model.DeliveryCard,
		ProductName: "高价月卡", SKUName: sku.Name, Quantity: 1, UnitPoints: 500, TotalPoints: 500,
		UseBalance: false, ExpectedBalancePoints: 0, CashPoints: 500, CashAmountFen: 500, CashMethod: channel.Alipay,
		IntentState: model.DirectPurchaseStatePaidPendingFulfill, TenantID: "shop",
		CreateUser: 9, CreateDept: 81, CreateTime: now, UpdateUser: 9, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, shopDB.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": payPureID, "recharge_id": recPureID, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": payPureID.String(), "state": "PAID", "paid_at": now,
		"expires_at": now.Add(15 * time.Minute), "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	orderSvc := order.Service{DB: db, Tenant: "shop", Inventory: s.inventory, Catalog: s.catalog}
	outcomePure, err := orderSvc.FulfillDirectPurchase(context.Background(), nil, recPureID)
	require.NoError(t, err)
	require.True(t, outcomePure.Completed)

	// 2. 模拟买家 8 的组合支付单（balance=200, cash=300）成交。
	recMixedID := snowflake.NextID()
	dpMixedID := snowflake.NextID()
	payMixedID := snowflake.NextID()
	require.NoError(t, shopDB.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recMixedID, "buyer_id": 8, "buyer_dept_id": 81, "account_id": accID,
		"request_id": "srv-dp-mixed-001", "request_hash": make([]byte, 32),
		"package_name": "高价月卡", "pricing_mode": "DIRECT", "original_amount_fen": 300, "amount_fen": 300,
		"currency": channel.CNY, "points": 300, "credit_state": "PENDING",
		"order_scene": model.OrderSceneDirectPurchase, "tenant_id": "shop",
		"create_user": 8, "create_dept": 81, "create_time": now, "update_user": 8, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, shopDB.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpMixedID, RechargeID: recMixedID, BuyerID: 8, BuyerDeptID: 81,
		ProductID: prodID, SKUID: skuID, SaleRevision: 1, DeliveryType: model.DeliveryCard,
		ProductName: "高价月卡", SKUName: sku.Name, Quantity: 1, UnitPoints: 500, TotalPoints: 500,
		UseBalance: true, ExpectedBalancePoints: 200, CashPoints: 300, CashAmountFen: 300, CashMethod: channel.WeChat,
		IntentState: model.DirectPurchaseStatePaidPendingFulfill, TenantID: "shop",
		CreateUser: 8, CreateDept: 81, CreateTime: now, UpdateUser: 8, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, shopDB.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": payMixedID, "recharge_id": recMixedID, "merchant_id": merchantID, "channel": channel.WeChat,
		"merchant_revision": 1, "credential_version": 1, "method": channel.WeChat, "terminal": channel.Desktop,
		"merchant_order_no": payMixedID.String(), "state": "PAID", "paid_at": now,
		"expires_at": now.Add(15 * time.Minute), "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)
	outcomeMixed, err := orderSvc.FulfillDirectPurchase(context.Background(), nil, recMixedID)
	require.NoError(t, err)
	require.True(t, outcomeMixed.Completed)

	// 验证订单详情/筛选
	myMixed, err := s.ListMyOrders(buyer, &v1.OrderListRequest{Current: 1, Size: 10, SettlementMethod: model.SettlementMixed})
	require.NoError(t, err)
	require.EqualValues(t, 1, myMixed.Total)
	require.Equal(t, "200", myMixed.Records[0].BalancePoints)
	require.Equal(t, "300", myMixed.Records[0].CashPoints)
	require.Equal(t, "300", myMixed.Records[0].CashAmountFen)
	require.Equal(t, channel.WeChat, myMixed.Records[0].CashMethod)
	require.Equal(t, dpMixedID.String(), myMixed.Records[0].DirectPurchaseId)
	require.Equal(t, recMixedID.String(), myMixed.Records[0].RechargeId)

	// 验证买家 9 纯直付流水默认折叠，开启后全量返回并带 order_id；管理端全量返回。
	buyer9EntriesDefault, err := s.ListMyEntries(actor(9), &v1.EntryListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 1, buyer9EntriesDefault.Total) // 仅剩最初手工调整 +10
	buyer9EntriesAll, err := s.ListMyEntries(actor(9), &v1.EntryListRequest{Current: 1, Size: 20, IncludeDirectPassThrough: true})
	require.NoError(t, err)
	require.EqualValues(t, 3, buyer9EntriesAll.Total)
	require.Equal(t, outcomePure.OrderID.String(), buyer9EntriesAll.Records[0].OrderId)
	require.Equal(t, outcomePure.OrderID.String(), buyer9EntriesAll.Records[1].OrderId)

	adminEntries, err := s.ListEntries(admin, &v1.EntryListRequest{Current: 1, Size: 20, AccountId: acc9ID.String()})
	require.NoError(t, err)
	require.EqualValues(t, 3, adminEntries.Total)

	// 验证全库对账无差异。
	recResult, err := s.Reconcile(admin, &v1.ReconcileRequest{
		FromTime: now.Add(-time.Hour).Format(time.RFC3339Nano),
		ToTime:   domain.Now().Add(500 * time.Millisecond).Format(time.RFC3339Nano),
	})
	require.NoError(t, err)
	require.Empty(t, recResult.Records)
	require.False(t, recResult.Truncated)
}
