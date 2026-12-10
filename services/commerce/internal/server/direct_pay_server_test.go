package server

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/payment/configuration"
	"github.com/go-blade/services/commerce/internal/payment/recharge"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type multiPermPolicy struct {
	allow map[string]bool
}

func (p multiPermPolicy) Authorize(ctx context.Context, action string, _ snowflake.ID) (context.Context, snowflake.ID, error) {
	if !p.allow[action] {
		return ctx, 0, xerr.NewCodeError(xerr.Forbidden, "无操作权限")
	}
	return database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), 10, nil
}

func initPaymentServerTables(t *testing.T, db *gorm.DB) {
	t.Helper()
	ddls := []string{
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_merchant (
			id INTEGER PRIMARY KEY,
			channel TEXT NOT NULL,
			merchant_ref TEXT NOT NULL,
			app_ref TEXT NOT NULL DEFAULT '',
			gateway_url TEXT NOT NULL DEFAULT '',
			notify_url TEXT NOT NULL DEFAULT '',
			allow_refund INTEGER NOT NULL DEFAULT 0,
			allow_user_refund INTEGER NOT NULL DEFAULT 0,
			name TEXT NOT NULL,
			revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 2,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_credential (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			version INTEGER NOT NULL,
			key_id TEXT NOT NULL,
			ciphertext BLOB NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_recharge_order (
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
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_order (
			id INTEGER PRIMARY KEY,
			recharge_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			merchant_revision INTEGER NOT NULL,
			credential_version INTEGER NOT NULL,
			method TEXT NOT NULL,
			terminal TEXT NOT NULL,
			merchant_order_no TEXT NOT NULL,
			channel_trade_no TEXT,
			state TEXT NOT NULL DEFAULT 'CREATED',
			paid_at DATETIME,
			reconciled_at DATETIME,
			expires_at DATETIME NOT NULL,
			next_check_at DATETIME,
			checkout_kind TEXT,
			checkout_value TEXT,
			tenant_id TEXT NOT NULL,
			create_time DATETIME NOT NULL,
			update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_address (
			id INTEGER PRIMARY KEY,
			notify_origin TEXT NOT NULL,
			return_url TEXT NOT NULL,
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_recharge_package (
			id INTEGER PRIMARY KEY,
			name TEXT NOT NULL,
			amount_fen INTEGER NOT NULL,
			points INTEGER NOT NULL,
			sort INTEGER NOT NULL,
			badge TEXT NOT NULL DEFAULT '',
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_custom_recharge_policy (
			id INTEGER PRIMARY KEY,
			points_per_yuan INTEGER NOT NULL,
			min_amount_fen INTEGER NOT NULL,
			max_amount_fen INTEGER NOT NULL,
			integer_yuan_only INTEGER NOT NULL DEFAULT 1,
			apply_tier_bonus INTEGER NOT NULL DEFAULT 1,
			quick_amounts_fen TEXT NOT NULL DEFAULT '[2000,5000,20000]',
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL UNIQUE,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_discrepancy (
			id INTEGER PRIMARY KEY,
			merchant_id INTEGER NOT NULL,
			tenant_id TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_binding (
			id INTEGER PRIMARY KEY,
			method TEXT NOT NULL,
			merchant_id INTEGER NOT NULL,
			channel TEXT NOT NULL,
			sort INTEGER NOT NULL DEFAULT 0,
			revision INTEGER NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_policy (
			id INTEGER PRIMARY KEY,
			balance_pay_enabled INTEGER NOT NULL DEFAULT 1,
			balance_pay_sort INTEGER NOT NULL DEFAULT 0,
			combo_pay_enabled INTEGER NOT NULL DEFAULT 1,
			default_method TEXT NOT NULL DEFAULT 'AUTO',
			revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS uq_c_payment_policy_tenant ON blade_commerce_payment_policy (tenant_id) WHERE is_deleted = 0`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_refund (
			id INTEGER PRIMARY KEY,
			payment_id INTEGER NOT NULL,
			merchant_id INTEGER NOT NULL,
			request_id TEXT NOT NULL,
			reason TEXT NOT NULL,
			merchant_refund_no TEXT NOT NULL,
			channel_refund_no TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL DEFAULT 'PENDING',
			initiator_type TEXT NOT NULL DEFAULT 'ADMIN',
			hold_mode TEXT NOT NULL DEFAULT 'NONE',
			revision INTEGER NOT NULL DEFAULT 1,
			failure_code TEXT NOT NULL DEFAULT '',
			hold_entry_id INTEGER,
			release_entry_id INTEGER,
			reviewed_by INTEGER,
			reviewed_at DATETIME,
			review_note TEXT NOT NULL DEFAULT '',
			manual_resolved_by INTEGER,
			manual_resolved_at DATETIME,
			manual_resolution_note TEXT NOT NULL DEFAULT '',
			cancelled_at DATETIME,
			refunded_at DATETIME,
			reconciled_at DATETIME,
			next_check_at DATETIME,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL
		)`,
	}
	for _, ddl := range ddls {
		require.NoError(t, db.Exec(ddl).Error)
	}
	require.NoError(t, db.AutoMigrate(&model.DirectPurchase{}))
}

func TestPaymentServer_DirectPurchaseDetailInlineAndRefundAnyPermission(t *testing.T) {
	db := sqliteDB(t)
	initPaymentServerTables(t, db)

	keys, err := configuration.NewKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))),
	})
	require.NoError(t, err)

	redeemOnlyPolicy := multiPermPolicy{allow: map[string]bool{v1.PermissionShopRedeem: true}}
	commerceSvc := New(db, "shop", nil, &testResource{version: "v1"}, redeemOnlyPolicy)
	rechargeSvc := recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop", Keys: keys},
	}
	paymentSvc := NewPaymentServer(commerceSvc, rechargeSvc)

	now := domain.Now()
	buyerCtx := actor(8)
	tdb := db.WithContext(database.WithSensitiveSQL(buyerCtx))
	// 1. 准备商户与余额账户。
	merchantID := snowflake.NextID()
	require.NoError(t, tdb.Table("blade_commerce_payment_merchant").Create(map[string]any{
		"id": merchantID, "channel": channel.Alipay, "merchant_ref": "m1", "app_ref": "a1",
		"allow_refund": 1, "allow_user_refund": 1, "name": "ali", "revision": 1,
		"tenant_id": "shop", "create_time": now, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	accID := snowflake.NextID()
	require.NoError(t, tdb.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: 8, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 1000, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 8, CreateDept: 10, CreateTime: now, UpdateUser: 8, UpdateTime: now, Status: model.AccountActive,
	}).Error)

	// 2. 已成交直付订单 -> GetMyDirectPurchase 内联返回 OrderDetail，且 ApplyMyRefund 被 48236 拦截。
	ordID := snowflake.NextID()
	itemID := snowflake.NextID()
	entryID := snowflake.NextID()
	settleID := snowflake.NextID()
	dpDoneID := snowflake.NextID()
	recDoneID := snowflake.NextID()
	payDoneID := snowflake.NextID()

	require.NoError(t, tdb.Table("blade_commerce_order").Create(&model.Order{
		ID: ordID, OrderNo: "P" + ordID.String(), BuyerID: 8, BuyerDeptID: 10,
		SettlementMethod: model.SettlementDirectPay, Unit: model.UnitPoint,
		TotalPoints: 500, CashPoints: 500, CashAmountFen: 500, CashMethod: channel.Alipay,
		DirectPurchaseID: &dpDoneID, CompletedTime: now, TenantID: "shop",
		CreateUser: 8, CreateDept: 10, CreateTime: now, UpdateUser: 8, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_order_item").Create(&model.OrderItem{
		ID: itemID, OrderID: ordID, ProductID: snowflake.NextID(), SKUID: snowflake.NextID(),
		ProductName: "月卡商品", SKUName: "30天", SKUCode: "SKU-1", SaleRevision: 1,
		DeliveryType: model.DeliveryCard, PointsPrice: 500, Quantity: 1, TotalPoints: 500,
		TenantID: "shop", CreateUser: 8, CreateDept: 10, CreateTime: now,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_asset_entry").Create(&model.AssetEntry{
		ID: entryID, AccountID: accID, AccountRevision: 1, Delta: -500,
		BeforeValue: 1500, AfterValue: 1000, SourceType: "REDEMPTION", SourceID: ordID,
		Reason: "直付消费", TenantID: "shop", CreateUser: 8, CreateDept: 10, CreateTime: now,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_settlement").Create(&model.Settlement{
		ID: settleID, OrderID: ordID, Method: model.AssetPoints, Unit: model.UnitPoint,
		Amount: 500, AssetEntryID: &entryID, TenantID: "shop",
		CreateUser: 8, CreateDept: 10, CreateTime: now,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recDoneID, "buyer_id": 8, "buyer_dept_id": 10, "account_id": accID,
		"request_id": "srv-dp-done-0001", "request_hash": make([]byte, 32),
		"package_id": nil, "package_revision": 0, "package_name": "月卡商品",
		"pricing_mode": "DIRECT", "original_amount_fen": 500, "amount_fen": 500,
		"currency": channel.CNY, "points": 500, "credit_state": "CREDITED",
		"order_scene": model.OrderSceneDirectPurchase, "tenant_id": "shop",
		"create_user": 8, "create_dept": 10, "create_time": now, "update_user": 8, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpDoneID, RechargeID: recDoneID, BuyerID: 8, BuyerDeptID: 10,
		ProductID: snowflake.NextID(), SKUID: snowflake.NextID(), SaleRevision: 1,
		DeliveryType: model.DeliveryCard, ProductName: "月卡商品", SKUName: "30天",
		Quantity: 1, UnitPoints: 500, TotalPoints: 500, CashPoints: 500, CashAmountFen: 500,
		CashMethod: channel.Alipay, IntentState: model.DirectPurchaseStateCompleted,
		OrderID: &ordID, TenantID: "shop", CreateUser: 8, CreateDept: 10, CreateTime: now, UpdateUser: 8, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": payDoneID, "recharge_id": recDoneID, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": payDoneID.String(), "state": "PAID", "paid_at": now.Add(-time.Minute),
		"expires_at": now.Add(15 * time.Minute), "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	detailResp, err := paymentSvc.GetMyDirectPurchase(buyerCtx, &v1.IDRequest{Id: dpDoneID.String()})
	require.NoError(t, err)
	require.Equal(t, model.DirectPurchaseStateCompleted, detailResp.Intent.IntentState)
	require.NotNil(t, detailResp.Order)
	require.Equal(t, ordID.String(), detailResp.Order.Order.Id)
	require.Equal(t, "月卡商品", detailResp.Order.Item.ProductName)

	_, err = paymentSvc.ApplyMyRefund(buyerCtx, &v1.ApplyMyRefundRequest{
		RechargeId: recDoneID.String(), RequestId: "srv-apply-done-0001", Reason: "不可退测试",
	})
	wantCode(t, err, xerr.CommerceDirectOrderRefundBlocked)

	// 3. 仅有 commerce:shop:redeem 权限时：可操作 FALLBACK_CREDITED 直付单退款与撤销，但拒绝操作普通 RECHARGE 单（403）。
	recFBID := snowflake.NextID()
	dpFBID := snowflake.NextID()
	payFBID := snowflake.NextID()
	require.NoError(t, tdb.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recFBID, "buyer_id": 8, "buyer_dept_id": 10, "account_id": accID,
		"request_id": "srv-dp-fb-000001", "request_hash": make([]byte, 32),
		"package_id": nil, "package_revision": 0, "package_name": "兜底商品",
		"pricing_mode": "DIRECT", "original_amount_fen": 300, "amount_fen": 300,
		"currency": channel.CNY, "points": 300, "credit_state": "CREDITED",
		"order_scene": model.OrderSceneDirectPurchase, "tenant_id": "shop",
		"create_user": 8, "create_dept": 10, "create_time": now, "update_user": 8, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpFBID, RechargeID: recFBID, BuyerID: 8, BuyerDeptID: 10,
		ProductID: snowflake.NextID(), SKUID: snowflake.NextID(), SaleRevision: 1,
		DeliveryType: model.DeliveryCard, ProductName: "兜底商品", SKUName: "标准",
		Quantity: 1, UnitPoints: 300, TotalPoints: 300, CashPoints: 300, CashAmountFen: 300,
		CashMethod: channel.Alipay, IntentState: model.DirectPurchaseStateFallbackCredited,
		FallbackReason: model.FallbackReasonOutOfStock, TenantID: "shop",
		CreateUser: 8, CreateDept: 10, CreateTime: now, UpdateUser: 8, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": payFBID, "recharge_id": recFBID, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": payFBID.String(), "state": "PAID", "paid_at": now.Add(-time.Minute),
		"expires_at": now.Add(15 * time.Minute), "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	ticket, err := paymentSvc.ApplyMyRefund(buyerCtx, &v1.ApplyMyRefundRequest{
		RechargeId: recFBID.String(), RequestId: "srv-apply-fb-000001", Reason: "售罄转余额申请退款",
	})
	require.NoError(t, err)
	require.Equal(t, "PENDING_REVIEW", ticket.State)

	canceledTicket, err := paymentSvc.CancelMyRefund(buyerCtx, &v1.CancelMyRefundRequest{
		Id: ticket.Id, Revision: ticket.Revision,
	})
	require.NoError(t, err)
	require.Equal(t, "CANCELLED", canceledTicket.State)

	recNormID := snowflake.NextID()
	payNormID := snowflake.NextID()
	require.NoError(t, tdb.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recNormID, "buyer_id": 8, "buyer_dept_id": 10, "account_id": accID,
		"request_id": "srv-norm-rec-0001", "request_hash": make([]byte, 32),
		"package_id": nil, "package_revision": 0, "package_name": "普通充值",
		"pricing_mode": "CUSTOM", "original_amount_fen": 300, "amount_fen": 300,
		"currency": channel.CNY, "points": 300, "credit_state": "CREDITED",
		"order_scene": model.OrderSceneRecharge, "tenant_id": "shop",
		"create_user": 8, "create_dept": 10, "create_time": now, "update_user": 8, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, tdb.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": payNormID, "recharge_id": recNormID, "merchant_id": merchantID, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": payNormID.String(), "state": "PAID", "paid_at": now.Add(-time.Minute),
		"expires_at": now.Add(15 * time.Minute), "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	_, err = paymentSvc.ApplyMyRefund(buyerCtx, &v1.ApplyMyRefundRequest{
		RechargeId: recNormID.String(), RequestId: "srv-apply-norm-0001", Reason: "越权普通充值",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestPaymentServer_PlatformPolicyGuardWiring(t *testing.T) {
	db := sqliteDB(t)
	initPaymentServerTables(t, db)

	keys, err := configuration.NewKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))),
	})
	require.NoError(t, err)

	allPerms := multiPermPolicy{allow: map[string]bool{
		v1.PermissionShopRedeem:          true,
		v1.PermissionPaymentSettingsEdit: true,
		v1.PermissionPaymentSettingsView: true,
	}}
	commerceSvc := New(db, "shop", nil, &testResource{version: "v1"}, allPerms)
	settingsStub := &viewsDirectPaySettingsStub{directPayEnabled: true}
	rechargeSvc := recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop", Keys: keys, Settings: settingsStub},
	}
	paymentSvc := NewPaymentServer(commerceSvc, rechargeSvc)
	ctx := actor(8)

	// 1. 关闭余额支付 -> Server.Redeem 经由 platformBalancePayChecker 返回 48237。
	saved, err := paymentSvc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: false,
			BalancePaySort:    0,
			ComboPayEnabled:   true,
			DefaultMethod:     configuration.DefaultMethodAuto,
			Revision:          "0",
		},
	})
	require.NoError(t, err)

	_, err = commerceSvc.Redeem(ctx, &v1.RedeemRequest{
		SkuId: snowflake.NextID().String(), Quantity: 1, SaleRevision: "1", SettlementMethod: model.AssetPoints, RequestId: "srv-policy-redeem-blocked",
	})
	wantCode(t, err, xerr.CommerceBalancePayDisabled)

	// 2. 开启余额支付但关闭组合支付 -> PaymentServer.CheckoutDirectPurchase 返回 48238。
	_, err = paymentSvc.SavePaymentSettings(ctx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true,
			BalancePaySort:    0,
			ComboPayEnabled:   false,
			DefaultMethod:     configuration.DefaultMethodBalance,
			Revision:          saved.PlatformPolicy.Revision,
		},
	})
	require.NoError(t, err)

	_, err = paymentSvc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId: snowflake.NextID().String(), Quantity: 1, SaleRevision: "1",
		UseBalance: true, ExpectedBalancePoints: "100", ExpectedCashAmountFen: "400",
		Method: channel.Alipay, Terminal: channel.Desktop, RequestId: "srv-policy-combo-blocked",
	})
	wantCode(t, err, xerr.CommerceComboPayDisabled)
}

type failingBuyerLabelClient struct{}

func (failingBuyerLabelClient) ResolveReferencedUserLabels(context.Context, *systemv1.ResolveReferencedUserLabelsRequest, ...grpc.CallOption) (*systemv1.ResolveReferencedUserLabelsResponse, error) {
	return nil, status.Error(codes.Unavailable, "system unavailable")
}

func TestPaymentServer_ListRechargesPropagatesUnavailableAndCatalogBalancePolicy(t *testing.T) {
	db := sqliteDB(t)
	initPaymentServerTables(t, db)

	keys, err := configuration.NewKeyring("k1", map[string]string{
		"k1": base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))),
	})
	require.NoError(t, err)

	commerceSvc := service(t, db)
	settingsStub := &viewsDirectPaySettingsStub{directPayEnabled: false}
	rechargeSvc := recharge.Service{
		Configuration: configuration.Service{DB: db, Tenant: "shop", Keys: keys, Settings: settingsStub},
		BuyerClient:   failingBuyerLabelClient{},
	}
	paymentSvc := NewPaymentServer(commerceSvc, rechargeSvc)
	admin, buyer := actor(7), actor(8)

	// 1. L1：ListRecharges 在下游不可用时透传 codes.Unavailable。
	now := domain.Now()
	recID, payID := snowflake.NextID(), snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id": recID, "buyer_id": 8, "buyer_dept_id": 10, "account_id": 9008,
		"request_id": "srv-l1-unavail-001", "request_hash": make([]byte, 32),
		"package_id": nil, "package_revision": 0, "package_name": "测试档位",
		"pricing_mode": "CUSTOM", "original_amount_fen": 300, "amount_fen": 300,
		"currency": channel.CNY, "points": 300, "credit_state": "CREDITED",
		"order_scene": model.OrderSceneRecharge, "tenant_id": "shop",
		"create_user": 8, "create_dept": 10, "create_time": now, "update_user": 8, "update_time": now, "status": 1, "is_deleted": 0,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_payment_order").Create(map[string]any{
		"id": payID, "recharge_id": recID, "merchant_id": 1, "channel": channel.Alipay,
		"merchant_revision": 1, "credential_version": 1, "method": channel.Alipay, "terminal": channel.Desktop,
		"merchant_order_no": payID.String(), "state": "PAID", "paid_at": now,
		"expires_at": now.Add(15 * time.Minute), "tenant_id": "shop", "create_time": now, "update_time": now,
	}).Error)

	_, err = paymentSvc.ListRecharges(admin, &v1.AdminRechargeListRequest{
		Current: 1, Size: 20, BuyerKeyword: "alice",
	})
	require.Equal(t, codes.Unavailable, status.Code(err))

	// 2. M1：New 装配的 platformBalancePayChecker 同步生效于 ListShopProducts(only_redeemable=true)。
	cat, err := commerceSvc.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "策略过滤", Status: 1})
	require.NoError(t, err)
	_, err = commerceSvc.SaveProductOneStop(admin, &v1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "余额禁用不可买", DeliveryType: model.DeliveryCard,
		PointsPrice: "100", InitialCards: []string{"card-m1"}, Publish: true,
	})
	require.NoError(t, err)
	fund(t, commerceSvc, 8, "500", "srv_m1_fund_00001")

	resAllowed, err := commerceSvc.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	require.NoError(t, err)
	require.EqualValues(t, 1, resAllowed.Total)

	_, err = paymentSvc.SavePaymentSettings(admin, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: false, BalancePaySort: 0, ComboPayEnabled: true,
			DefaultMethod: configuration.DefaultMethodAuto, Revision: "0",
		},
	})
	require.NoError(t, err)

	resBlocked, err := commerceSvc.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	require.NoError(t, err)
	require.EqualValues(t, 0, resBlocked.Total)
}
