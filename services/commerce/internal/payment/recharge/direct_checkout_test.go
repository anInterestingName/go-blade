package recharge

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/payment/channel"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type directPaySettingsStub struct {
	mu      sync.Mutex
	entries map[string]settings.BoolResult
}

func newDirectPaySettingsStub(directPayEnabled, rechargeEnabled bool) *directPaySettingsStub {
	return &directPaySettingsStub{
		entries: map[string]settings.BoolResult{
			v1.PaymentDirectPayEnabled.Key: {Value: directPayEnabled, Version: 1},
			v1.PaymentRechargeEnabled.Key:  {Value: rechargeEnabled, Version: 1},
		},
	}
}

func (s *directPaySettingsStub) GetBool(_ context.Context, def settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if res, ok := s.entries[def.Key]; ok {
		return res, nil
	}
	return settings.BoolResult{Value: false, Version: 0}, nil
}

func (s *directPaySettingsStub) GetManagedBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.GetBool(ctx, def, mode)
}

func (s *directPaySettingsStub) UpdateManagedBool(_ context.Context, def settings.Definition, value bool, version int64) (settings.BoolResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.entries[def.Key]
	if cur.Version != version {
		return settings.BoolResult{}, settings.ErrVersionConflict
	}
	next := settings.BoolResult{Value: value, Version: cur.Version + 1}
	s.entries[def.Key] = next
	return next, nil
}

type directPayAdapterStub struct {
	channel.Adapter
	calls       atomic.Int32
	lastRequest channel.CheckoutRequest
	mu          sync.Mutex
}

func (a *directPayAdapterStub) Checkout(_ context.Context, req channel.CheckoutRequest) (channel.Checkout, error) {
	a.calls.Add(1)
	a.mu.Lock()
	a.lastRequest = req
	a.mu.Unlock()
	return channel.Checkout{
		State: channel.PaymentPending,
		Kind:  "QR",
		Value: "https://qr.example.test/" + req.OrderNo,
	}, nil
}

func (a *directPayAdapterStub) last() channel.CheckoutRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lastRequest
}

type directCatalogStub struct {
	verification *DirectPurchaseVerification
	salesErr     error
}

func (c *directCatalogStub) VerifyDirectPurchase(context.Context, *domain.Session, snowflake.ID, int64, int32) (*DirectPurchaseVerification, error) {
	return c.verification, nil
}

func (c *directCatalogStub) RequireDirectSales(context.Context, string) error {
	return c.salesErr
}

func (c *directCatalogStub) LockSaleableSKU(_ context.Context, tx *domain.Session, skuID snowflake.ID, _ *DirectPurchaseVerification) (*model.Product, *model.SKU, error) {
	var sku model.SKU
	if err := tx.Live("sku").Where("id = ?", skuID).Take(&sku).Error; err != nil {
		return nil, nil, err
	}
	var product model.Product
	if err := domain.Lock(tx.Live("product").Where("id = ?", sku.ProductID)).Take(&product).Error; err != nil {
		return nil, nil, err
	}
	if err := domain.Lock(tx.Live("sku").Where("id = ? AND product_id = ?", skuID, product.ID)).Take(&sku).Error; err != nil {
		return nil, nil, err
	}
	if product.Status != model.ProductPublished || sku.Status != model.SKUEnabled || sku.PointsPrice <= 0 {
		return nil, nil, domain.Fail(xerr.CommerceNotSaleable)
	}
	return &product, &sku, nil
}

func directPayBuyerCtx(userID int64) context.Context {
	return jwt.WithClaims(
		tenant.WithTenant(context.Background(), "shop"),
		&jwt.BladeClaims{TenantID: "shop", UserID: userID, DeptID: 10},
	)
}

func assertCommerceCode(t *testing.T, err error, code int) {
	t.Helper()
	require.Error(t, err)
	require.Truef(t, isCommerceCode(err, code), "expected code %d, got err=%v", code, err)
}

func setupDirectCheckoutFixture(t *testing.T) (Service, *gorm.DB, *directPaySettingsStub, *directPayAdapterStub) {
	t.Helper()
	svc, db := unitSQLiteService(t)

	extraDDLs := []string{
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_binding (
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
			is_deleted INTEGER NOT NULL DEFAULT 0,
			UNIQUE (tenant_id, method)
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_address (
			id INTEGER PRIMARY KEY,
			notify_origin TEXT NOT NULL,
			return_url TEXT NOT NULL DEFAULT '',
			revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL UNIQUE,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_service_binding (
			sku_id INTEGER PRIMARY KEY,
			provider_code TEXT NOT NULL,
			version_id TEXT NOT NULL,
			display_json TEXT NOT NULL,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS blade_commerce_payment_policy (
			id INTEGER PRIMARY KEY,
			balance_pay_enabled BOOLEAN NOT NULL DEFAULT 1,
			balance_pay_sort INTEGER NOT NULL DEFAULT 0,
			combo_pay_enabled BOOLEAN NOT NULL DEFAULT 1,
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
		`CREATE TABLE IF NOT EXISTS blade_commerce_recharge_package (
			id INTEGER PRIMARY KEY,
			name TEXT NOT NULL,
			amount_fen INTEGER NOT NULL,
			points INTEGER NOT NULL,
			sort INTEGER NOT NULL DEFAULT 0,
			badge TEXT NOT NULL DEFAULT '',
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
		`CREATE TABLE IF NOT EXISTS blade_commerce_custom_recharge_policy (
			id INTEGER PRIMARY KEY,
			points_per_yuan INTEGER NOT NULL,
			min_amount_fen INTEGER NOT NULL,
			max_amount_fen INTEGER NOT NULL,
			integer_yuan_only BOOLEAN NOT NULL DEFAULT 1,
			apply_tier_bonus BOOLEAN NOT NULL DEFAULT 1,
			quick_amounts_fen TEXT NOT NULL DEFAULT '[2000,5000,20000]',
			revision INTEGER NOT NULL DEFAULT 1,
			tenant_id TEXT NOT NULL UNIQUE,
			create_user INTEGER NOT NULL DEFAULT 0,
			create_dept INTEGER NOT NULL DEFAULT 0,
			create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0,
			update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1,
			is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
	}
	for _, ddl := range extraDDLs {
		require.NoError(t, db.Exec(ddl).Error)
	}
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))

	settingsStub := newDirectPaySettingsStub(true, false)
	adapterStub := &directPayAdapterStub{}

	svc.Configuration.Settings = settingsStub
	svc.Configuration.DefaultNotifyOrigin = "https://gateway.example.test"
	svc.Configuration.DefaultReturnURL = "https://saber.example.test/commerce/my-points"
	svc.NewAdapter = func(channel.Merchant) (channel.Adapter, error) {
		return adapterStub, nil
	}

	adminCtx := directPayBuyerCtx(1)
	m, err := svc.Configuration.SavePaymentMerchant(adminCtx, &v1.SavePaymentMerchantRequest{
		Channel:          channel.Alipay,
		Name:             "ali-direct",
		MerchantRef:      "20880001",
		AppRef:           "20260001",
		Revision:         "0",
		CredentialFields: map[string]string{"key": "secret", "wap_enabled": "true"},
	})
	require.NoError(t, err)
	merchantID, err := domain.ID(m.Id)
	require.NoError(t, err)
	m, err = svc.Configuration.SavePaymentMerchant(adminCtx, &v1.SavePaymentMerchantRequest{
		Channel:     channel.Alipay,
		Id:          m.Id,
		Revision:    m.Revision,
		Name:        "ali-direct",
		MerchantRef: "20880001",
		AppRef:      "20260001",
		Enabled:     true,
	})
	require.NoError(t, err)

	now := domain.Now()
	require.NoError(t, db.Table("blade_commerce_payment_binding").Create(map[string]any{
		"id":          snowflake.NextID(),
		"method":      channel.Alipay,
		"merchant_id": merchantID,
		"channel":     channel.Alipay,
		"revision":    1,
		"sort":        1,
		"tenant_id":   "shop",
		"create_user": 1,
		"create_dept": 10,
		"create_time": now,
		"update_user": 1,
		"update_time": now,
		"status":      1,
		"is_deleted":  0,
	}).Error)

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

	return svc, db, settingsStub, adapterStub
}

func seedCardSKU(t *testing.T, db *gorm.DB, productName string, pointsPrice int64, saleRevision int64, cardStock int) (snowflake.ID, snowflake.ID) {
	t.Helper()
	now := domain.Now()
	prodID := snowflake.NextID()
	skuID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_product").Create(&model.Product{
		ID:           prodID,
		CategoryID:   1,
		Code:         fmt.Sprintf("P%d", prodID),
		Name:         productName,
		DeliveryType: model.DeliveryCard,
		Description:  "直付测试商品",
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
		Code:         fmt.Sprintf("S%d", skuID),
		Name:         "标准版",
		PointsPrice:  pointsPrice,
		SaleRevision: saleRevision,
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
	for i := 0; i < cardStock; i++ {
		require.NoError(t, db.Table("blade_commerce_card").Create(&model.Card{
			ID:          snowflake.NextID(),
			SKUID:       skuID,
			BatchID:     snowflake.NextID(),
			ContentHash: fmt.Sprintf("%064x", i+1),
			Ciphertext:  []byte("enc"),
			KeyVersion:  "k1",
			TenantID:    "shop",
			CreateUser:  1,
			CreateDept:  10,
			CreateTime:  now,
			UpdateUser:  1,
			UpdateTime:  now,
			Status:      model.CardAvailable,
			IsDeleted:   0,
		}).Error)
	}
	return prodID, skuID
}

func seedAssetAccount(t *testing.T, db *gorm.DB, owner int64, available int64, status int16) snowflake.ID {
	t.Helper()
	now := domain.Now()
	accID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID:            accID,
		OwnerID:       snowflake.ID(owner),
		OwnerDeptID:   10,
		AssetType:     model.AssetPoints,
		Available:     available,
		LockVersion:   1,
		StateRevision: 1,
		TenantID:      "shop",
		CreateUser:    snowflake.ID(owner),
		CreateDept:    10,
		CreateTime:    now,
		UpdateUser:    snowflake.ID(owner),
		UpdateTime:    now,
		Status:        status,
		IsDeleted:     0,
	}).Error)
	return accID
}

func TestCheckoutDirectPurchase_OneFenAndTruncationAndReplay(t *testing.T) {
	svc, db, _, adapter := setupDirectCheckoutFixture(t)
	longName := strings.Repeat("超长商品名称测试", 15) // 120 runes, 360 UTF-8 bytes
	prodID, skuID := seedCardSKU(t, db, longName, 1, 3, 2)

	ctx := directPayBuyerCtx(701)
	req := &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "3",
		UseBalance:            false,
		ExpectedBalancePoints: "",
		ExpectedCashAmountFen: "1",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "direct-one-fen-0001",
		ClientIp:              "198.51.100.8",
	}

	out, err := svc.CheckoutDirectPurchase(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, out)
	require.NotNil(t, out.Intent)
	require.NotNil(t, out.Instruction)
	require.Nil(t, out.Order)
	require.Equal(t, int32(1), adapter.calls.Load())

	// 核验通道标题截断至 <= 100 UTF-8 字节且保持合法 UTF-8。
	lastReq := adapter.last()
	require.Equal(t, int64(1), lastReq.AmountFen)
	require.LessOrEqual(t, len(lastReq.Subject), 100)
	require.True(t, utf8.ValidString(lastReq.Subject))

	require.Equal(t, prodID.String(), out.Intent.ProductId)
	require.Equal(t, skuID.String(), out.Intent.SkuId)
	require.Equal(t, "1", out.Intent.TotalPoints)
	require.False(t, out.Intent.UseBalance)
	require.Equal(t, "0", out.Intent.ExpectedBalancePoints)
	require.Equal(t, "1", out.Intent.CashPoints)
	require.Equal(t, "1", out.Intent.CashAmountFen)
	require.Equal(t, channel.Alipay, out.Intent.CashMethod)
	require.Equal(t, model.DirectPurchaseStateUnpaid, out.Intent.IntentState)
	require.False(t, out.Intent.UserRefundable)
	require.Equal(t, "NOT_PAID", out.Intent.UserRefundDisabledReason)
	require.Equal(t, "QR", out.Instruction.Kind)

	// 核验数据库落表隔离与 package_name <= 100 runes。
	var recRow struct {
		OrderScene  string `gorm:"column:order_scene"`
		PricingMode string `gorm:"column:pricing_mode"`
		PackageName string `gorm:"column:package_name"`
		AmountFen   int64  `gorm:"column:amount_fen"`
		Points      int64  `gorm:"column:points"`
		CreditState string `gorm:"column:credit_state"`
	}
	require.NoError(t, db.Table("blade_commerce_recharge_order").Where("id = ?", out.Intent.RechargeId).Take(&recRow).Error)
	require.Equal(t, model.OrderSceneDirectPurchase, recRow.OrderScene)
	require.Equal(t, PricingModeDirect, recRow.PricingMode)
	require.Equal(t, 100, utf8.RuneCountInString(recRow.PackageName))
	require.Equal(t, int64(1), recRow.AmountFen)
	require.Equal(t, int64(1), recRow.Points)
	require.Equal(t, "UNPAID", recRow.CreditState)

	// 相同 request_id 同参数重放：不重复调渠道。
	replayOut, err := svc.CheckoutDirectPurchase(ctx, req)
	require.NoError(t, err)
	require.Equal(t, int32(1), adapter.calls.Load())
	require.Equal(t, out.Intent.Id, replayOut.Intent.Id)
	require.Equal(t, out.Instruction.Value, replayOut.Instruction.Value)

	// 相同 request_id 参数冲突返回 48211。
	conflictReq := &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              2,
		SaleRevision:          "3",
		UseBalance:            false,
		ExpectedCashAmountFen: "2",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "direct-one-fen-0001",
	}
	_, err = svc.CheckoutDirectPurchase(ctx, conflictReq)
	assertCommerceCode(t, err, xerr.CommerceRequestConflict)

	// 与历史 RECHARGE 订单 request_id 冲突同样返回 48211。
	now := domain.Now()
	sum := sha256.Sum256([]byte("recharge-req"))
	require.NoError(t, db.Table("blade_commerce_recharge_order").Create(map[string]any{
		"id":                  snowflake.NextID(),
		"buyer_id":            int64(701),
		"buyer_dept_id":       int64(10),
		"account_id":          snowflake.NextID(),
		"request_id":          "recharge-req-00001",
		"request_hash":        sum[:],
		"package_id":          snowflake.NextID(),
		"package_revision":    1,
		"package_name":        "10元档",
		"pricing_mode":        PricingModePackage,
		"original_amount_fen": 1000,
		"amount_fen":          1000,
		"currency":            channel.CNY,
		"points":              1000,
		"credit_state":        "UNPAID",
		"order_scene":         model.OrderSceneRecharge,
		"tenant_id":           "shop",
		"create_user":         701,
		"create_dept":         10,
		"create_time":         now,
		"update_user":         701,
		"update_time":         now,
		"status":              1,
		"is_deleted":          0,
	}).Error)
	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "3",
		UseBalance:            false,
		ExpectedCashAmountFen: "1",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "recharge-req-00001",
	})
	assertCommerceCode(t, err, xerr.CommerceRequestConflict)
}

func TestCheckoutDirectPurchase_MixedBalanceAndValidationGuards(t *testing.T) {
	svc, db, settingsStub, adapter := setupDirectCheckoutFixture(t)
	_, skuID := seedCardSKU(t, db, "组合支付会员", 1000, 2, 10)
	seedAssetAccount(t, db, 801, 400, model.AccountActive)
	ctx := directPayBuyerCtx(801)

	// 1. 余额部分抵扣 (1000 - 400 = 600 分)。
	out, err := svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            true,
		ExpectedBalancePoints: "400",
		ExpectedCashAmountFen: "600",
		Method:                channel.Alipay,
		Terminal:              channel.Mobile,
		RequestId:             "mixed-checkout-0001",
	})
	require.NoError(t, err)
	require.True(t, out.Intent.UseBalance)
	require.Equal(t, "400", out.Intent.ExpectedBalancePoints)
	require.Equal(t, "600", out.Intent.CashPoints)
	require.Equal(t, "600", out.Intent.CashAmountFen)
	require.Equal(t, int64(600), adapter.last().AmountFen)

	// 余额账户未被冻结或扣减。
	var avail int64
	require.NoError(t, db.Table("blade_commerce_asset_account").Select("available").Where("owner_id = ?", 801).Take(&avail).Error)
	require.Equal(t, int64(400), avail)

	// 2. 余额快照不一致返回 48206。
	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            true,
		ExpectedBalancePoints: "350",
		ExpectedCashAmountFen: "650",
		Method:                channel.Alipay,
		Terminal:              channel.Mobile,
		RequestId:             "mixed-checkout-0002",
	})
	assertCommerceCode(t, err, xerr.CommerceSaleChanged)

	// 3. use_balance=false 但传非零 expected_balance_points 返回 400。
	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            false,
		ExpectedBalancePoints: "100",
		ExpectedCashAmountFen: "1000",
		Method:                channel.Alipay,
		Terminal:              channel.Mobile,
		RequestId:             "mixed-checkout-0003",
	})
	assertCommerceCode(t, err, xerr.RequestParamError)

	// 4. 金额越界 (0 或 > 100_000_000) 或与差额不等返回 48235。
	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            false,
		ExpectedCashAmountFen: "0",
		Method:                channel.Alipay,
		Terminal:              channel.Mobile,
		RequestId:             "mixed-checkout-0004",
	})
	assertCommerceCode(t, err, xerr.CommerceDirectPayAmountInvalid)

	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            false,
		ExpectedCashAmountFen: "100000001",
		Method:                channel.Alipay,
		Terminal:              channel.Mobile,
		RequestId:             "mixed-checkout-0005",
	})
	assertCommerceCode(t, err, xerr.CommerceDirectPayAmountInvalid)

	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            true,
		ExpectedBalancePoints: "400",
		ExpectedCashAmountFen: "599",
		Method:                channel.Alipay,
		Terminal:              channel.Mobile,
		RequestId:             "mixed-checkout-0006",
	})
	assertCommerceCode(t, err, xerr.CommerceDirectPayAmountInvalid)

	// 5. 余额已足够全额购买返回 48234。
	seedAssetAccount(t, db, 802, 1000, model.AccountActive)
	_, err = svc.CheckoutDirectPurchase(directPayBuyerCtx(802), &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            true,
		ExpectedBalancePoints: "1000",
		ExpectedCashAmountFen: "1",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "mixed-checkout-0007",
	})
	assertCommerceCode(t, err, xerr.CommerceBalanceSufficient)

	// 6. 单买家未过期未支付直付意图单达 5 笔上限后返回 48205；已过期未关单不计入上限。
	var firstRechargeID string
	for i := 2; i <= 5; i++ {
		res, createErr := svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
			SkuId:                 skuID.String(),
			Quantity:              1,
			SaleRevision:          "2",
			UseBalance:            true,
			ExpectedBalancePoints: "400",
			ExpectedCashAmountFen: "600",
			Method:                channel.Alipay,
			Terminal:              channel.Desktop,
			RequestId:             fmt.Sprintf("mixed-checkout-cap-%04d", i),
		})
		require.NoError(t, createErr)
		if firstRechargeID == "" {
			firstRechargeID = res.Intent.RechargeId
		}
	}
	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            true,
		ExpectedBalancePoints: "400",
		ExpectedCashAmountFen: "600",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "mixed-checkout-cap-0006",
	})
	assertCommerceCode(t, err, xerr.CommerceConflict)

	// 将其中一笔支付单置为已过期（直付意图仍为 UNPAID），再次下单应放行且新建 payment_order 具备非空 next_check_at。
	require.NoError(t, db.Table("blade_commerce_payment_order").
		Where("recharge_id = ?", firstRechargeID).
		Update("expires_at", domain.Now().Add(-time.Minute)).Error)
	afterExpireOut, err := svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            true,
		ExpectedBalancePoints: "400",
		ExpectedCashAmountFen: "600",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "mixed-checkout-cap-0007",
	})
	require.NoError(t, err)
	var payRow struct {
		NextCheckAt *time.Time `gorm:"column:next_check_at"`
	}
	require.NoError(t, db.Table("blade_commerce_payment_order").
		Select("next_check_at").
		Where("recharge_id = ?", afterExpireOut.Intent.RechargeId).
		Take(&payRow).Error)
	require.NotNil(t, payRow.NextCheckAt)

	// 7. 直付总开关关闭返回 48233（即使充值开关打开也互相独立）。
	_, err = settingsStub.UpdateManagedBool(ctx, v1.PaymentDirectPayEnabled, false, 1)
	require.NoError(t, err)
	_, err = settingsStub.UpdateManagedBool(ctx, v1.PaymentRechargeEnabled, true, 1)
	require.NoError(t, err)
	_, err = svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "2",
		UseBalance:            false,
		ExpectedCashAmountFen: "1000",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "mixed-checkout-off-0001",
	})
	assertCommerceCode(t, err, xerr.CommerceDirectPayUnavailable)
}

func TestCheckoutDirectPurchase_VPNConfirmationAndStockGuards(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	ctx := directPayBuyerCtx(901)

	// 1. 卡密库存不足返回 48210。
	_, cardSKU := seedCardSKU(t, db, "低库存卡密", 500, 1, 1)
	_, err := svc.CheckoutDirectPurchase(ctx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 cardSKU.String(),
		Quantity:              2,
		SaleRevision:          "1",
		UseBalance:            false,
		ExpectedCashAmountFen: "1000",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "stock-guard-req-0001",
	})
	assertCommerceCode(t, err, xerr.CommerceStockInsufficient)

	// 2. SERVICE/VPN 预检与 confirmation 摘要校验。
	now := domain.Now()
	prodID := snowflake.NextID()
	vpnSKU := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_product").Create(&model.Product{
		ID:           prodID,
		CategoryID:   1,
		Code:         fmt.Sprintf("VPN%d", prodID),
		Name:         "VPN月卡",
		DeliveryType: model.DeliveryService,
		Description:  "VPN直付测试商品",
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
		ID:           vpnSKU,
		ProductID:    prodID,
		Code:         fmt.Sprintf("VS%d", vpnSKU),
		Name:         "30天套餐",
		PointsPrice:  1500,
		SaleRevision: 4,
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
	require.NoError(t, db.Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID:        vpnSKU,
		ProviderCode: "vpn",
		VersionID:    "ver-1",
		DisplayJSON:  `{"id":"ver-1","title":"30天"}`,
		TenantID:     "shop",
		CreateUser:   1,
		CreateTime:   now,
		UpdateUser:   1,
		UpdateTime:   now,
	}).Error)

	expectedConfirm := domain.Digest("VPN_PURCHASE_V2", "shop", int64(901), prodID, vpnSKU,
		int64(4), int64(1500), "ver-1",
	)
	cat := &directCatalogStub{
		verification: &DirectPurchaseVerification{
			ProviderCode:      "vpn",
			HasVPN:            true,
			VPNReason:         "",
			VPNRequiresDigest: true,
			VPNExpectedDigest: expectedConfirm,
		},
	}

	// 缺少或过期 confirmation 返回 48206。
	_, err = svc.CheckoutDirectPurchaseWithCatalog(ctx, cat, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 vpnSKU.String(),
		Quantity:              1,
		SaleRevision:          "4",
		UseBalance:            false,
		ExpectedCashAmountFen: "1500",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "vpn-direct-req-0001",
		Confirmation:          strings.Repeat("a", 64),
	})
	assertCommerceCode(t, err, xerr.CommerceSaleChanged)

	// 有效 confirmation 放行成功。
	out, err := svc.CheckoutDirectPurchaseWithCatalog(ctx, cat, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 vpnSKU.String(),
		Quantity:              1,
		SaleRevision:          "4",
		UseBalance:            false,
		ExpectedCashAmountFen: "1500",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "vpn-direct-req-0002",
		Confirmation:          expectedConfirm,
	})
	require.NoError(t, err)
	require.Equal(t, model.DeliveryService, out.Intent.DeliveryType)

	// 不可购买的 VPN 冲突返回 48219。
	cat.verification = &DirectPurchaseVerification{
		ProviderCode: "vpn",
		HasVPN:       true,
		VPNReason:    "plan_conflict",
	}
	_, err = svc.CheckoutDirectPurchaseWithCatalog(ctx, cat, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 vpnSKU.String(),
		Quantity:              1,
		SaleRevision:          "4",
		UseBalance:            false,
		ExpectedCashAmountFen: "1500",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "vpn-direct-req-0003",
	})
	assertCommerceCode(t, err, xerr.CommerceVPNPlanConflict)

	// VPN 账户冻结返回 48246。
	cat.verification = &DirectPurchaseVerification{
		ProviderCode: "vpn",
		HasVPN:       true,
		VPNReason:    "account_frozen",
	}
	_, err = svc.CheckoutDirectPurchaseWithCatalog(ctx, cat, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 vpnSKU.String(),
		Quantity:              1,
		SaleRevision:          "4",
		UseBalance:            false,
		ExpectedCashAmountFen: "1500",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "vpn-direct-req-0004",
	})
	assertCommerceCode(t, err, xerr.CommerceVPNAccountFrozen)
}

// TestCheckoutDirectPurchase_ComboPayPolicyGuard 验证关闭组合抵扣时拦截余额组合单（48238）并允许纯在线直付。
func TestCheckoutDirectPurchase_ComboPayPolicyGuard(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	adminCtx := directPayBuyerCtx(1)
	buyerCtx := directPayBuyerCtx(902)

	_, skuID := seedCardSKU(t, db, "组合策略测试卡密", 1000, 1, 5)
	seedAssetAccount(t, db, 902, 400, model.AccountActive)

	_, err := svc.Configuration.SavePaymentSettings(adminCtx, &v1.SavePaymentSettingsRequest{
		Scope: "PLATFORM_POLICY",
		PlatformPolicy: &v1.PaymentPlatformPolicy{
			BalancePayEnabled: true,
			BalancePaySort:    0,
			ComboPayEnabled:   false,
			DefaultMethod:     "AUTO",
			Revision:          "0",
		},
	})
	require.NoError(t, err)

	// 1. use_balance=true 触发 48238 拦截。
	_, err = svc.CheckoutDirectPurchase(buyerCtx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "1",
		UseBalance:            true,
		ExpectedBalancePoints: "400",
		ExpectedCashAmountFen: "600",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "combo-policy-block-0001",
	})
	assertCommerceCode(t, err, xerr.CommerceComboPayDisabled)

	// 2. use_balance=false 纯在线直付不受影响，正常建单。
	pureOut, err := svc.CheckoutDirectPurchase(buyerCtx, &v1.CheckoutDirectPurchaseRequest{
		SkuId:                 skuID.String(),
		Quantity:              1,
		SaleRevision:          "1",
		UseBalance:            false,
		ExpectedCashAmountFen: "1000",
		Method:                channel.Alipay,
		Terminal:              channel.Desktop,
		RequestId:             "combo-policy-pure-0001",
	})
	require.NoError(t, err)
	require.False(t, pureOut.Intent.UseBalance)
	require.Equal(t, "1000", pureOut.Intent.CashAmountFen)
}

// TestCheckoutDirectPurchase_VPNUpgradeAndRefundLock 验证：
// - 直付/组合支付升档按 UpgradeQuote 折抵后 PayablePoints 计价，并将支付单过期时间裁剪为 min(checkoutTTL, quote.ExpiresAt)
// - 0实付全额折抵升档拦截返回 CommerceBalanceSufficient (48234)
// - 直付关联原单 upgrade_credit_locked=true 时拦截 Refund 与 ApplyMyRefundScoped (48240)
func TestCheckoutDirectPurchase_VPNUpgradeAndRefundLock(t *testing.T) {
	svc, db, _, _ := setupDirectCheckoutFixture(t)
	require.NoError(t, db.Exec(`CREATE TABLE IF NOT EXISTS blade_commerce_fulfillment_task (
		id INTEGER PRIMARY KEY,
		order_id INTEGER NOT NULL,
		tenant_id TEXT NOT NULL,
		state INTEGER NOT NULL,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`).Error)
	buyerCtx := directPayBuyerCtx(903)
	adminCtx := database.WithDataScope(directPayBuyerCtx(1), database.DataScope{Type: database.DataScopeAll})
	now := domain.Now()

	prodID := snowflake.NextID()
	vpnSKU := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_product").Create(&model.Product{
		ID: prodID, CategoryID: 1, Code: "VPN-UP-PROD", Name: "VPN 专业版",
		DeliveryType: model.DeliveryService, Sort: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 10, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_sku").Create(&model.SKU{
		ID: vpnSKU, ProductID: prodID, Code: "VPN-PRO", Name: "30天", PointsPrice: 1500, SaleRevision: 3, LockVersion: 1,
		Sort: 1, TenantID: "shop", CreateUser: 1, CreateDept: 10, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID: vpnSKU, ProviderCode: "vpn", VersionID: "ver-pro", DisplayJSON: `{"id":"ver-pro"}`,
		TenantID: "shop", CreateUser: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
	}).Error)

	subID := snowflake.NextID()
	srcOrderID := snowflake.NextID()
	require.NoError(t, db.Table("blade_commerce_order").Create(&model.Order{
		ID: srcOrderID, OrderNo: "P" + srcOrderID.String(), BuyerID: 903, BuyerDeptID: 10,
		SettlementMethod: model.AssetPoints, Unit: model.UnitPoint,
		TotalPoints: 500, BalancePoints: 500, OriginalPoints: 500,
		CompletedTime: now, TenantID: "shop", CreateUser: 903, CreateDept: 10, CreateTime: now, UpdateUser: 903, UpdateTime: now, Status: 1,
	}).Error)

	// 1. 0实付升档报价单 -> 返回 48234 引导走余额 0 元确认
	zeroToken := strings.Repeat("b", 64)
	require.NoError(t, db.Table("blade_commerce_upgrade_quote").Create(&model.UpgradeQuote{
		ID: snowflake.NextID(), QuoteToken: zeroToken, BuyerID: 903, ProductID: prodID, SKUID: vpnSKU,
		SaleRevision: 3, VersionID: "ver-pro", SourceSubscriptionID: subID, SourceOrderID: srcOrderID,
		SourceTier: 1, TargetTier: 2, SourceStartsAt: now.Unix() - 100, SourceExpiresAt: now.Unix() + 1000,
		OriginalPoints: 1500, CreditPoints: 1500, PayablePoints: 0, DetailJSON: `{"credit_points":1500,"payable_points":0}`,
		QuotedAt: now, ExpiresAt: now.Add(5 * time.Minute),
		TenantID: "shop", CreateUser: 903, CreateTime: now, UpdateUser: 903, UpdateTime: now, Status: 1,
	}).Error)
	cat := &directCatalogStub{
		verification: &DirectPurchaseVerification{
			ProviderCode:            "vpn",
			HasVPN:                  true,
			VPNAction:               "upgrade",
			VPNVersionID:            "ver-pro",
			VPNSourceSubscriptionID: subID,
		},
	}
	_, err := svc.CheckoutDirectPurchaseWithCatalog(buyerCtx, cat, &v1.CheckoutDirectPurchaseRequest{
		SkuId: vpnSKU.String(), Quantity: 1, SaleRevision: "3", UseBalance: false,
		ExpectedCashAmountFen: "1500", Method: channel.Alipay, Terminal: channel.Desktop,
		RequestId: "vpn-upgrade-zero-req-01", Confirmation: zeroToken,
	})
	assertCommerceCode(t, err, xerr.CommerceBalanceSufficient)

	// 2. 正常折抵报价单（1500 - 400 = 1100，报价 90 秒后过期 < 支付默认 15 分钟 TTL）
	seedAssetAccount(t, db, 903, 200, model.AccountActive)
	validToken := strings.Repeat("c", 64)
	quoteExp := now.Add(90 * time.Second).UTC()
	require.NoError(t, db.Table("blade_commerce_upgrade_quote").Create(&model.UpgradeQuote{
		ID: snowflake.NextID(), QuoteToken: validToken, BuyerID: 903, ProductID: prodID, SKUID: vpnSKU,
		SaleRevision: 3, VersionID: "ver-pro", SourceSubscriptionID: subID, SourceOrderID: srcOrderID,
		SourceTier: 1, TargetTier: 2, SourceStartsAt: now.Unix() - 100, SourceExpiresAt: now.Unix() + 1000,
		OriginalPoints: 1500, CreditPoints: 400, PayablePoints: 1100, DetailJSON: `{"credit_points":400,"payable_points":1100}`,
		QuotedAt: now, ExpiresAt: quoteExp,
		TenantID: "shop", CreateUser: 903, CreateTime: now, UpdateUser: 903, UpdateTime: now, Status: 1,
	}).Error)
	out, err := svc.CheckoutDirectPurchaseWithCatalog(buyerCtx, cat, &v1.CheckoutDirectPurchaseRequest{
		SkuId: vpnSKU.String(), Quantity: 1, SaleRevision: "3", UseBalance: true,
		ExpectedBalancePoints: "200", ExpectedCashAmountFen: "900",
		Method: channel.Alipay, Terminal: channel.Desktop,
		RequestId: "vpn-upgrade-mixed-req-01", Confirmation: validToken,
	})
	require.NoError(t, err)
	require.Equal(t, "1500", out.Intent.OriginalPoints)
	require.Equal(t, "400", out.Intent.CreditPoints)
	require.Equal(t, "1100", out.Intent.TotalPoints)
	require.Equal(t, "upgrade", out.Intent.VpnChangeAction)
	require.Equal(t, quoteExp.UTC().Format(time.RFC3339Nano), out.Intent.QuoteExpiresAt)
	var payExpRow struct {
		ExpiresAt time.Time
	}
	require.NoError(t, db.Table("blade_commerce_payment_order").Select("expires_at").Where("recharge_id = ?", out.Intent.RechargeId).Take(&payExpRow).Error)
	require.False(t, payExpRow.ExpiresAt.After(quoteExp.Add(time.Second)), "支付单有效期必须裁剪到不晚于报价单过期时间")

	// 3. 当直付对应成品单 upgrade_credit_locked=true 时，Refund 与 ApplyMyRefundScoped 均返回 48240
	require.NoError(t, db.Table("blade_commerce_payment_order").
		Where("recharge_id = ?", out.Intent.RechargeId).
		Update("state", "PAID").Error)
	require.NoError(t, db.Table("blade_commerce_recharge_order").
		Where("id = ?", out.Intent.RechargeId).
		Update("credit_state", "CREDITED").Error)
	require.NoError(t, db.Table("blade_commerce_direct_purchase").
		Where("id = ?", out.Intent.Id).
		Updates(map[string]any{
			"intent_state": model.DirectPurchaseStateCompleted,
			"order_id":     srcOrderID,
		}).Error)
	require.NoError(t, db.Table("blade_commerce_order").Where("id = ?", srcOrderID).Update("upgrade_credit_locked", true).Error)

	_, err = svc.Refund(adminCtx, &v1.RefundRechargeRequest{
		RechargeId: out.Intent.RechargeId, Reason: "管理员试探退款", RequestId: "adm-refund-locked-01",
	})
	assertCommerceCode(t, err, xerr.CommerceUpgradeCreditRefundBlocked)
	_, err = svc.ApplyMyRefundScoped(buyerCtx, &v1.ApplyMyRefundRequest{
		RechargeId: out.Intent.RechargeId, Reason: "用户申请退款", RequestId: "usr-refund-locked-01",
	}, true)
	assertCommerceCode(t, err, xerr.CommerceUpgradeCreditRefundBlocked)
}
