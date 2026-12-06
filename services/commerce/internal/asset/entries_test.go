package asset

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func TestListEntriesDirectPayPassThroughFoldingAndOrderID(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })

	for _, plugin := range []gorm.Plugin{
		tenant.NewTenantPlugin(),
		database.NewAuditPlugin(),
		database.NewDataScopePlugin(),
	} {
		require.NoError(t, db.Use(plugin))
	}
	for _, entity := range []any{
		&model.AssetAccount{},
		&model.AssetEntry{},
		&model.Order{},
		&model.DirectPurchase{},
	} {
		stmt := &gorm.Statement{DB: db}
		require.NoError(t, stmt.Parse(entity))
		require.NoError(t, db.Migrator().AutoMigrate(entity))
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	buyerID := snowflake.ID(8)
	accID := snowflake.ID(9008)
	ctx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: buyerID.Int64(), DeptID: 10, Category: jwt.TokenTypeAccess},
	)
	writeCtx := database.WithSensitiveSQL(ctx)

	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: buyerID, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 600, LockVersion: 7, StateRevision: 1, TenantID: "shop",
		CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: model.AccountActive,
	}).Error)

	// 1. 主动充值 (+500) + 纯余额购买 (-100)
	balOrderID := snowflake.ID(1001)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(&model.Order{
		ID: balOrderID, OrderNo: "P1001", BuyerID: buyerID, BuyerDeptID: 10,
		SettlementMethod: model.AssetPoints, Unit: model.UnitPoint, TotalPoints: 100, BalancePoints: 100,
		CompletedTime: now.Add(time.Second), TenantID: "shop",
		CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: 1,
	}).Error)

	// 2. 纯直付已成交：expected_balance_points = 0, intent_state = COMPLETED
	dpPureID := snowflake.ID(2001)
	recPureID := snowflake.ID(3001)
	ordPureID := snowflake.ID(1002)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpPureID, RechargeID: recPureID, BuyerID: buyerID, BuyerDeptID: 10,
		ProductID: 1, SKUID: 2, SaleRevision: 1, DeliveryType: model.DeliveryCard,
		ProductName: "纯直付商品", SKUName: "月卡", Quantity: 1, UnitPoints: 500, TotalPoints: 500,
		UseBalance: false, ExpectedBalancePoints: 0, CashPoints: 500, CashAmountFen: 500, CashMethod: "ALIPAY",
		IntentState: model.DirectPurchaseStateCompleted, OrderID: &ordPureID,
		TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(&model.Order{
		ID: ordPureID, OrderNo: "P1002", BuyerID: buyerID, BuyerDeptID: 10,
		SettlementMethod: model.SettlementDirectPay, Unit: model.UnitPoint, TotalPoints: 500,
		CashPoints: 500, CashAmountFen: 500, CashMethod: "ALIPAY", DirectPurchaseID: &dpPureID,
		CompletedTime: now.Add(2 * time.Second), TenantID: "shop",
		CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: 1,
	}).Error)

	// 3. 组合支付已成交：expected_balance_points = 200, settlement_method = MIXED
	dpMixedID := snowflake.ID(2002)
	recMixedID := snowflake.ID(3002)
	ordMixedID := snowflake.ID(1003)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpMixedID, RechargeID: recMixedID, BuyerID: buyerID, BuyerDeptID: 10,
		ProductID: 1, SKUID: 2, SaleRevision: 1, DeliveryType: model.DeliveryCard,
		ProductName: "组合商品", SKUName: "季卡", Quantity: 1, UnitPoints: 500, TotalPoints: 500,
		UseBalance: true, ExpectedBalancePoints: 200, CashPoints: 300, CashAmountFen: 300, CashMethod: "WECHAT",
		IntentState: model.DirectPurchaseStateCompleted, OrderID: &ordMixedID,
		TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(&model.Order{
		ID: ordMixedID, OrderNo: "P1003", BuyerID: buyerID, BuyerDeptID: 10,
		SettlementMethod: model.SettlementMixed, Unit: model.UnitPoint, TotalPoints: 500,
		BalancePoints: 200, CashPoints: 300, CashAmountFen: 300, CashMethod: "WECHAT", DirectPurchaseID: &dpMixedID,
		CompletedTime: now.Add(3 * time.Second), TenantID: "shop",
		CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: 1,
	}).Error)

	// 4. 直付兜底转余额：expected_balance_points = 0, intent_state = FALLBACK_CREDITED（永不折叠）
	dpFallbackID := snowflake.ID(2003)
	recFallbackID := snowflake.ID(3003)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
		ID: dpFallbackID, RechargeID: recFallbackID, BuyerID: buyerID, BuyerDeptID: 10,
		ProductID: 1, SKUID: 2, SaleRevision: 1, DeliveryType: model.DeliveryCard,
		ProductName: "售罄商品", SKUName: "月卡", Quantity: 1, UnitPoints: 400, TotalPoints: 400,
		UseBalance: false, ExpectedBalancePoints: 0, CashPoints: 400, CashAmountFen: 400, CashMethod: "ALIPAY",
		IntentState: model.DirectPurchaseStateFallbackCredited, FallbackReason: model.FallbackReasonOutOfStock,
		TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: now, UpdateUser: buyerID, UpdateTime: now, Status: 1,
	}).Error)

	entries := []model.AssetEntry{
		{ID: 4001, AccountID: accID, AccountRevision: 1, Delta: 500, BeforeValue: 0, AfterValue: 500, SourceType: "RECHARGE", SourceID: 9001, Reason: "充值", TenantID: "shop", CreateUser: 0, CreateDept: 0, CreateTime: now},
		{ID: 4002, AccountID: accID, AccountRevision: 2, Delta: -100, BeforeValue: 500, AfterValue: 400, SourceType: "REDEMPTION", SourceID: balOrderID, Reason: "余额购买", TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: now.Add(time.Second)},
		{ID: 4003, AccountID: accID, AccountRevision: 3, Delta: 500, BeforeValue: 400, AfterValue: 900, SourceType: model.SourceDirectPay, SourceID: recPureID, Reason: "纯直付入账", TenantID: "shop", CreateUser: 0, CreateDept: 0, CreateTime: now.Add(2 * time.Second)},
		{ID: 4004, AccountID: accID, AccountRevision: 4, Delta: -500, BeforeValue: 900, AfterValue: 400, SourceType: "REDEMPTION", SourceID: ordPureID, Reason: "纯直付购买", TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: now.Add(2 * time.Second)},
		{ID: 4005, AccountID: accID, AccountRevision: 5, Delta: 300, BeforeValue: 400, AfterValue: 700, SourceType: model.SourceDirectPay, SourceID: recMixedID, Reason: "组合入账", TenantID: "shop", CreateUser: 0, CreateDept: 0, CreateTime: now.Add(3 * time.Second)},
		{ID: 4006, AccountID: accID, AccountRevision: 6, Delta: -500, BeforeValue: 700, AfterValue: 200, SourceType: "REDEMPTION", SourceID: ordMixedID, Reason: "组合购买", TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: now.Add(3 * time.Second)},
		{ID: 4007, AccountID: accID, AccountRevision: 7, Delta: 400, BeforeValue: 200, AfterValue: 600, SourceType: model.SourceDirectPay, SourceID: recFallbackID, Reason: "兜底入账", TenantID: "shop", CreateUser: 0, CreateDept: 0, CreateTime: now.Add(4 * time.Second)},
	}
	for _, entry := range entries {
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_entry").Create(&entry).Error)
	}

	svc := Service{DB: db, Tenant: "shop"}

	// 1. 买家默认折叠纯直付 0 净变动成对流水（隐藏 4003 与 4004），保留 RECHARGE / 余额购买 / MIXED / FALLBACK_CREDITED。
	folded, err := svc.ListEntries(ctx, &v1.EntryListRequest{Current: 1, Size: 20}, true)
	require.NoError(t, err)
	require.EqualValues(t, 5, folded.Total)
	gotIDs := make([]string, 0, len(folded.Records))
	byID := make(map[string]*v1.Entry, len(folded.Records))
	for _, rec := range folded.Records {
		gotIDs = append(gotIDs, rec.Id)
		byID[rec.Id] = rec
	}
	require.Equal(t, []string{"4007", "4006", "4005", "4002", "4001"}, gotIDs)
	require.Empty(t, byID["4001"].OrderId)
	require.Equal(t, balOrderID.String(), byID["4002"].OrderId)
	require.Equal(t, ordMixedID.String(), byID["4005"].OrderId)
	require.Equal(t, ordMixedID.String(), byID["4006"].OrderId)
	require.Empty(t, byID["4007"].OrderId) // FALLBACK_CREDITED 未生成商品订单

	// 2. 买家开启 include_direct_pass_through = true 返回全量 7 条，且纯直付成对流水均带 order_id。
	expanded, err := svc.ListEntries(ctx, &v1.EntryListRequest{Current: 1, Size: 20, IncludeDirectPassThrough: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 7, expanded.Total)
	expByID := make(map[string]*v1.Entry, len(expanded.Records))
	for _, rec := range expanded.Records {
		expByID[rec.Id] = rec
	}
	require.Equal(t, ordPureID.String(), expByID["4003"].OrderId)
	require.Equal(t, ordPureID.String(), expByID["4004"].OrderId)

	// 3. 运营端 ListEntries 始终全量返回（即便 IncludeDirectPassThrough = false）。
	adminList, err := svc.ListEntries(ctx, &v1.EntryListRequest{Current: 1, Size: 20}, false)
	require.NoError(t, err)
	require.EqualValues(t, 7, adminList.Total)

	// 4. 支持按 source_type = DIRECT_PAY 筛选。
	directOnly, err := svc.ListEntries(ctx, &v1.EntryListRequest{Current: 1, Size: 20, SourceType: model.SourceDirectPay}, false)
	require.NoError(t, err)
	require.EqualValues(t, 3, directOnly.Total)

	// 5. 支持按 direction = INCOME / EXPENSE 筛选（兼容折叠规则），并拒绝非法 direction。
	incomeList, err := svc.ListEntries(ctx, &v1.EntryListRequest{Current: 1, Size: 20, Direction: "INCOME"}, true)
	require.NoError(t, err)
	require.EqualValues(t, 3, incomeList.Total)
	incomeIDs := make([]string, 0, len(incomeList.Records))
	for _, rec := range incomeList.Records {
		incomeIDs = append(incomeIDs, rec.Id)
	}
	require.Equal(t, []string{"4007", "4005", "4001"}, incomeIDs)

	expenseList, err := svc.ListEntries(ctx, &v1.EntryListRequest{Current: 1, Size: 20, Direction: "EXPENSE"}, true)
	require.NoError(t, err)
	require.EqualValues(t, 2, expenseList.Total)
	expenseIDs := make([]string, 0, len(expenseList.Records))
	for _, rec := range expenseList.Records {
		expenseIDs = append(expenseIDs, rec.Id)
	}
	require.Equal(t, []string{"4006", "4002"}, expenseIDs)

	_, err = svc.ListEntries(ctx, &v1.EntryListRequest{Current: 1, Size: 20, Direction: "INVALID"}, true)
	var ce *xerr.CodeError
	require.ErrorAs(t, err, &ce)
	require.Equal(t, xerr.RequestParamError, ce.Code)
}
