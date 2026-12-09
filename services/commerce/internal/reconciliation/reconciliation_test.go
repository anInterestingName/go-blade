package reconciliation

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
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func setupReconcileTestDB(t *testing.T) *gorm.DB {
	t.Helper()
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
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))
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
		pricing_mode TEXT NOT NULL DEFAULT 'DIRECT',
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
		credit_state TEXT NOT NULL DEFAULT 'CREDITED',
		credit_entry_id INTEGER,
		credit_failure_code TEXT NOT NULL DEFAULT '',
		next_credit_at DATETIME,
		order_scene TEXT NOT NULL DEFAULT 'DIRECT_PURCHASE',
		tenant_id TEXT NOT NULL,
		create_user INTEGER NOT NULL DEFAULT 0,
		create_dept INTEGER NOT NULL DEFAULT 0,
		create_time DATETIME NOT NULL,
		update_user INTEGER NOT NULL DEFAULT 0,
		update_time DATETIME NOT NULL,
		status INTEGER NOT NULL DEFAULT 1,
		is_deleted INTEGER NOT NULL DEFAULT 0
	)`).Error)
	return db
}

func TestCheckOrderDirectAndMixedSettlementValidation(t *testing.T) {
	db := setupReconcileTestDB(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	ctx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 10, Category: jwt.TokenTypeAccess},
	)
	writeCtx := database.WithSensitiveSQL(ctx)

	buyerID := snowflake.ID(8)
	accID := snowflake.ID(9008)
	// 初始余额 200（来自 RECHARGE 200），随后：
	// - rev 2: DIRECT_PAY +500，rev 3: REDEMPTION -500 (纯直付，余额仍 200)
	// - rev 4: DIRECT_PAY +300，rev 5: REDEMPTION -500 (组合支付，余额 200+300-500 = 0)
	// - rev 6: RECHARGE +400，rev 7: REDEMPTION -400 (BALANCE，余额 0)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: accID, OwnerID: buyerID, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 0, LockVersion: 7, StateRevision: 1, TenantID: "shop",
		CreateUser: buyerID, CreateDept: 10, CreateTime: now.Add(-time.Hour), UpdateUser: buyerID, UpdateTime: now, Status: model.AccountActive,
	}).Error)

	seedFileOrder := func(ordID snowflake.ID, method string, total, bal, cash int64, cashMethod string, dpID, recID, dpEntryID, redEntryID snowflake.ID, tOffset time.Duration) {
		ts := now.Add(tOffset)
		assetID := snowflake.NextID()
		entID := snowflake.NextID()
		itemID := snowflake.NextID()
		delID := snowflake.NextID()
		settleID := snowflake.NextID()
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(&model.Order{
			ID: ordID, OrderNo: "P" + ordID.String(), BuyerID: buyerID, BuyerDeptID: 10,
			SettlementMethod: method, Unit: model.UnitPoint, TotalPoints: total,
			BalancePoints: bal, CashPoints: cash, CashAmountFen: cash, CashMethod: cashMethod,
			DirectPurchaseID: func() *snowflake.ID {
				if dpID > 0 {
					return &dpID
				}
				return nil
			}(),
			CompletedTime: ts, TenantID: "shop",
			CreateUser: buyerID, CreateDept: 10, CreateTime: ts, UpdateUser: buyerID, UpdateTime: ts, Status: 1,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order_item").Create(&model.OrderItem{
			ID: itemID, OrderID: ordID, ProductID: 1, SKUID: 2, ProductName: "资料", SKUName: "默认", SKUCode: "SKU",
			SaleRevision: 1, DeliveryType: model.DeliveryFile, PointsPrice: total, Quantity: 1, TotalPoints: total,
			ProductAssetID: &assetID, TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_entitlement").Create(&model.Entitlement{
			ID: entID, BuyerID: buyerID, BuyerDeptID: 10, OrderItemID: itemID, ProductAssetID: assetID,
			TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: ts, UpdateUser: buyerID, UpdateTime: ts, Status: 1,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_delivery").Create(&model.Delivery{
			ID: delID, OrderItemID: itemID, UnitNo: 1, DeliveryType: model.DeliveryFile, EntitlementID: &entID,
			TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_settlement").Create(&model.Settlement{
			ID: settleID, OrderID: ordID, Method: model.AssetPoints, Unit: model.UnitPoint, Amount: total, AssetEntryID: &redEntryID,
			TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: ts,
		}).Error)
		if dpID > 0 {
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
				ID: dpID, RechargeID: recID, BuyerID: buyerID, BuyerDeptID: 10,
				ProductID: 1, SKUID: 2, SaleRevision: 1, DeliveryType: model.DeliveryFile,
				ProductName: "资料", SKUName: "默认", Quantity: 1, UnitPoints: total, TotalPoints: total,
				UseBalance: bal > 0, ExpectedBalancePoints: bal, CashPoints: cash, CashAmountFen: cash, CashMethod: cashMethod,
				IntentState: model.DirectPurchaseStateCompleted, OrderID: &ordID,
				TenantID: "shop", CreateUser: buyerID, CreateDept: 10, CreateTime: ts, UpdateUser: buyerID, UpdateTime: ts, Status: 1,
			}).Error)
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_recharge_order").Create(map[string]any{
				"id": recID, "buyer_id": buyerID, "buyer_dept_id": 10, "account_id": accID,
				"request_id": "rec-" + recID.String(), "request_hash": make([]byte, 32),
				"package_name": "资料", "pricing_mode": "DIRECT", "original_amount_fen": cash, "amount_fen": cash,
				"currency": "CNY", "points": cash, "credit_state": "CREDITED", "credit_entry_id": dpEntryID,
				"order_scene": model.OrderSceneDirectPurchase, "tenant_id": "shop",
				"create_user": buyerID, "create_dept": 10, "create_time": ts, "update_user": buyerID, "update_time": ts, "status": 1, "is_deleted": 0,
			}).Error)
		}
	}

	entries := []model.AssetEntry{
		{ID: 5001, AccountID: accID, AccountRevision: 1, Delta: 200, BeforeValue: 0, AfterValue: 200, SourceType: "RECHARGE", SourceID: 8001, Reason: "充值", TenantID: "shop", CreateTime: now.Add(-30 * time.Minute)},
		{ID: 5002, AccountID: accID, AccountRevision: 2, Delta: 500, BeforeValue: 200, AfterValue: 700, SourceType: model.SourceDirectPay, SourceID: 7002, Reason: "纯直付入账", TenantID: "shop", CreateTime: now.Add(-20 * time.Minute)},
		{ID: 5003, AccountID: accID, AccountRevision: 3, Delta: -500, BeforeValue: 700, AfterValue: 200, SourceType: "REDEMPTION", SourceID: 1002, Reason: "纯直付购买", TenantID: "shop", CreateTime: now.Add(-20 * time.Minute)},
		{ID: 5004, AccountID: accID, AccountRevision: 4, Delta: 300, BeforeValue: 200, AfterValue: 500, SourceType: model.SourceDirectPay, SourceID: 7003, Reason: "组合入账", TenantID: "shop", CreateTime: now.Add(-15 * time.Minute)},
		{ID: 5005, AccountID: accID, AccountRevision: 5, Delta: -500, BeforeValue: 500, AfterValue: 0, SourceType: "REDEMPTION", SourceID: 1003, Reason: "组合购买", TenantID: "shop", CreateTime: now.Add(-15 * time.Minute)},
		{ID: 5006, AccountID: accID, AccountRevision: 6, Delta: 400, BeforeValue: 0, AfterValue: 400, SourceType: "RECHARGE", SourceID: 8002, Reason: "充值", TenantID: "shop", CreateTime: now.Add(-10 * time.Minute)},
		{ID: 5007, AccountID: accID, AccountRevision: 7, Delta: -400, BeforeValue: 400, AfterValue: 0, SourceType: "REDEMPTION", SourceID: 1004, Reason: "余额购买", TenantID: "shop", CreateTime: now.Add(-10 * time.Minute)},
	}
	for _, entry := range entries {
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_entry").Create(&entry).Error)
	}

	seedFileOrder(1002, model.SettlementDirectPay, 500, 0, 500, "ALIPAY", 6002, 7002, 5002, 5003, -20*time.Minute)
	seedFileOrder(1003, model.SettlementMixed, 500, 200, 300, "WECHAT", 6003, 7003, 5004, 5005, -15*time.Minute)
	seedFileOrder(1004, model.SettlementBalance, 400, 400, 0, "", 0, 0, 0, 5007, -10*time.Minute)

	svc := Service{DB: db, Tenant: "shop"}
	req := &v1.ReconcileRequest{
		FromTime: now.Add(-time.Hour).Format(time.RFC3339Nano),
		ToTime:   now.Add(500 * time.Millisecond).Format(time.RFC3339Nano),
	}

	// 1. 合法 DIRECT_PAY + MIXED + BALANCE 订单与全量 ACCOUNT_CHAIN 均零差异。
	clean, err := svc.Check(ctx, req, false)
	require.NoError(t, err)
	require.Empty(t, clean.Records)
	require.False(t, clean.Truncated)

	// 2. 非法 settlement_method 报 ORDER_SETTLEMENT。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1004).Update("settlement_method", "CASH").Error)
	resBadMethod, err := svc.Check(ctx, req, false)
	require.NoError(t, err)
	require.Len(t, resBadMethod.Records, 1)
	require.Equal(t, "ORDER_SETTLEMENT", resBadMethod.Records[0].Kind)
	require.Equal(t, "1004", resBadMethod.Records[0].SubjectId)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1004).Update("settlement_method", model.SettlementBalance).Error)

	// 3. balance_points + cash_points != total_points 与 cash_points != cash_amount_fen 均报 ORDER_SETTLEMENT。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1003).Update("balance_points", 199).Error)
	resBadSum, err := svc.Check(ctx, req, false)
	require.NoError(t, err)
	require.Len(t, resBadSum.Records, 1)
	require.Equal(t, "1003", resBadSum.Records[0].SubjectId)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1003).Update("balance_points", 200).Error)

	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1002).Update("cash_amount_fen", 499).Error)
	resBadFen, err := svc.Check(ctx, req, false)
	require.NoError(t, err)
	require.Len(t, resBadFen.Records, 1)
	require.Equal(t, "1002", resBadFen.Records[0].SubjectId)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1002).Update("cash_amount_fen", 500).Error)

	// 4. direct_purchase 非 COMPLETED 或 recharge_order 缺少 DIRECT_PAY 入账分录均报 ORDER_SETTLEMENT。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_direct_purchase").Where("id = ?", 6002).Update("intent_state", model.DirectPurchaseStateFallbackCredited).Error)
	resBadDP, err := svc.Check(ctx, req, false)
	require.NoError(t, err)
	require.Len(t, resBadDP.Records, 1)
	require.Equal(t, "1002", resBadDP.Records[0].SubjectId)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_direct_purchase").Where("id = ?", 6002).Update("intent_state", model.DirectPurchaseStateCompleted).Error)

	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_recharge_order").Where("id = ?", 7003).Update("credit_entry_id", nil).Error)
	resMissingCreditEntry, err := svc.Check(ctx, req, false)
	require.NoError(t, err)
	require.Len(t, resMissingCreditEntry.Records, 1)
	require.Equal(t, "1003", resMissingCreditEntry.Records[0].SubjectId)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_recharge_order").Where("id = ?", 7003).Update("credit_entry_id", 5004).Error)

	// 5. 数据范围受限不越权捏造 ORDER_SETTLEMENT。
	restrictedCtx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeDept, DeptID: 99}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 99, Category: jwt.TokenTypeAccess},
	)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1002).Update("buyer_dept_id", 99).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_entitlement").Where("tenant_id = ?", "shop").Update("buyer_dept_id", 99).Error)
	resRestricted, err := svc.Check(restrictedCtx, req, false)
	require.NoError(t, err)
	require.Empty(t, resRestricted.Records)
	require.True(t, resRestricted.Truncated)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Where("id = ?", 1002).Update("buyer_dept_id", 10).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_entitlement").Where("tenant_id = ?", "shop").Update("buyer_dept_id", 10).Error)

	// 6. ACCOUNT_CHAIN 篡改任何一条直付流水（含纯直付入账）均立即被检出。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_entry").Where("id = ?", 5002).Update("after_value", 701).Error)
	resBrokenChain, err := svc.Check(ctx, req, false)
	require.NoError(t, err)
	require.NotEmpty(t, resBrokenChain.Records)
	require.Equal(t, "ACCOUNT_CHAIN", resBrokenChain.Records[0].Kind)
}
