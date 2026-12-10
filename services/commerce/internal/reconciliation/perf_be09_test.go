package reconciliation

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestReconcileCheck_PerfBE09_LargeSampleSQLBudget 验证大规模账户与订单核对走集合化/分批 SQL（O(1) 查询预算）并能精确检出尾批异常。
func TestReconcileCheck_PerfBE09_LargeSampleSQLBudget(t *testing.T) {
	db := setupReconcileTestDB(t)
	require.NoError(t, db.Migrator().AutoMigrate(&model.FulfillmentTask{}))
	var sqlCount atomic.Int32
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:reconcile_sql_budget", func(*gorm.DB) {
		sqlCount.Add(1)
	}))

	now := time.Now().UTC().Truncate(time.Second).Add(-2 * time.Minute)
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 1, DeptID: 10, Category: jwt.TokenTypeAccess})
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	writeCtx := database.WithSensitiveSQL(ctx)

	const totalSamples = 30
	for i := 1; i <= totalSamples; i++ {
		accID := int64(100 + i)
		buyerID := int64(200 + i)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Create(map[string]any{
			"id": accID, "owner_id": buyerID, "owner_dept_id": 10, "asset_type": "POINTS",
			"available": 70, "lock_version": 2, "state_revision": 2, "tenant_id": "shop",
			"create_user": 1, "create_dept": 10, "update_user": 1,
			"status": 1, "is_deleted": 0, "create_time": now, "update_time": now,
		}).Error)
		// 每个账户 2 条链式流水：0 -> 100 -> 70
		e1 := int64(10000 + i*2)
		e2 := int64(10000 + i*2 + 1)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_entry").Create([]map[string]any{
			{
				"id": e1, "account_id": accID, "account_revision": 1, "delta": 100,
				"before_value": 0, "after_value": 100, "source_type": "ADJUST", "source_id": int64(5000 + i),
				"reason": "入账", "tenant_id": "shop", "create_user": 1, "create_dept": 10,
				"create_time": now.Add(time.Duration(i) * time.Second),
			},
			{
				"id": e2, "account_id": accID, "account_revision": 2, "delta": -30,
				"before_value": 100, "after_value": 70, "source_type": "REDEMPTION", "source_id": int64(1000 + i),
				"reason": "下单", "tenant_id": "shop", "create_user": 1, "create_dept": 10,
				"create_time": now.Add(time.Duration(i)*time.Second + time.Millisecond),
			},
		}).Error)

		orderID := int64(1000 + i)
		orderItemID := int64(2000 + i)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(&model.Order{
			ID: snowflake.ID(orderID), OrderNo: fmt.Sprintf("ORD-%03d", i), BuyerID: snowflake.ID(buyerID), BuyerDeptID: 10,
			TotalPoints: 30, BalancePoints: 30, SettlementMethod: "POINTS", Unit: "POINT",
			CreditDetailJSON: "{}", CompletedTime: now, TenantID: "shop",
			CreateUser: snowflake.ID(buyerID), CreateDept: 10, UpdateUser: snowflake.ID(buyerID),
			Status: 1, IsDeleted: 0, CreateTime: now, UpdateTime: now,
		}).Error)
		deliveryType := "CARD"
		if i%3 == 0 {
			deliveryType = "SERVICE"
		}
		skuID := int64(300 + i)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order_item").Create(&model.OrderItem{
			ID: snowflake.ID(orderItemID), OrderID: snowflake.ID(orderID), ProductID: 200, SKUID: snowflake.ID(skuID),
			ProductName: "商品", SKUName: "规格", SKUCode: "SKU", SaleRevision: 1, PointsPrice: 30, TotalPoints: 30,
			Quantity: 1, DeliveryType: deliveryType, TenantID: "shop",
			CreateUser: snowflake.ID(buyerID), CreateDept: 10, CreateTime: now,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_settlement").Create(&model.Settlement{
			ID: snowflake.ID(3000 + i), OrderID: snowflake.ID(orderID),
			Method: "POINTS", Unit: "POINT", Amount: 30,
			AssetEntryID: func() *snowflake.ID { v := snowflake.ID(e2); return &v }(),
			TenantID:     "shop", CreateUser: snowflake.ID(buyerID), CreateDept: 10, CreateTime: now,
		}).Error)
		if deliveryType == "CARD" {
			cardID := int64(4000 + i)
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_card").Create(&model.Card{
				ID: snowflake.ID(cardID), SKUID: snowflake.ID(skuID), BatchID: 1, ContentHash: fmt.Sprintf("hash-%03d", i),
				KeyVersion: "k1", Ciphertext: []byte("c"), OrderItemID: func() *snowflake.ID { v := snowflake.ID(orderItemID); return &v }(),
				TenantID: "shop", CreateUser: 1, CreateDept: 10, UpdateUser: 1,
				Status: 2, IsDeleted: 0, CreateTime: now, UpdateTime: now,
			}).Error)
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_delivery").Create(&model.Delivery{
				ID: snowflake.ID(5000 + i), OrderItemID: snowflake.ID(orderItemID),
				UnitNo: 1, DeliveryType: "CARD", CardID: func() *snowflake.ID { v := snowflake.ID(cardID); return &v }(),
				TenantID: "shop", CreateUser: snowflake.ID(buyerID), CreateDept: 10, CreateTime: now,
			}).Error)
		} else {
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_fulfillment_task").Create(&model.FulfillmentTask{
				ID: snowflake.ID(6000 + i), OrderID: snowflake.ID(orderID), BuyerID: snowflake.ID(buyerID),
				ProviderCode: "vpn", VersionID: "v1", Quantity: 1, DisplayJSON: "{}", State: int32(fulfillment.Delivered),
				TenantID: "shop", CreateTime: now, UpdateTime: now,
			}).Error)
		}
	}

	svc := Service{DB: db, Tenant: "shop"}
	req := &v1.ReconcileRequest{
		FromTime: now.Add(-time.Hour).Format(time.RFC3339),
		ToTime:   now.Add(time.Minute).Format(time.RFC3339),
	}
	sqlCount.Store(0)
	res, err := svc.Check(ctx, req, true)
	require.NoError(t, err)
	require.Empty(t, res.Records)
	require.False(t, res.Truncated)
	// 若退化为 N+1，30 个账户 + 30 个订单至少会产生 150+ 次查询；集合化/分批执行应 <= 25 条。
	require.LessOrEqual(t, sqlCount.Load(), int32(25), "30 账户 + 30 订单对账 SQL 数应保持有界集合化查询")

	// 破坏第 28 号订单的卡密绑定，确认跨批场景依然精准检出。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_card").Where("id = ?", 4028).Update("order_item_id", 0).Error)
	resBroken, err := svc.Check(ctx, req, true)
	require.NoError(t, err)
	require.NotEmpty(t, resBroken.Records)
	require.Equal(t, "CARD_DELIVERY", resBroken.Records[0].Kind)
	require.Equal(t, "1028", resBroken.Records[0].SubjectId)
}
