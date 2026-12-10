package order

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/inventory"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestOrderListAndDelivery_PerfBE09_SQLBudget 验证订单列表消除相关子查询以及 Delivery 批量 IN 卡密查询。
func TestOrderListAndDelivery_PerfBE09_SQLBudget(t *testing.T) {
	db := openOrderTestDB(t)
	var mu sync.Mutex
	var sqlLogs []string
	var sqlCount atomic.Int32
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:order_sql_budget", func(tx *gorm.DB) {
		sqlCount.Add(1)
		if tx.Statement != nil {
			mu.Lock()
			sqlLogs = append(sqlLogs, tx.Statement.SQL.String())
			mu.Unlock()
		}
	}))

	now := time.Now().UTC().Truncate(time.Second)
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 81, Category: jwt.TokenTypeAccess})
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	writeCtx := database.WithSensitiveSQL(ctx)

	// 1. 写入 25 个订单（订单 501 为卡密订单，其余为服务履约订单）。
	for i := 1; i <= 25; i++ {
		id := int64(500 + i)
		ts := now.Add(time.Duration(i) * time.Second)
		deliveryType := "SERVICE"
		qty := int32(1)
		if i == 1 {
			deliveryType = "CARD"
			qty = 20
		}
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(map[string]any{
			"id": id, "order_no": fmt.Sprintf("ORD-PERF-%03d", i), "buyer_id": 8, "buyer_dept_id": 81,
			"total_points": 50, "settlement_method": "POINTS", "unit": "POINT",
			"completed_time": ts, "tenant_id": "shop", "status": 1, "is_deleted": 0,
			"create_time": ts, "update_time": ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order_item").Create(map[string]any{
			"id": 1500 + i, "order_id": id, "product_id": 200, "sku_id": 300,
			"product_name": "套餐", "sku_name": "月卡", "sku_code": "SKU-P", "points_price": 50,
			"quantity": qty, "delivery_type": deliveryType, "tenant_id": "shop",
			"create_time": ts, "update_time": ts,
		}).Error)
		if i > 1 {
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_fulfillment_task").Create(map[string]any{
				"id": 2500 + i, "order_id": id, "buyer_id": 8, "provider_code": "vpn", "version_id": "v1",
				"quantity": 1, "display_json": "{}", "state": int32(fulfillment.Delivered),
				"tenant_id": "shop", "create_time": ts, "update_time": ts,
			}).Error)
		}
	}

	// 2. 创建卡密表与交付表，并为订单 501 写入 20 张已加密卡密交付记录。
	for _, entity := range []any{&model.Card{}, &model.Delivery{}} {
		stmt := &gorm.Statement{DB: db}
		require.NoError(t, stmt.Parse(entity))
		cols := make([]string, 0, len(stmt.Schema.Fields))
		for _, f := range stmt.Schema.Fields {
			decl := f.DBName + " " + strings.ReplaceAll(db.Dialector.DataTypeOf(f), "datetime(3)", "datetime")
			if f.PrimaryKey {
				decl += " PRIMARY KEY"
			}
			if f.NotNull {
				decl += " NOT NULL"
			}
			cols = append(cols, decl)
		}
		require.NoError(t, db.Exec("CREATE TABLE IF NOT EXISTS "+stmt.Schema.Table+" ("+strings.Join(cols, ",")+")").Error)
	}

	keyB64 := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	hashKeyB64 := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	keys, err := inventory.NewKeyring("k1", map[string]string{"k1": keyB64}, hashKeyB64)
	require.NoError(t, err)

	for i := 1; i <= 20; i++ {
		cardID := int64(8000 + i)
		enc, encErr := keys.Encrypt("shop", 200, 300, fmt.Sprintf("CARD-%03d", i))
		require.NoError(t, encErr)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_card").Create(map[string]any{
			"id": cardID, "sku_id": 300, "batch_id": 1, "content_hash": enc.ContentHash,
			"key_version": enc.KeyVersion, "ciphertext": enc.Ciphertext,
			"order_item_id": 1501, "tenant_id": "shop", "status": 2, "is_deleted": 0,
			"create_user": 1, "create_dept": 10, "update_user": 1,
			"create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_delivery").Create(&model.Delivery{
			ID:           snowflake.ID(9000 + i),
			OrderItemID:  1501,
			UnitNo:       int32(i),
			DeliveryType: "CARD",
			CardID:       func() *snowflake.ID { v := snowflake.ID(cardID); return &v }(),
			TenantID:     "shop",
			CreateUser:   8,
			CreateDept:   81,
			CreateTime:   now,
		}).Error)
	}

	svc := Service{DB: db, Tenant: "shop", Inventory: inventory.Service{DB: db, Tenant: "shop", Keys: keys}}

	sqlCount.Store(0)
	mu.Lock()
	sqlLogs = nil
	mu.Unlock()
	listRes, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20}, false)
	require.NoError(t, err)
	require.EqualValues(t, 25, listRes.Total)
	require.Len(t, listRes.Records, 20)
	require.LessOrEqual(t, sqlCount.Load(), int32(10), "ListOrders 查询次数应严格受控")
	mu.Lock()
	joinedSQL := strings.Join(sqlLogs, "\n")
	mu.Unlock()
	require.NotContains(t, joinedSQL, "EXISTS (SELECT 1 FROM blade_commerce_fulfillment_task", "ListOrders 不得包含相关 EXISTS 子查询")

	// 验证 Delivery 对 20 张卡密执行单次批量 IN 查询（而非 20 次 N+1 查询）。
	sqlCount.Store(0)
	delRes, err := svc.Delivery(ctx, "501")
	require.NoError(t, err)
	require.Len(t, delRes.Records, 20)
	require.Equal(t, "CARD-001", delRes.Records[0].CardContent)
	require.LessOrEqual(t, sqlCount.Load(), int32(8), "Delivery 20 张卡密应合并为批量 IN 查询而非 N+1")
}
