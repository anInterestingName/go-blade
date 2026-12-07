package order

import (
	"context"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/stretchr/testify/require"
)

func TestOrderGetCardFormatSnapshotCompatibility(t *testing.T) {
	db := openOrderTestDB(t)
	now := time.Now().UTC()
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 81, Category: jwt.TokenTypeAccess})
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	writeCtx := database.WithSensitiveSQL(ctx)

	structuredJSON, err := catalog.MarshalCardFormatJSON(catalog.CardFormatSpec{
		Mode:      "structured",
		Delimiter: "----",
		Fields: []catalog.CardFormatFieldSpec{
			{Label: "账号", Required: true, Sensitive: false},
			{Label: "密码", Required: true, Sensitive: true},
		},
	})
	require.NoError(t, err)

	seedCardOrder := func(id int64, orderNo, formatJSON string, coverAttachID *int64) {
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(map[string]any{
			"id": id, "order_no": orderNo, "buyer_id": 8, "buyer_dept_id": 81, "total_points": 20,
			"settlement_method": "POINTS", "unit": "POINT", "completed_time": now, "tenant_id": "shop",
			"status": 1, "is_deleted": 0, "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order_item").Create(map[string]any{
			"id": id + 1000, "order_id": id, "product_id": 200, "sku_id": 300,
			"product_name": "测试卡密", "sku_name": "标准版", "sku_code": "SKU-1", "points_price": 20,
			"quantity": 1, "delivery_type": "CARD", "usage_button_text": "立即兑换",
			"redeem_url": "https://sku.example.com", "usage_guide": "步骤一", "exchange_notice": "须知一",
			"refundable": true, "card_format_json": formatJSON, "cover_attach_id": coverAttachID,
			"tenant_id": "shop", "create_time": now, "update_time": now,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_entry").Create(map[string]any{
			"id": id + 3000, "account_id": 9008, "account_revision": id - 100, "delta": -20,
			"before_value": 100, "after_value": 80, "source_type": "REDEMPTION", "source_id": id,
			"reason": "积分兑换", "tenant_id": "shop", "create_time": now,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_settlement").Create(map[string]any{
			"id": id + 4000, "order_id": id, "buyer_id": 8, "asset_entry_id": id + 3000,
			"settlement_method": "POINTS", "amount": 20, "tenant_id": "shop", "create_time": now,
		}).Error)
	}

	// 101: 存量历史订单（card_format_json 为空串、cover_attach_id 为 NULL），回退为 mode="plain" 与空封面
	seedCardOrder(101, "ORD-LEGACY-PLAIN", "", nil)
	// 102: 结构化卡密格式与封面快照订单
	snapCover := int64(7777)
	seedCardOrder(102, "ORD-STRUCTURED", structuredJSON, &snapCover)

	svc := Service{DB: db, Tenant: "shop"}

	legacyDetail, err := svc.Get(ctx, "101", true)
	require.NoError(t, err)
	require.NotNil(t, legacyDetail.GetItem().GetCardFormat())
	require.Equal(t, "plain", legacyDetail.GetItem().GetCardFormat().GetMode())
	require.Empty(t, legacyDetail.GetItem().GetCardFormat().GetDelimiter())
	require.Empty(t, legacyDetail.GetItem().GetCardFormat().GetFields())
	require.Empty(t, legacyDetail.GetItem().GetCoverUrl())
	require.Empty(t, legacyDetail.GetOrder().GetCoverUrl())

	structuredDetail, err := svc.Get(ctx, "102", false)
	require.NoError(t, err)
	cf := structuredDetail.GetItem().GetCardFormat()
	require.NotNil(t, cf)
	require.Equal(t, "structured", cf.GetMode())
	require.Equal(t, "----", cf.GetDelimiter())
	require.Len(t, cf.GetFields(), 2)
	require.Equal(t, "账号", cf.GetFields()[0].GetLabel())
	require.True(t, cf.GetFields()[0].GetRequired())
	require.False(t, cf.GetFields()[0].GetSensitive())
	require.Equal(t, "密码", cf.GetFields()[1].GetLabel())
	require.True(t, cf.GetFields()[1].GetSensitive())
	require.Equal(t, "/blade-commerce/shop/cover?id=7777", structuredDetail.GetItem().GetCoverUrl())
	require.Equal(t, "/blade-commerce/shop/cover?id=7777", structuredDetail.GetOrder().GetCoverUrl())

	listed, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20}, true)
	require.NoError(t, err)
	byNo := make(map[string]*v1.Order, len(listed.Records))
	for _, rec := range listed.Records {
		byNo[rec.OrderNo] = rec
	}
	require.Empty(t, byNo["ORD-LEGACY-PLAIN"].GetCoverUrl())
	require.Equal(t, "/blade-commerce/shop/cover?id=7777", byNo["ORD-STRUCTURED"].GetCoverUrl())
	_ = v1.OrderDetail{}
}
