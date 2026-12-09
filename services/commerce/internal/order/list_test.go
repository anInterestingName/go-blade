// Package order 验证订单列表的商品摘要组装与履约状态过滤边界。
package order

import (
	"context"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func openOrderTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	pool, _ := db.DB()
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	for _, plugin := range []gorm.Plugin{tenant.NewTenantPlugin(), database.NewAuditPlugin(), database.NewDataScopePlugin()} {
		require.NoError(t, db.Use(plugin))
	}
	for _, ddl := range []string{
		`CREATE TABLE blade_commerce_order (
			id INTEGER PRIMARY KEY, order_no TEXT NOT NULL, buyer_id INTEGER NOT NULL, buyer_dept_id INTEGER NOT NULL DEFAULT 0,
			total_points INTEGER NOT NULL, settlement_method TEXT NOT NULL,
			balance_points INTEGER NOT NULL DEFAULT 0, cash_points INTEGER NOT NULL DEFAULT 0,
			cash_amount_fen INTEGER NOT NULL DEFAULT 0, cash_method TEXT NOT NULL DEFAULT '',
			direct_purchase_id INTEGER,
			original_points INTEGER NOT NULL DEFAULT 0, credit_points INTEGER NOT NULL DEFAULT 0,
			credit_source_order_id INTEGER, credit_source_subscription_id INTEGER,
			credit_detail_json TEXT NOT NULL DEFAULT '', upgrade_credit_locked BOOLEAN NOT NULL DEFAULT 0,
			vpn_change_action TEXT NOT NULL DEFAULT '',
			unit TEXT NOT NULL, completed_time DATETIME NOT NULL,
			tenant_id TEXT NOT NULL, status INTEGER NOT NULL DEFAULT 1, is_deleted INTEGER NOT NULL DEFAULT 0,
			create_user INTEGER NOT NULL DEFAULT 0, create_dept INTEGER NOT NULL DEFAULT 0, create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0, update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_direct_purchase (
			id INTEGER PRIMARY KEY, recharge_id INTEGER NOT NULL, buyer_id INTEGER NOT NULL, buyer_dept_id INTEGER NOT NULL DEFAULT 0,
			product_id INTEGER NOT NULL, sku_id INTEGER NOT NULL, sale_revision INTEGER NOT NULL,
			delivery_type TEXT NOT NULL, product_name TEXT NOT NULL, sku_name TEXT NOT NULL,
			quantity INTEGER NOT NULL, unit_points INTEGER NOT NULL, total_points INTEGER NOT NULL,
			use_balance BOOLEAN NOT NULL DEFAULT 0, expected_balance_points INTEGER NOT NULL DEFAULT 0,
			cash_points INTEGER NOT NULL, cash_amount_fen INTEGER NOT NULL, cash_method TEXT NOT NULL,
			vpn_confirmation TEXT NOT NULL DEFAULT '',
			original_points INTEGER NOT NULL DEFAULT 0, credit_points INTEGER NOT NULL DEFAULT 0,
			credit_source_order_id INTEGER, credit_source_subscription_id INTEGER,
			credit_detail_json TEXT NOT NULL DEFAULT '', quote_expires_at DATETIME,
			vpn_change_action TEXT NOT NULL DEFAULT '',
			intent_state TEXT NOT NULL DEFAULT 'UNPAID',
			order_id INTEGER, fallback_reason TEXT NOT NULL DEFAULT '', fulfill_attempts INTEGER NOT NULL DEFAULT 0,
			fulfilled_at DATETIME, tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0, create_dept INTEGER NOT NULL DEFAULT 0, create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0, update_time DATETIME NOT NULL,
			status INTEGER NOT NULL DEFAULT 1, is_deleted INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE TABLE blade_commerce_order_item (
			id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL, product_id INTEGER NOT NULL, sku_id INTEGER NOT NULL,
			product_name TEXT NOT NULL, sku_name TEXT NOT NULL, sku_code TEXT NOT NULL, points_price INTEGER NOT NULL,
			quantity INTEGER NOT NULL, total_points INTEGER NOT NULL DEFAULT 0, sale_revision INTEGER NOT NULL DEFAULT 1,
			delivery_type TEXT NOT NULL, product_asset_id INTEGER, asset_display_name TEXT,
			usage_button_text TEXT NOT NULL DEFAULT '', redeem_url TEXT NOT NULL DEFAULT '', usage_guide TEXT NOT NULL DEFAULT '',
			exchange_notice TEXT NOT NULL DEFAULT '', refundable BOOLEAN NOT NULL DEFAULT 0,
			card_format_json TEXT NOT NULL DEFAULT '', cover_attach_id INTEGER,
			tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0, create_dept INTEGER NOT NULL DEFAULT 0, create_time DATETIME NOT NULL,
			update_user INTEGER NOT NULL DEFAULT 0, update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_fulfillment_task (
			id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL, buyer_id INTEGER NOT NULL, provider_code TEXT NOT NULL,
			version_id TEXT NOT NULL, quantity INTEGER NOT NULL, display_json TEXT NOT NULL, state INTEGER NOT NULL DEFAULT 0,
			resource_id TEXT NOT NULL DEFAULT '', failure_code TEXT NOT NULL DEFAULT '', next_attempt DATETIME,
			lease_token INTEGER NOT NULL DEFAULT 0, tenant_id TEXT NOT NULL,
			create_time DATETIME NOT NULL, update_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_settlement (
			id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL, buyer_id INTEGER NOT NULL, asset_entry_id INTEGER,
			settlement_method TEXT NOT NULL, amount INTEGER NOT NULL, tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0, create_dept INTEGER NOT NULL DEFAULT 0, create_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_asset_entry (
			id INTEGER PRIMARY KEY, account_id INTEGER NOT NULL, account_revision INTEGER NOT NULL,
			delta INTEGER NOT NULL, before_value INTEGER NOT NULL, after_value INTEGER NOT NULL,
			source_type TEXT NOT NULL, source_id INTEGER NOT NULL, reason TEXT NOT NULL,
			reversal_of_id INTEGER, tenant_id TEXT NOT NULL,
			create_user INTEGER NOT NULL DEFAULT 0, create_dept INTEGER NOT NULL DEFAULT 0, create_time DATETIME NOT NULL
		)`,
		`CREATE TABLE blade_commerce_delivery (
			id INTEGER PRIMARY KEY, order_item_id INTEGER NOT NULL, unit_no INTEGER NOT NULL,
			delivery_type TEXT NOT NULL, card_id INTEGER, entitlement_id INTEGER, buyer_used_time DATETIME,
			first_viewed_at DATETIME,
			tenant_id TEXT NOT NULL, create_user INTEGER NOT NULL DEFAULT 0, create_dept INTEGER NOT NULL DEFAULT 0, create_time DATETIME NOT NULL
		)`,
	} {
		require.NoError(t, db.Exec(ddl).Error)
	}
	return db
}

// TestOrderListSummaryAndFulfillmentStatusFilter 验证订单列表批量商品摘要与五类履约状态过滤及非法状态拒绝。
func TestOrderListSummaryAndFulfillmentStatusFilter(t *testing.T) {
	db := openOrderTestDB(t)
	now := time.Now().UTC()
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 81, Category: jwt.TokenTypeAccess})
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	writeCtx := database.WithSensitiveSQL(ctx)

	type seedCase struct {
		id           int64
		orderNo      string
		productName  string
		skuName      string
		qty          int32
		deliveryType string
		hasTask      bool
		taskState    int32
		offsetSec    int
	}
	cases := []seedCase{
		{id: 101, orderNo: "ORD-CARD-DELIVERED", productName: "测试卡密", skuName: "月卡", qty: 2, deliveryType: "CARD", hasTask: false, offsetSec: 1},
		{id: 102, orderNo: "ORD-SVC-PENDING", productName: "测试套餐", skuName: "30天/150GiB", qty: 1, deliveryType: "SERVICE", hasTask: true, taskState: 0, offsetSec: 2},
		{id: 103, orderNo: "ORD-SVC-PROC", productName: "专线套餐", skuName: "季度版", qty: 1, deliveryType: "SERVICE", hasTask: true, taskState: int32(fulfillment.Processing), offsetSec: 3},
		{id: 104, orderNo: "ORD-SVC-DELIVERED", productName: "年费套餐", skuName: "365天", qty: 1, deliveryType: "SERVICE", hasTask: true, taskState: int32(fulfillment.Delivered), offsetSec: 4},
		{id: 105, orderNo: "ORD-SVC-UNCERTAIN", productName: "海外节点", skuName: "标准", qty: 1, deliveryType: "SERVICE", hasTask: true, taskState: int32(fulfillment.Uncertain), offsetSec: 5},
		{id: 106, orderNo: "ORD-SVC-FAILED", productName: "测试失败", skuName: "7天", qty: 1, deliveryType: "SERVICE", hasTask: true, taskState: int32(fulfillment.NotDelivered), offsetSec: 6},
	}

	for _, c := range cases {
		ts := now.Add(time.Duration(c.offsetSec) * time.Second)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(map[string]any{
			"id": c.id, "order_no": c.orderNo, "buyer_id": 8, "buyer_dept_id": 81, "total_points": 20,
			"settlement_method": "POINTS", "unit": "POINT", "completed_time": ts, "tenant_id": "shop",
			"status": 1, "is_deleted": 0, "create_time": ts, "update_time": ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order_item").Create(map[string]any{
			"id": c.id + 1000, "order_id": c.id, "product_id": 200, "sku_id": 300,
			"product_name": c.productName, "sku_name": c.skuName, "sku_code": "SKU", "points_price": 10,
			"quantity": c.qty, "delivery_type": c.deliveryType, "tenant_id": "shop",
			"create_time": ts, "update_time": ts,
		}).Error)
		if c.hasTask {
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_fulfillment_task").Create(map[string]any{
				"id": c.id + 2000, "order_id": c.id, "buyer_id": 8, "provider_code": "vpn", "version_id": "v1",
				"quantity": c.qty, "display_json": "{}", "state": c.taskState, "tenant_id": "shop",
				"create_time": ts, "update_time": ts,
			}).Error)
		}
	}
	// 其他租户同状态下数据不应串入
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(map[string]any{
		"id": 999, "order_no": "OTHER-TENANT", "buyer_id": 8, "buyer_dept_id": 81, "total_points": 20,
		"settlement_method": "POINTS", "unit": "POINT", "completed_time": now, "tenant_id": "other",
		"status": 1, "is_deleted": 0, "create_time": now, "update_time": now,
	}).Error)

	svc := Service{DB: db, Tenant: "shop"}

	// 全量查询包含商品摘要字段
	all, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20}, true)
	require.NoError(t, err)
	require.EqualValues(t, 6, all.Total)
	byNo := make(map[string]*v1.Order, len(all.Records))
	for _, rec := range all.Records {
		byNo[rec.OrderNo] = rec
	}
	require.Equal(t, "测试卡密", byNo["ORD-CARD-DELIVERED"].ProductName)
	require.Equal(t, "200", byNo["ORD-CARD-DELIVERED"].ProductId)
	require.Equal(t, "300", byNo["ORD-CARD-DELIVERED"].SkuId)
	require.Equal(t, int32(2), byNo["ORD-CARD-DELIVERED"].Quantity)
	require.Equal(t, "CARD", byNo["ORD-CARD-DELIVERED"].DeliveryType)
	require.Equal(t, "测试套餐", byNo["ORD-SVC-PENDING"].ProductName)
	require.Equal(t, "200", byNo["ORD-SVC-PENDING"].ProductId)
	require.Equal(t, "300", byNo["ORD-SVC-PENDING"].SkuId)
	require.Equal(t, "30天/150GiB", byNo["ORD-SVC-PENDING"].SkuName)

	// 按 5 种状态分别过滤
	wantByStatus := map[string][]string{
		"DELIVERED":        {"ORD-SVC-DELIVERED", "ORD-CARD-DELIVERED"},
		"DISPATCH_PENDING": {"ORD-SVC-PENDING"},
		"PROCESSING":       {"ORD-SVC-PROC"},
		"UNCERTAIN":        {"ORD-SVC-UNCERTAIN"},
		"NOT_DELIVERED":    {"ORD-SVC-FAILED"},
	}
	for statusName, wantNos := range wantByStatus {
		res, listErr := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, FulfillmentStatus: statusName}, true)
		require.NoError(t, listErr, statusName)
		require.EqualValues(t, len(wantNos), res.Total, statusName)
		gotNos := make([]string, 0, len(res.Records))
		for _, r := range res.Records {
			gotNos = append(gotNos, r.OrderNo)
			require.Equal(t, statusName, r.FulfillmentStatus)
			require.NotEmpty(t, r.ProductName)
			require.Equal(t, "200", r.ProductId)
			require.Equal(t, "300", r.SkuId)
		}
		require.Equal(t, wantNos, gotNos, statusName)
	}

	// IN_PROGRESS 聚合过滤：匹配 DISPATCH_PENDING + PROCESSING + UNCERTAIN（不含 DELIVERED / NOT_DELIVERED / 无履约任务）
	inProgressRes, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, FulfillmentStatus: "IN_PROGRESS"}, true)
	require.NoError(t, err)
	require.EqualValues(t, 3, inProgressRes.Total)
	inProgressNos := make([]string, 0, len(inProgressRes.Records))
	for _, r := range inProgressRes.Records {
		inProgressNos = append(inProgressNos, r.OrderNo)
		require.Equal(t, "200", r.ProductId)
		require.Equal(t, "300", r.SkuId)
	}
	require.Equal(t, []string{"ORD-SVC-UNCERTAIN", "ORD-SVC-PROC", "ORD-SVC-PENDING"}, inProgressNos)
	require.NotNil(t, inProgressRes.StatusCounts)
	require.EqualValues(t, 6, inProgressRes.StatusCounts.All)

	// 非法状态与买家传 buyer_keyword 均应拒绝
	_, err = svc.List(ctx, &v1.OrderListRequest{FulfillmentStatus: "UNKNOWN_STATUS"}, true)
	require.Error(t, err)
	_, err = svc.List(ctx, &v1.OrderListRequest{BuyerKeyword: "alice"}, true)
	require.Error(t, err)
	_ = snowflake.ID(0)
}

type mockOrderDirectory struct {
	users []*systemv1.ReferencedUserLabel
	err   error
	calls [][]string
}

func (m *mockOrderDirectory) ResolveReferencedUserLabels(_ context.Context, req *systemv1.ResolveReferencedUserLabelsRequest, _ ...grpc.CallOption) (*systemv1.ResolveReferencedUserLabelsResponse, error) {
	m.calls = append(m.calls, req.UserIds)
	if m.err != nil {
		return nil, m.err
	}
	var out []*systemv1.ReferencedUserLabel
	for _, u := range m.users {
		if len(req.UserIds) > 0 {
			matched := false
			for _, id := range req.UserIds {
				if u.Id == id {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		if req.Keyword != "" && u.Name != req.Keyword && u.Account != req.Keyword {
			continue
		}
		out = append(out, u)
	}
	return &systemv1.ResolveReferencedUserLabelsResponse{Users: out}, nil
}

// TestOrderListStatusCountsDirectoryAndAdminDetails 验证状态计数聚合、管理端故障码与买家摘要补齐及详情账户ID。
func TestOrderListStatusCountsDirectoryAndAdminDetails(t *testing.T) {
	db := openOrderTestDB(t)
	now := time.Now().UTC()
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 81, Category: jwt.TokenTypeAccess})
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	writeCtx := database.WithSensitiveSQL(ctx)

	seedOrder := func(id, buyerID int64, orderNo string, hasTask bool, taskState int32, failureCode string, sec int) {
		ts := now.Add(time.Duration(sec) * time.Second)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(map[string]any{
			"id": id, "order_no": orderNo, "buyer_id": buyerID, "buyer_dept_id": 81, "total_points": 20,
			"settlement_method": "POINTS", "unit": "POINT", "completed_time": ts, "tenant_id": "shop",
			"status": 1, "is_deleted": 0, "create_time": ts, "update_time": ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order_item").Create(map[string]any{
			"id": id + 1000, "order_id": id, "product_id": 200, "sku_id": 300,
			"product_name": "测试套餐", "sku_name": "标准", "sku_code": "SKU-1", "points_price": 20,
			"quantity": 1, "delivery_type": "SERVICE", "tenant_id": "shop",
			"create_time": ts, "update_time": ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_entry").Create(map[string]any{
			"id": id + 3000, "account_id": buyerID + 9000, "account_revision": 1, "delta": -20,
			"before_value": 100, "after_value": 80, "source_type": "REDEMPTION", "source_id": id,
			"reason": "积分兑换", "tenant_id": "shop", "create_time": ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_settlement").Create(map[string]any{
			"id": id + 4000, "order_id": id, "buyer_id": buyerID, "asset_entry_id": id + 3000,
			"settlement_method": "POINTS", "amount": 20, "tenant_id": "shop", "create_time": ts,
		}).Error)
		if hasTask {
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_fulfillment_task").Create(map[string]any{
				"id": id + 2000, "order_id": id, "buyer_id": buyerID, "provider_code": "vpn", "version_id": "v1",
				"quantity": 1, "display_json": `{"version_id":"v1","title":"测试套餐","display_items":[],"max_quantity":1}`,
				"state": taskState, "failure_code": failureCode, "tenant_id": "shop",
				"create_time": ts, "update_time": ts,
			}).Error)
		}
	}

	seedOrder(101, 8, "ORD-1", true, int32(fulfillment.Delivered), "", 1)
	seedOrder(102, 8, "ORD-2", true, int32(fulfillment.NotDelivered), "PANEL_QUOTA_EXCEEDED", 2)
	seedOrder(103, 9, "ORD-3", true, int32(fulfillment.Processing), "", 3)

	dir := &mockOrderDirectory{
		users: []*systemv1.ReferencedUserLabel{
			{Id: "8", Account: "linxm", Name: "林晓明"},
			{Id: "9", Account: "chensy", Name: "陈思远"},
		},
	}
	svc := Service{DB: db, Tenant: "shop", Directory: BuyerDirectory{Client: dir}}

	all, err := svc.List(ctx, &v1.OrderListRequest{}, false)
	require.NoError(t, err)
	require.Len(t, all.Records, 3)
	require.Equal(t, [][]string{{"9", "8"}}, dir.calls)
	require.Equal(t, "林晓明", all.Records[1].Translations["buyer_id"].Items[0].Label)
	self := database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeSelf, UserID: 8})
	options, err := svc.BuyerOptions(self, "陈思远")
	require.NoError(t, err)
	require.Empty(t, options.Records)
	require.Equal(t, []string{"8"}, dir.calls[len(dir.calls)-1])
	options, err = svc.BuyerOptions(self, "linxm")
	require.NoError(t, err)
	require.Len(t, options.Records, 1)
	require.Equal(t, "8", options.Records[0].Value)
	options, err = svc.BuyerOptions(self, "9")
	require.NoError(t, err)
	require.Empty(t, options.Records)

	// 管理端带状态过滤时，status_counts 仍返回完整状态分布且补齐 failure_code 和买家摘要
	res, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, FulfillmentStatus: "NOT_DELIVERED"}, false)
	require.NoError(t, err)
	require.EqualValues(t, 1, res.Total)
	require.NotNil(t, res.StatusCounts)
	require.EqualValues(t, 3, res.StatusCounts.All)
	require.EqualValues(t, 1, res.StatusCounts.Delivered)
	require.EqualValues(t, 1, res.StatusCounts.Processing)
	require.EqualValues(t, 1, res.StatusCounts.NotDelivered)
	require.Equal(t, "PANEL_QUOTA_EXCEEDED", res.Records[0].FailureCode)
	require.Equal(t, "linxm", res.Records[0].BuyerAccount)
	require.Equal(t, "林晓明", res.Records[0].BuyerName)

	// 买家端不返回 failure_code / buyer_account / buyer_name
	buyerRes, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, FulfillmentStatus: "NOT_DELIVERED"}, true)
	require.NoError(t, err)
	require.Empty(t, buyerRes.Records[0].FailureCode)
	require.Empty(t, buyerRes.Records[0].BuyerAccount)
	require.Empty(t, buyerRes.Records[0].BuyerName)

	// 管理端按 buyer_keyword 过滤
	kwRes, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, BuyerKeyword: "陈思远"}, false)
	require.NoError(t, err)
	require.EqualValues(t, 1, kwRes.Total)
	require.Equal(t, "ORD-3", kwRes.Records[0].OrderNo)
	require.Equal(t, "陈思远", kwRes.Records[0].BuyerName)

	// 详情页：管理端返回 account_id 和买家摘要，买家端不返回
	adminDetail, err := svc.Get(ctx, "102", false)
	require.NoError(t, err)
	require.Equal(t, "9008", adminDetail.AccountId)
	require.Equal(t, "200", adminDetail.Order.ProductId)
	require.Equal(t, "300", adminDetail.Order.SkuId)
	require.Equal(t, "林晓明", adminDetail.Order.BuyerName)
	require.Equal(t, "PANEL_QUOTA_EXCEEDED", adminDetail.Order.FailureCode)

	buyerDetail, err := svc.Get(ctx, "102", true)
	require.NoError(t, err)
	require.Empty(t, buyerDetail.AccountId)
	require.Equal(t, "200", buyerDetail.Order.ProductId)
	require.Equal(t, "300", buyerDetail.Order.SkuId)
	require.Empty(t, buyerDetail.Order.BuyerName)
	require.Empty(t, buyerDetail.Order.FailureCode)

	// 目录不可用时，普通列表与详情优雅降级
	dir.err = status.Error(codes.Unavailable, "down")
	degraded, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20}, false)
	require.NoError(t, err)
	require.EqualValues(t, 3, degraded.Total)
	require.Empty(t, degraded.Records[0].BuyerName)
	require.Empty(t, degraded.Records[0].Translations)
	degradedDetail, err := svc.Get(ctx, "102", false)
	require.NoError(t, err)
	require.Empty(t, degradedDetail.Order.Translations)

	// 纯数字 buyer_keyword 同时匹配精确 buyer_id 与账号/昵称前缀，并在目录不可用时降级为精确 ID
	degradedNumericList, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, BuyerKeyword: "8"}, false)
	require.NoError(t, err)
	require.EqualValues(t, 2, degradedNumericList.Total)

	dir.err = nil
	dir.users = []*systemv1.ReferencedUserLabel{
		{Id: "8", Account: "linxm", Name: "林晓明"},
		{Id: "9", Account: "8", Name: "陈思远"},
	}
	numericList, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, BuyerKeyword: "8"}, false)
	require.NoError(t, err)
	require.EqualValues(t, 3, numericList.Total)
	require.Equal(t, "陈思远", numericList.Records[0].BuyerName)
	require.Equal(t, "林晓明", numericList.Records[1].BuyerName)

	numericOptions, err := svc.BuyerOptions(ctx, "8")
	require.NoError(t, err)
	require.Len(t, numericOptions.Records, 2)
	require.Equal(t, []string{"8", "9"}, []string{numericOptions.Records[0].Value, numericOptions.Records[1].Value})
}

func TestOrderSettlementMethodFilterAndPaymentBreakdown(t *testing.T) {
	db := openOrderTestDB(t)
	now := time.Now().UTC()
	ctx := jwt.WithClaims(tenant.WithTenant(context.Background(), "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 81, Category: jwt.TokenTypeAccess})
	ctx = database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})
	writeCtx := database.WithSensitiveSQL(ctx)

	seed := func(id int64, orderNo, method string, total, bal, cash int64, cashMethod string, dpID, recID int64, sec int) {
		ts := now.Add(time.Duration(sec) * time.Second)
		row := map[string]any{
			"id": id, "order_no": orderNo, "buyer_id": 8, "buyer_dept_id": 81,
			"total_points": total, "settlement_method": method,
			"balance_points": bal, "cash_points": cash, "cash_amount_fen": cash, "cash_method": cashMethod,
			"unit": "POINT", "completed_time": ts, "tenant_id": "shop",
			"status": 1, "is_deleted": 0, "create_time": ts, "update_time": ts,
		}
		if dpID > 0 {
			row["direct_purchase_id"] = dpID
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_direct_purchase").Create(&model.DirectPurchase{
				ID: snowflake.ID(dpID), RechargeID: snowflake.ID(recID), BuyerID: 8, BuyerDeptID: 81,
				ProductID: 200, SKUID: 300, SaleRevision: 1, DeliveryType: model.DeliveryCard,
				ProductName: "测试卡密", SKUName: "月卡", Quantity: 1, UnitPoints: total, TotalPoints: total,
				UseBalance: bal > 0, ExpectedBalancePoints: bal, CashPoints: cash, CashAmountFen: cash,
				CashMethod: cashMethod, IntentState: model.DirectPurchaseStateCompleted,
				OrderID:  func() *snowflake.ID { v := snowflake.ID(id); return &v }(),
				TenantID: "shop", CreateUser: 8, CreateDept: 81, CreateTime: ts, UpdateUser: 8, UpdateTime: ts, Status: 1,
			}).Error)
		}
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order").Create(row).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_order_item").Create(map[string]any{
			"id": id + 1000, "order_id": id, "product_id": 200, "sku_id": 300,
			"product_name": "测试卡密", "sku_name": "月卡", "sku_code": "SKU-1", "points_price": total,
			"quantity": 1, "total_points": total, "delivery_type": "CARD", "tenant_id": "shop",
			"create_time": ts, "update_time": ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_entry").Create(map[string]any{
			"id": id + 3000, "account_id": 9008, "account_revision": sec, "delta": -total,
			"before_value": 1000, "after_value": 1000 - total, "source_type": "REDEMPTION", "source_id": id,
			"reason": "购买", "tenant_id": "shop", "create_time": ts,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_settlement").Create(map[string]any{
			"id": id + 4000, "order_id": id, "buyer_id": 8, "asset_entry_id": id + 3000,
			"settlement_method": "POINTS", "amount": total, "tenant_id": "shop", "create_time": ts,
		}).Error)
	}

	seed(201, "ORD-LEGACY-POINTS", "POINTS", 500, 0, 0, "", 0, 0, 1) // 测试未显式填 balance_points 的存量兼容回填
	seed(202, "ORD-BALANCE", "BALANCE", 400, 400, 0, "", 0, 0, 2)
	seed(203, "ORD-DIRECT", "DIRECT_PAY", 600, 0, 600, "WECHAT", 7001, 8001, 3)
	seed(204, "ORD-MIXED", "MIXED", 900, 250, 650, "ALIPAY", 7002, 8002, 4)

	svc := Service{DB: db, Tenant: "shop"}

	// 全量查询核对资金构成与直付关联字段
	all, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20}, false)
	require.NoError(t, err)
	require.EqualValues(t, 4, all.Total)
	byNo := make(map[string]*v1.Order, len(all.Records))
	for _, rec := range all.Records {
		byNo[rec.OrderNo] = rec
	}
	require.Equal(t, "500", byNo["ORD-LEGACY-POINTS"].BalancePoints)
	require.Equal(t, "0", byNo["ORD-LEGACY-POINTS"].CashPoints)
	require.Empty(t, byNo["ORD-LEGACY-POINTS"].DirectPurchaseId)
	require.Empty(t, byNo["ORD-LEGACY-POINTS"].RechargeId)

	require.Equal(t, "400", byNo["ORD-BALANCE"].BalancePoints)
	require.Equal(t, "0", byNo["ORD-DIRECT"].BalancePoints)
	require.Equal(t, "600", byNo["ORD-DIRECT"].CashPoints)
	require.Equal(t, "600", byNo["ORD-DIRECT"].CashAmountFen)
	require.Equal(t, "WECHAT", byNo["ORD-DIRECT"].CashMethod)
	require.Equal(t, "7001", byNo["ORD-DIRECT"].DirectPurchaseId)
	require.Equal(t, "8001", byNo["ORD-DIRECT"].RechargeId)

	require.Equal(t, "250", byNo["ORD-MIXED"].BalancePoints)
	require.Equal(t, "650", byNo["ORD-MIXED"].CashPoints)
	require.Equal(t, "650", byNo["ORD-MIXED"].CashAmountFen)
	require.Equal(t, "ALIPAY", byNo["ORD-MIXED"].CashMethod)
	require.Equal(t, "7002", byNo["ORD-MIXED"].DirectPurchaseId)
	require.Equal(t, "8002", byNo["ORD-MIXED"].RechargeId)

	// BALANCE 过滤兼容 POINTS 与 BALANCE
	balList, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, SettlementMethod: "BALANCE"}, true)
	require.NoError(t, err)
	require.EqualValues(t, 2, balList.Total)
	require.Equal(t, []string{"ORD-BALANCE", "ORD-LEGACY-POINTS"}, []string{balList.Records[0].OrderNo, balList.Records[1].OrderNo})

	// DIRECT_PAY 与 MIXED 精确过滤
	dpList, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, SettlementMethod: "DIRECT_PAY"}, true)
	require.NoError(t, err)
	require.EqualValues(t, 1, dpList.Total)
	require.Equal(t, "ORD-DIRECT", dpList.Records[0].OrderNo)

	mixedList, err := svc.List(ctx, &v1.OrderListRequest{Current: 1, Size: 20, SettlementMethod: "MIXED"}, true)
	require.NoError(t, err)
	require.EqualValues(t, 1, mixedList.Total)
	require.Equal(t, "ORD-MIXED", mixedList.Records[0].OrderNo)

	// 详情（管理端与本人）均填充资金构成与直付/收款单关联
	for _, isBuyer := range []bool{false, true} {
		detail, detailErr := svc.Get(ctx, "204", isBuyer)
		require.NoError(t, detailErr)
		require.Equal(t, "250", detail.Order.BalancePoints)
		require.Equal(t, "650", detail.Order.CashPoints)
		require.Equal(t, "650", detail.Order.CashAmountFen)
		require.Equal(t, "ALIPAY", detail.Order.CashMethod)
		require.Equal(t, "7002", detail.Order.DirectPurchaseId)
		require.Equal(t, "8002", detail.Order.RechargeId)
	}

	// 非法 settlement_method 返回 400
	for _, bad := range []string{"POINTS", "CASH", "WECHAT"} {
		_, badErr := svc.List(ctx, &v1.OrderListRequest{SettlementMethod: bad}, true)
		require.Error(t, badErr)
		var ce *xerr.CodeError
		require.ErrorAs(t, badErr, &ce)
		require.Equal(t, xerr.RequestParamError, ce.Code)
	}
	_ = domain.Now
}
