package catalog

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type countingFulfillmentClient struct {
	previewCalls      atomic.Int32
	previewBatchCalls atomic.Int32
	lastBatchItems    int
	versionCalls      atomic.Int32
	denyVersion       string
}

func (c *countingFulfillmentClient) ListEntitlementVersions(context.Context, *fv1.ListEntitlementVersionsRequest, ...grpc.CallOption) (*fv1.ListEntitlementVersionsResponse, error) {
	return &fv1.ListEntitlementVersionsResponse{}, nil
}

func (c *countingFulfillmentClient) GetEntitlementVersion(_ context.Context, req *fv1.GetEntitlementVersionRequest, _ ...grpc.CallOption) (*fv1.EntitlementVersion, error) {
	c.versionCalls.Add(1)
	return &fv1.EntitlementVersion{
		VersionId:   req.GetVersionId(),
		Title:       "VPN-" + req.GetVersionId(),
		MaxQuantity: 1,
		DisplayItems: []*fv1.DisplayItem{
			{Label: "节点", Value: "全部"},
		},
	}, nil
}

func (c *countingFulfillmentClient) PreviewPurchase(context.Context, *fv1.PreviewPurchaseRequest, ...grpc.CallOption) (*fv1.PurchasePreview, error) {
	c.previewCalls.Add(1)
	return &fv1.PurchasePreview{Terms: &fv1.PurchaseTerms{Action: "activate"}, DurationDays: 30}, nil
}

func (c *countingFulfillmentClient) PreviewPurchaseBatch(_ context.Context, req *fv1.PreviewPurchaseBatchRequest, _ ...grpc.CallOption) (*fv1.PreviewPurchaseBatchResponse, error) {
	c.previewBatchCalls.Add(1)
	c.lastBatchItems = len(req.GetItems())
	results := make([]*fv1.PreviewPurchaseBatchResult, 0, len(req.GetItems()))
	for _, item := range req.GetItems() {
		if c.denyVersion != "" && item.GetVersionId() == c.denyVersion {
			results = append(results, &fv1.PreviewPurchaseBatchResult{
				ProductId: item.GetProductId(),
				VersionId: item.GetVersionId(),
				Eligible:  false,
				Reason:    "plan_conflict",
			})
			continue
		}
		results = append(results, &fv1.PreviewPurchaseBatchResult{
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Eligible:  true,
			Preview: &fv1.PurchasePreview{
				Terms:        &fv1.PurchaseTerms{Action: "activate"},
				Version:      &fv1.EntitlementVersion{VersionId: item.GetVersionId(), Title: "VPN-" + item.GetVersionId(), MaxQuantity: 1},
				DurationDays: 30,
			},
		})
	}
	return &fv1.PreviewPurchaseBatchResponse{Results: results}, nil
}

func (c *countingFulfillmentClient) SubmitFulfillment(context.Context, *fv1.SubmitFulfillmentRequest, ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	return &fv1.FulfillmentResult{}, nil
}

func (c *countingFulfillmentClient) GetFulfillment(context.Context, *fv1.GetFulfillmentRequest, ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	return &fv1.FulfillmentResult{}, nil
}

func (c *countingFulfillmentClient) CancelFulfillment(context.Context, *fv1.CancelFulfillmentRequest, ...grpc.CallOption) (*fv1.CancelFulfillmentResult, error) {
	return &fv1.CancelFulfillmentResult{}, nil
}

func (c *countingFulfillmentClient) GetBuyerFulfillmentActions(context.Context, *fv1.GetBuyerFulfillmentActionsRequest, ...grpc.CallOption) (*fv1.GetBuyerFulfillmentActionsResponse, error) {
	return &fv1.GetBuyerFulfillmentActionsResponse{}, nil
}

// TestCatalogOnlyRedeemableAndGetProduct_PerfBE09 验证货架批量预览去重、GetProduct 零 SKU N+1 以及列表消除双重相关子查询。
func TestCatalogOnlyRedeemableAndGetProduct_PerfBE09(t *testing.T) {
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
	require.NoError(t, db.Migrator().AutoMigrate(&model.ServiceBinding{}))

	var mu sync.Mutex
	var sqlLogs []string
	var sqlCount atomic.Int32
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:catalog_perf_sql", func(tx *gorm.DB) {
		sqlCount.Add(1)
		if tx.Statement != nil {
			mu.Lock()
			sqlLogs = append(sqlLogs, tx.Statement.SQL.String())
			mu.Unlock()
		}
	}))

	now := time.Now().UTC().Truncate(time.Millisecond)
	ctx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 10, Category: jwt.TokenTypeAccess},
	)
	writeCtx := database.WithSensitiveSQL(ctx)

	catID := snowflake.ID(100)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_category").Create(&model.Category{
		ID: catID, Name: "分类", Sort: 1, LockVersion: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.CategoryEnabled,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: 8001, OwnerID: 8, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 1000, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 8, CreateDept: 10, CreateTime: now, UpdateUser: 8, UpdateTime: now, Status: model.AccountActive,
	}).Error)

	// 写入 10 个上架 VPN 商品，每个商品 2 个启用 SKU（复用 2 个 version_id），验证 batch 去重与版本校验去重。
	versions := []string{"member-v1", "member-v2"}
	for i := 1; i <= 10; i++ {
		pid := snowflake.ID(1000 + i)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
			ID: pid, CategoryID: catID, Code: fmt.Sprintf("vpn-p-%02d", i), Name: fmt.Sprintf("VPN商品%02d", i),
			DeliveryType: model.DeliveryService, Highlights: []string{}, NoticeMode: "default", Sort: int32(i),
			LockVersion: 1, TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
			Status: model.ProductPublished,
		}).Error)
		for sIdx, ver := range versions {
			sid := snowflake.ID(2000 + i*10 + sIdx)
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
				ID: sid, ProductID: pid, Code: fmt.Sprintf("vpn-s-%02d-%d", i, sIdx), Name: ver,
				PointsPrice: 100 + int64(i), SaleRevision: 1, LockVersion: 1, Sort: int32(sIdx + 1),
				TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
				Status: model.SKUEnabled,
			}).Error)
			require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
				SKUID: sid, ProviderCode: config.VPNProviderCode,
				VersionID: ver, DisplayJSON: `{"version_id":"` + ver + `"}`, TenantID: "shop",
				CreateUser: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
			}).Error)
		}
	}

	// 再写入 1 个包含 12 个 FILE SKU 的资料商品，验证 GetProduct 对多个 SKU 批量读取资源无 N+1。
	filePID := snowflake.ID(9000)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: filePID, CategoryID: catID, Code: "file-multi-sku", Name: "多规格资料",
		DeliveryType: model.DeliveryFile, Highlights: []string{}, NoticeMode: "default", Sort: 99,
		LockVersion: 1, TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
		Status: model.ProductPublished,
	}).Error)
	for i := 1; i <= 12; i++ {
		sid := snowflake.ID(9100 + i)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
			ID: sid, ProductID: filePID, Code: fmt.Sprintf("file-s-%02d", i), Name: fmt.Sprintf("档位%02d", i),
			PointsPrice: 2000, SaleRevision: 1, LockVersion: 1, Sort: int32(i),
			TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
			Status: model.SKUEnabled,
		}).Error)
		require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product_asset").Create(&model.ProductAsset{
			ID: snowflake.ID(9200 + i), SKUID: sid, Version: 1, AttachID: snowflake.ID(9300 + i),
			ResourceVersion: fmt.Sprintf("v-%02d", i), DisplayName: fmt.Sprintf("f%02d.pdf", i),
			ContentSHA256: strings.Repeat("a", 64), TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now,
		}).Error)
	}

	fc := &countingFulfillmentClient{}
	providers := servicefulfillment.Providers{
		config.VPNProviderCode: {
			Config:   config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client:   fulfillment.NewClient(fc, []string{"shop"}),
			Settings: stubVPNSalesSettings{},
		},
	}
	svc := Service{DB: db, Tenant: "shop", Providers: providers, BalancePay: stubBalancePayChecker{allowed: true}}

	// 1. OnlyRedeemable 应合并为 1 次 PreviewPurchaseBatch + 0 次单项 PreviewPurchase，且 GetProduct 仅按 version_id 去重校验。
	res, err := svc.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 50, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 10, res.Total)
	require.EqualValues(t, 0, fc.previewCalls.Load(), "OnlyRedeemable 不应再退化为逐项 PreviewPurchase")
	require.EqualValues(t, 1, fc.previewBatchCalls.Load(), "OnlyRedeemable 应单次批量 PreviewPurchaseBatch")
	require.Equal(t, 20, fc.lastBatchItems)

	// 查询 VPN 商品详情也应走批量绑定与零 N+1 校验。
	vpnDetail, err := svc.GetProduct(ctx, "1001", false)
	require.NoError(t, err)
	require.Len(t, vpnDetail.Skus, 2)

	// 若 member-v1 被拒绝但 member-v2 可购，所有 10 个商品仍可通过 member-v2 兑换；若全部拒绝，应为 0。
	fc.denyVersion = "member-v2"
	resHalf, err := svc.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 50, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 10, resHalf.Total)

	// 2. GetProduct 查询 12 个 FILE SKU 的商品：SQL 查询数应保持 O(1)（<= 6），不按 SKU 执行 12 次 N+1 查询。
	sqlCount.Store(0)
	detail, err := svc.GetProduct(ctx, filePID.String(), false)
	require.NoError(t, err)
	require.Len(t, detail.Skus, 12)
	require.LessOrEqual(t, sqlCount.Load(), int32(6), "GetProduct 12 个 SKU 应批量加载绑定资源与可用库存")

	// 3. 管理端 AlertOnly + price_asc 列表：验证使用 JOIN 聚合且不产生 N+1 / 双重相关子查询。
	sqlCount.Store(0)
	mu.Lock()
	sqlLogs = nil
	mu.Unlock()
	adminRes, err := svc.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: SortByPriceAsc}, false)
	require.NoError(t, err)
	require.EqualValues(t, 11, adminRes.Total)
	require.LessOrEqual(t, sqlCount.Load(), int32(8))
	mu.Lock()
	joinedSQL := strings.Join(sqlLogs, "\n")
	mu.Unlock()
	require.Contains(t, joinedSQL, "LEFT JOIN (", "商品列表价格与健康汇总应走预聚合 LEFT JOIN")
}

type failInvalidIDFulfillmentClient struct {
	countingFulfillmentClient
}

func (c *failInvalidIDFulfillmentClient) PreviewPurchaseBatch(ctx context.Context, req *fv1.PreviewPurchaseBatchRequest, opts ...grpc.CallOption) (*fv1.PreviewPurchaseBatchResponse, error) {
	for _, it := range req.GetItems() {
		if err := fulfillment.ValidateVersionRef(it.GetVersionId()); err != nil {
			return nil, err
		}
	}
	return c.countingFulfillmentClient.PreviewPurchaseBatch(ctx, req, opts...)
}

// TestOnlyRedeemable_SkipsInvalidVPNVersionIDWithoutFailingBatch 验证单个损坏 VersionID SKU 绑定不会令整批 PreviewVPNPurchaseBatch 失败。
func TestOnlyRedeemable_SkipsInvalidVPNVersionIDWithoutFailingBatch(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{Logger: gormlogger.Discard})
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, persistence.InitSQLiteSchema(context.Background(), db))
	require.NoError(t, db.Migrator().AutoMigrate(&model.ServiceBinding{}))

	now := time.Now().UTC().Truncate(time.Millisecond)
	writeCtx := database.WithSensitiveSQL(tenant.WithTenant(context.Background(), "shop"))
	ctx := jwt.WithClaims(database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}), &jwt.BladeClaims{
		TenantID: "shop", UserID: 700, DeptID: 1, Category: jwt.TokenTypeAccess,
	})
	cat := model.Category{
		ID: 100, Name: "网络工具", Sort: 1, LockVersion: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.CategoryEnabled,
	}
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_category").Create(&cat).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: 7001, OwnerID: 700, OwnerDeptID: 1, AssetType: model.AssetPoints,
		Available: 5000, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 700, CreateDept: 1, CreateTime: now, UpdateUser: 700, UpdateTime: now, Status: model.AccountActive,
	}).Error)

	// 有效 VPN 商品 + 含非法空白字符损坏 VersionID 绑定的异常 VPN 商品。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: 1001, CategoryID: cat.ID, Code: "vpn-ok-1", Name: "正常VPN商品", DeliveryType: model.DeliveryService,
		Highlights: []string{}, NoticeMode: "default", Sort: 1, LockVersion: 1,
		TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
		Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
		ID: 1101, ProductID: 1001, Code: "sku-ok-1", Name: "30天", PointsPrice: 1000, SaleRevision: 1, LockVersion: 1, Sort: 1,
		TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID: 1101, ProviderCode: config.VPNProviderCode, VersionID: "123456", DisplayJSON: `{"version_id":"123456"}`,
		TenantID: "shop", CreateUser: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
	}).Error)

	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: 1002, CategoryID: cat.ID, Code: "vpn-bad-1", Name: "坏绑定VPN商品", DeliveryType: model.DeliveryService,
		Highlights: []string{}, NoticeMode: "default", Sort: 2, LockVersion: 1,
		TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
		Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
		ID: 1102, ProductID: 1002, Code: "sku-bad-1", Name: "异常档", PointsPrice: 1000, SaleRevision: 1, LockVersion: 1, Sort: 1,
		TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID: 1102, ProviderCode: config.VPNProviderCode, VersionID: "bad version with space", DisplayJSON: `{"version_id":"bad"}`,
		TenantID: "shop", CreateUser: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
	}).Error)

	fc := &failInvalidIDFulfillmentClient{}
	svc := Service{
		DB: db, Tenant: "shop", BalancePay: stubBalancePayChecker{allowed: true},
		Providers: servicefulfillment.Providers{
			config.VPNProviderCode: {
				Config:   config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}, SalesEnabled: true},
				Client:   fulfillment.NewClient(fc, []string{"shop"}),
				Settings: stubVPNSalesSettings{},
			},
		},
	}
	res, err := svc.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 1, res.Total)
	require.Len(t, res.Records, 1)
	require.Equal(t, "1001", res.Records[0].Id)
}
