package catalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"
)

type stubDirectPayChecker struct {
	available bool
	err       error
}

func (s stubDirectPayChecker) DirectPayAvailable(context.Context) (bool, error) {
	return s.available, s.err
}

type stubBalancePayChecker struct {
	allowed bool
	err     error
}

func (s stubBalancePayChecker) BalancePayAllowed(context.Context) (bool, error) {
	return s.allowed, s.err
}

type stubFulfillmentClient struct{}

type stubVPNSalesSettings struct{}

func (stubVPNSalesSettings) GetBool(context.Context, settings.Definition, settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Value: true, Version: 1}, nil
}

func (c stubFulfillmentClient) ListEntitlementVersions(context.Context, *fv1.ListEntitlementVersionsRequest, ...grpc.CallOption) (*fv1.ListEntitlementVersionsResponse, error) {
	return &fv1.ListEntitlementVersionsResponse{}, nil
}

func (c stubFulfillmentClient) GetEntitlementVersion(_ context.Context, req *fv1.GetEntitlementVersionRequest, _ ...grpc.CallOption) (*fv1.EntitlementVersion, error) {
	return &fv1.EntitlementVersion{VersionId: req.GetVersionId(), Title: "VIP", MaxQuantity: 1}, nil
}

func (c stubFulfillmentClient) PreviewPurchase(_ context.Context, req *fv1.PreviewPurchaseRequest, _ ...grpc.CallOption) (*fv1.PurchasePreview, error) {
	if req.GetVersionId() == "v2" {
		return &fv1.PurchasePreview{Reason: "plan_conflict"}, nil
	}
	return &fv1.PurchasePreview{
		Terms:          &fv1.PurchaseTerms{Action: "renew", Period: &fv1.Reservation{StartsAt: 10, ExpiresAt: 86410}},
		CommittedUntil: 10,
		DurationDays:   1,
		Version:        &fv1.EntitlementVersion{VersionId: req.GetVersionId(), Title: "VIP", MaxQuantity: 1},
	}, nil
}

func (c stubFulfillmentClient) PreviewPurchaseBatch(ctx context.Context, req *fv1.PreviewPurchaseBatchRequest, opts ...grpc.CallOption) (*fv1.PreviewPurchaseBatchResponse, error) {
	results := make([]*fv1.PreviewPurchaseBatchResult, 0, len(req.GetItems()))
	for _, item := range req.GetItems() {
		preview, err := c.PreviewPurchase(ctx, &fv1.PreviewPurchaseRequest{
			BuyerId:   req.GetBuyerId(),
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Quantity:  item.GetQuantity(),
		}, opts...)
		if err != nil {
			return nil, err
		}
		reason := preview.GetReason()
		results = append(results, &fv1.PreviewPurchaseBatchResult{
			ProductId: item.GetProductId(),
			VersionId: item.GetVersionId(),
			Preview:   preview,
			Reason:    reason,
			Eligible:  reason == "",
		})
	}
	return &fv1.PreviewPurchaseBatchResponse{Results: results}, nil
}

func (c stubFulfillmentClient) SubmitFulfillment(context.Context, *fv1.SubmitFulfillmentRequest, ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	return &fv1.FulfillmentResult{}, nil
}

func (c stubFulfillmentClient) GetFulfillment(context.Context, *fv1.GetFulfillmentRequest, ...grpc.CallOption) (*fv1.FulfillmentResult, error) {
	return &fv1.FulfillmentResult{}, nil
}

func (c stubFulfillmentClient) CancelFulfillment(context.Context, *fv1.CancelFulfillmentRequest, ...grpc.CallOption) (*fv1.CancelFulfillmentResult, error) {
	return &fv1.CancelFulfillmentResult{}, nil
}

func (c stubFulfillmentClient) GetBuyerFulfillmentActions(context.Context, *fv1.GetBuyerFulfillmentActionsRequest, ...grpc.CallOption) (*fv1.GetBuyerFulfillmentActionsResponse, error) {
	return &fv1.GetBuyerFulfillmentActionsResponse{}, nil
}

func TestListProductsOnlyRedeemableDirectPay(t *testing.T) {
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

	// 1. 有库存的高价 CARD 商品 (500 分)
	pCardInStock := snowflake.ID(201)
	sCardInStock := snowflake.ID(301)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: pCardInStock, CategoryID: catID, Code: "card-ok", Name: "有库存卡密", DeliveryType: model.DeliveryCard,
		Highlights: []string{}, NoticeMode: "default", LockVersion: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
		ID: sCardInStock, ProductID: pCardInStock, Code: "sku-card-ok", Name: "默认", PointsPrice: 500, SaleRevision: 1, LockVersion: 1,
		Sort: 1, TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_card").Create(&model.Card{
		ID: 401, SKUID: sCardInStock, BatchID: 501, Ciphertext: []byte("enc"), KeyVersion: "v1", ContentHash: "hash1",
		TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.CardAvailable,
	}).Error)

	// 2. 无库存的低价 CARD 商品 (10 分)
	pCardEmpty := snowflake.ID(202)
	sCardEmpty := snowflake.ID(302)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: pCardEmpty, CategoryID: catID, Code: "card-empty", Name: "售罄卡密", DeliveryType: model.DeliveryCard,
		Highlights: []string{}, NoticeMode: "default", LockVersion: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
		ID: sCardEmpty, ProductID: pCardEmpty, Code: "sku-card-empty", Name: "默认", PointsPrice: 10, SaleRevision: 1, LockVersion: 1,
		Sort: 1, TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)

	// 3. 低价 FILE 商品 (50 分)
	pFile := snowflake.ID(203)
	sFile := snowflake.ID(303)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: pFile, CategoryID: catID, Code: "file-ok", Name: "电子资料", DeliveryType: model.DeliveryFile,
		Highlights: []string{}, NoticeMode: "default", LockVersion: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
		ID: sFile, ProductID: pFile, Code: "sku-file-ok", Name: "默认", PointsPrice: 50, SaleRevision: 1, LockVersion: 1,
		Sort: 1, TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product_asset").Create(&model.ProductAsset{
		ID: 601, SKUID: sFile, Version: 1, AttachID: 701, ResourceVersion: "v1", DisplayName: "manual.pdf",
		ContentSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		TenantID:      "shop", CreateUser: 1, CreateDept: 1, CreateTime: now,
	}).Error)

	// 4. 资格通过与资格冲突的两个 VPN SERVICE 商品 (800 分)
	pServiceOK := snowflake.ID(204)
	sServiceOK := snowflake.ID(304)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: pServiceOK, CategoryID: catID, Code: "vpn-ok", Name: "VPN可用", DeliveryType: model.DeliveryService,
		Highlights: []string{}, NoticeMode: "default", LockVersion: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
		ID: sServiceOK, ProductID: pServiceOK, Code: "sku-vpn-ok", Name: "默认", PointsPrice: 800, SaleRevision: 1, LockVersion: 1,
		Sort: 1, TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID: sServiceOK, ProviderCode: config.VPNProviderCode, VersionID: "v1", DisplayJSON: `{"version_id":"v1","title":"VIP"}`,
		TenantID: "shop", CreateUser: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
	}).Error)

	pServiceConflict := snowflake.ID(205)
	sServiceConflict := snowflake.ID(305)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_product").Create(&model.Product{
		ID: pServiceConflict, CategoryID: catID, Code: "vpn-conflict", Name: "VPN冲突", DeliveryType: model.DeliveryService,
		Highlights: []string{}, NoticeMode: "default", LockVersion: 1, TenantID: "shop",
		CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.ProductPublished,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_sku").Create(&model.SKU{
		ID: sServiceConflict, ProductID: pServiceConflict, Code: "sku-vpn-conflict", Name: "默认", PointsPrice: 800, SaleRevision: 1, LockVersion: 1,
		Sort: 1, TenantID: "shop", CreateUser: 1, CreateDept: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now, Status: model.SKUEnabled,
	}).Error)
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_service_binding").Create(&model.ServiceBinding{
		SKUID: sServiceConflict, ProviderCode: config.VPNProviderCode, VersionID: "v2", DisplayJSON: `{"version_id":"v2","title":"冲突"}`,
		TenantID: "shop", CreateUser: 1, CreateTime: now, UpdateUser: 1, UpdateTime: now,
	}).Error)

	providers := servicefulfillment.Providers{
		config.VPNProviderCode: {
			Config:   config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client:   fulfillment.NewClient(stubFulfillmentClient{}, []string{"shop"}),
			Settings: stubVPNSalesSettings{},
		},
	}

	// 场景 A：买家余额 0，直付开启且有可用支付方式 -> 返回全部有库存且满足购买资格的商品（含高价卡密、资料、VPN可用），剔除售罄卡密与VPN冲突。
	svcDirect := Service{DB: db, Tenant: "shop", Providers: providers, DirectPay: stubDirectPayChecker{available: true}}
	resDirect, err := svcDirect.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 3, resDirect.Total)
	gotCodes := make([]string, 0, len(resDirect.Records))
	for _, p := range resDirect.Records {
		gotCodes = append(gotCodes, p.Code)
	}
	require.ElementsMatch(t, []string{"card-ok", "file-ok", "vpn-ok"}, gotCodes)

	// 场景 B：直付未开启（或检查失败降级），买家余额 0 -> 返回空列表；余额 100 -> 仅返回 <= 100 的电子资料。
	svcNoDirect := Service{DB: db, Tenant: "shop", Providers: providers, DirectPay: stubDirectPayChecker{available: false}}
	resZero, err := svcNoDirect.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 0, resZero.Total)

	svcErrFallback := Service{DB: db, Tenant: "shop", Providers: providers, DirectPay: stubDirectPayChecker{err: errors.New("settings down")}}
	resFallbackZero, err := svcErrFallback.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 0, resFallbackZero.Total)

	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Create(&model.AssetAccount{
		ID: 8001, OwnerID: 8, OwnerDeptID: 10, AssetType: model.AssetPoints,
		Available: 100, LockVersion: 1, StateRevision: 1, TenantID: "shop",
		CreateUser: 8, CreateDept: 10, CreateTime: now, UpdateUser: 8, UpdateTime: now, Status: model.AccountActive,
	}).Error)
	resBalanced, err := svcNoDirect.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 1, resBalanced.Total)
	require.Equal(t, "file-ok", resBalanced.Records[0].Code)

	// 场景 C：即使直付开启，冻结账户也不可购买，应返回空列表。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Where("id = ?", 8001).Update("status", model.AccountFrozen).Error)
	resFrozen, err := svcDirect.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 0, resFrozen.Total)

	// 场景 D：余额支付禁用（BalancePay=false）时，即使账户余额充足且活跃，非直付态也必须返回空列表；开启直付时仅放行直付可购商品。
	require.NoError(t, db.WithContext(writeCtx).Table("blade_commerce_asset_account").Where("id = ?", 8001).Updates(map[string]any{
		"status":    model.AccountActive,
		"available": 1000,
	}).Error)
	svcNoBalNoDirect := Service{
		DB:         db,
		Tenant:     "shop",
		Providers:  providers,
		DirectPay:  stubDirectPayChecker{available: false},
		BalancePay: stubBalancePayChecker{allowed: false},
	}
	resNoBalNoDirect, err := svcNoBalNoDirect.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 0, resNoBalNoDirect.Total)

	svcNoBalWithDirect := Service{
		DB:         db,
		Tenant:     "shop",
		Providers:  providers,
		DirectPay:  stubDirectPayChecker{available: true},
		BalancePay: stubBalancePayChecker{allowed: false},
	}
	resNoBalWithDirect, err := svcNoBalWithDirect.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true}, true)
	require.NoError(t, err)
	require.EqualValues(t, 3, resNoBalWithDirect.Total)
}

type stubCoverFiles struct {
	validated []snowflake.ID
	failID    snowflake.ID
	err       error
}

func (s *stubCoverFiles) ValidateCover(_ context.Context, id snowflake.ID) error {
	s.validated = append(s.validated, id)
	if s.err != nil && (s.failID == 0 || s.failID == id) {
		return s.err
	}
	return nil
}

func (s *stubCoverFiles) ValidateBinding(context.Context, model.ProductAsset) error { return nil }
func (s *stubCoverFiles) PrepareFile(context.Context, snowflake.ID) (*model.ProductAsset, error) {
	return nil, nil
}

// TestResolveEffectiveCoverIDAndUniqueValidation 验证有效封面优先级、去重校验及货架展示模式规范化/校验。
func TestResolveEffectiveCoverIDAndUniqueValidation(t *testing.T) {
	pCover := snowflake.ID(1001)
	sCover := snowflake.ID(2002)
	zero := snowflake.ID(0)

	// 1. ResolveEffectiveCoverID 优先级：SKU 专属 > 商品主图 > nil，零值视作无效。
	got := ResolveEffectiveCoverID(&pCover, &sCover)
	require.NotNil(t, got)
	require.Equal(t, sCover, *got)

	got = ResolveEffectiveCoverID(&pCover, nil)
	require.NotNil(t, got)
	require.Equal(t, pCover, *got)

	got = ResolveEffectiveCoverID(&pCover, &zero)
	require.NotNil(t, got)
	require.Equal(t, pCover, *got)

	got = ResolveEffectiveCoverID(nil, &sCover)
	require.NotNil(t, got)
	require.Equal(t, sCover, *got)

	require.Nil(t, ResolveEffectiveCoverID(nil, nil))
	require.Nil(t, ResolveEffectiveCoverID(&zero, &zero))

	// 2. validateUniqueProductCovers 跳过 nil/0 并对重复 ID 去重校验。
	files := &stubCoverFiles{}
	svc := Service{Files: files}
	c1, c2 := snowflake.ID(3001), snowflake.ID(3002)
	c1Dup := snowflake.ID(3001)
	require.NoError(t, validateUniqueProductCovers(context.Background(), svc, nil, &zero, &c1, &c2, &c1Dup, nil))
	require.Equal(t, []snowflake.ID{c1, c2}, files.validated)

	// 校验失败时立即中止。
	wantErr := errors.New("cross-tenant cover")
	failFiles := &stubCoverFiles{failID: c1, err: wantErr}
	err := validateUniqueProductCovers(context.Background(), Service{Files: failFiles}, &c1, &c2)
	require.ErrorIs(t, err, wantErr)
	require.Equal(t, []snowflake.ID{c1}, failFiles.validated)

	// 3. ShelfDisplayMode 规范化与白名单校验。
	require.Equal(t, ShelfDisplayFlat, normalizeShelfDisplayMode(""))
	require.Equal(t, ShelfDisplayFlat, normalizeShelfDisplayMode("flat"))
	require.Equal(t, ShelfDisplayFlat, normalizeShelfDisplayMode("unknown"))
	require.Equal(t, ShelfDisplayGrouped, normalizeShelfDisplayMode("grouped"))

	mode, err := validateShelfDisplayMode(ShelfDisplayFlat)
	require.NoError(t, err)
	require.Equal(t, ShelfDisplayFlat, mode)
	mode, err = validateShelfDisplayMode(ShelfDisplayGrouped)
	require.NoError(t, err)
	require.Equal(t, ShelfDisplayGrouped, mode)
	for _, bad := range []string{"", "FLAT", "GROUPED", " flat", "grid"} {
		_, err = validateShelfDisplayMode(bad)
		require.Error(t, err, bad)
	}
}

// TestParentShareVsParentForUpdateLockClauses 验证 Parent/ParentShare 使用 SHARE 锁而 ParentForUpdate 使用 UPDATE 锁。
func TestParentShareVsParentForUpdateLockClauses(t *testing.T) {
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

	ctx := jwt.WithClaims(
		database.WithDataScope(tenant.WithTenant(context.Background(), "shop"), database.DataScope{Type: database.DataScopeAll}),
		&jwt.BladeClaims{TenantID: "shop", UserID: 8, DeptID: 10, Category: jwt.TokenTypeAccess},
	)
	store := persistence.New(db, "shop")
	cat := model.Category{Name: "分类"}
	require.NoError(t, store.Create(ctx, &cat))
	prod := model.Product{CategoryID: cat.ID, Code: "lock-prod", Name: "锁测试商品", DeliveryType: model.DeliveryCard}
	require.NoError(t, store.Create(ctx, &prod))
	sku := model.SKU{ProductID: prod.ID, Code: "lock-sku", Name: "锁测试规格", PointsPrice: 100}
	require.NoError(t, store.Create(ctx, &sku))

	var recorded []string
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:capture_parent_locks", func(tx *gorm.DB) {
		if c, ok := tx.Statement.Clauses["FOR"]; ok {
			if lk, ok := c.Expression.(clause.Locking); ok {
				recorded = append(recorded, tx.Statement.Table+":"+lk.Strength)
			}
		}
	}))

	sess, err := domain.Open(ctx, db, "shop")
	require.NoError(t, err)

	recorded = nil
	_, _, err = Parent(ctx, sess, sku.ID, false)
	require.NoError(t, err)
	require.Equal(t, []string{"blade_commerce_product:SHARE", "blade_commerce_sku:SHARE"}, recorded)

	recorded = nil
	_, _, err = ParentShare(ctx, sess, sku.ID, true)
	require.NoError(t, err)
	require.Equal(t, []string{"blade_commerce_product:SHARE", "blade_commerce_sku:SHARE"}, recorded)

	recorded = nil
	_, _, err = ParentForUpdate(ctx, sess, sku.ID, true)
	require.NoError(t, err)
	require.Equal(t, []string{"blade_commerce_product:UPDATE", "blade_commerce_sku:UPDATE"}, recorded)
}
