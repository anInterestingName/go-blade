//go:build integration

// Package server 验证 PostgreSQL 版本化结构上的商城业务契约。
package server

import (
	"os"
	"path/filepath"
	"testing"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func postgresServer(t *testing.T) *Server {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	return service(t, testkit.PostgreSQLDatabase(t, dir))
}

// TestPostgreSQLCommerce 验证真实 PostgreSQL 上的目录、账本、库存和交付。
func TestPostgreSQLCommerce(t *testing.T) {
	t.Run("新版商城上货与全品类快照", func(t *testing.T) {
		exerciseShopUX(t, postgresServer(t))
	})
	t.Run("租户策略并发写入", func(t *testing.T) {
		s := postgresServer(t)
		for _, version := range []string{"0", "1"} {
			results := make(chan error, 2)
			for _, text := range []string{"须知一", "须知二"} {
				go func() {
					_, err := s.SaveShopPolicy(actor(7), &cv1.SaveShopPolicyRequest{DefaultExchangeNotice: text, LockVersion: version})
					results <- err
				}()
			}
			first, second := <-results, <-results
			if first == nil {
				first, second = second, first
			}
			require.NoError(t, second)
			wantCode(t, first, xerr.CommerceConflict)
		}
	})
	t.Run("并发开户与冲正", func(t *testing.T) {
		exerciseConcurrentLedger(t, postgresServer(t))
	})
	t.Run("最后库存与请求重放", func(t *testing.T) {
		exerciseConcurrentRedemption(t, postgresServer)
	})
	t.Run("目录账本卡密及成交快照", func(t *testing.T) {
		exerciseBusiness(t, postgresServer(t))
	})
	t.Run("下载权益", func(t *testing.T) {
		exerciseFiles(t, postgresServer(t))
	})
	t.Run("导入去重", func(t *testing.T) {
		exerciseImport(t, postgresServer(t))
	})
	t.Run("对账分页", func(t *testing.T) {
		exercisePagination(t, postgresServer(t))
	})
	t.Run("只读对账快照", func(t *testing.T) {
		exerciseReadOnlySnapshot(t, postgresServer(t))
	})
	t.Run("历史窗口完整积分差额", func(t *testing.T) {
		exerciseHistoricalLedger(t, postgresServer(t))
	})
	t.Run("兑换写入回滚", func(t *testing.T) {
		exerciseFaults(t, postgresServer)
	})
	t.Run("履约任务恢复", func(t *testing.T) {
		exerciseServiceFulfillment(t, postgresServer(t), 8)
	})
	t.Run("VPN续期预约投影", func(t *testing.T) {
		exerciseVPNOrderRenewalProjection(t, postgresServer(t))
	})
	t.Run("VPN销售开关", func(t *testing.T) {
		exerciseVPNSalesSettings(t, postgresServer(t))
	})
	t.Run("VPN购买预览与退款", func(t *testing.T) {
		exerciseVPNPurchasePreview(t, postgresServer(t))
	})
	t.Run("规格独立封面_订单封面快照与货架展示策略并发CAS", func(t *testing.T) {
		exercisePostgreSQLSKUCoverAndShelfPolicy(t, postgresServer(t))
	})
}

func exercisePostgreSQLSKUCoverAndShelfPolicy(t *testing.T, s *Server) {
	t.Helper()
	admin, buyer := actor(7), actor(8)
	cat, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "PG规格配图", Status: 1})
	require.NoError(t, err)
	fund(t, s, 8, "500", "pg_sku_cover_fund_01")

	// 1. PG 真实库下多规格封面设值、清空回退与 DuplicateProduct 拷贝。
	created, err := s.SaveProductOneStop(admin, &cv1.SaveProductOneStopRequest{
		CategoryId: cat.Id, Name: "PG配图商品", DeliveryType: model.DeliveryCard, CoverAttachId: "1001", Publish: true,
		Skus: []*cv1.OneStopSKUInput{
			{Name: "沿用档", PointsPrice: "10", Status: 1, Sort: 1, InitialCards: []string{"pg-cov-1"}},
			{Name: "专属档", PointsPrice: "20", Status: 1, Sort: 2, CoverAttachId: "2002", InitialCards: []string{"pg-cov-2"}},
		},
	})
	require.NoError(t, err)

	shopDetail, err := s.GetShopProduct(buyer, &cv1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Len(t, shopDetail.Skus, 2)
	require.Empty(t, shopDetail.Skus[0].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=1001", shopDetail.Skus[0].GetEffectiveCoverUrl())
	require.Equal(t, "2002", shopDetail.Skus[1].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=2002", shopDetail.Skus[1].GetEffectiveCoverUrl())

	// 2. 下单固化封面快照，换图清空后历史订单封面保持不变。
	ord, err := s.Redeem(buyer, &cv1.RedeemRequest{
		SkuId: shopDetail.Skus[1].Id, Quantity: 1, SaleRevision: shopDetail.Skus[1].SaleRevision,
		SettlementMethod: "POINTS", RequestId: "pg_cov_redeem_0001",
	})
	require.NoError(t, err)
	require.Equal(t, "/blade-commerce/shop/cover?id=2002", ord.Item.GetCoverUrl())
	require.Equal(t, "/blade-commerce/shop/cover?id=2002", ord.Order.GetCoverUrl())

	// 清空 SKU 独立封面后，商品详情回退 1001，历史订单仍保留 2002。
	adminDetail, err := s.GetProduct(admin, &cv1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	_, err = s.SaveSKU(admin, &cv1.SaveSKURequest{
		Id: adminDetail.Skus[1].Id, LockVersion: adminDetail.Skus[1].LockVersion, ProductId: created.Id,
		Code: adminDetail.Skus[1].Code, Name: adminDetail.Skus[1].Name, PointsPrice: "20", Status: 1, Sort: 2,
		CoverAttachId: "",
	})
	require.NoError(t, err)
	afterClear, err := s.GetShopProduct(buyer, &cv1.IDRequest{Id: created.Id})
	require.NoError(t, err)
	require.Empty(t, afterClear.Skus[1].GetCoverAttachId())
	require.Equal(t, "/blade-commerce/shop/cover?id=1001", afterClear.Skus[1].GetEffectiveCoverUrl())

	histOrder, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: ord.Order.Id})
	require.NoError(t, err)
	require.Equal(t, "/blade-commerce/shop/cover?id=2002", histOrder.Item.GetCoverUrl())
	require.Equal(t, "/blade-commerce/shop/cover?id=2002", histOrder.Order.GetCoverUrl())

	// 3. PG 真实库下三策略并发 CAS 竞争（SaveShopShelfDisplayPolicy vs SaveShopPolicy）：必有且仅有一个成功、一个返回 48205。
	initPolicy, err := s.GetBuyerShopPolicy(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "flat", initPolicy.GetShelfDisplayMode())

	p1, err := s.SaveShopShelfDisplayPolicy(admin, &cv1.SaveShopShelfDisplayPolicyRequest{
		ShelfDisplayMode: "grouped", LockVersion: "0",
	})
	require.NoError(t, err)
	require.Equal(t, "1", p1.LockVersion)
	require.Equal(t, "grouped", p1.GetShelfDisplayMode())

	results := make(chan error, 2)
	go func() {
		_, e := s.SaveShopShelfDisplayPolicy(admin, &cv1.SaveShopShelfDisplayPolicyRequest{
			ShelfDisplayMode: "flat", LockVersion: p1.LockVersion,
		})
		results <- e
	}()
	go func() {
		_, e := s.SaveShopPolicy(admin, &cv1.SaveShopPolicyRequest{
			DefaultExchangeNotice: "PG并发须知", LockVersion: p1.LockVersion,
		})
		results <- e
	}()
	first, second := <-results, <-results
	if first == nil {
		first, second = second, first
	}
	require.NoError(t, second)
	wantCode(t, first, xerr.CommerceConflict)
}

// TestPostgreSQLCommerceHistoricalRefund 验证历史已确认失败订单的数据迁移及补退。
func TestPostgreSQLCommerceHistoricalRefund(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	// 当前服务需要 000011。通过真实兑换创建可核对的账本，再复现 000005 修复的旧任务状态。
	script, err := os.ReadFile(filepath.Join(dir, "000005_commerce_fulfillment_refunds.up.sql"))
	require.NoError(t, err)
	base := postgresServer(t)
	_, client := membershipRPC(t)
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, nil, base.policy, servicefulfillment.Providers{
		"membership": {
			Config: config.FulfillmentProvider{TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
	})
	admin, buyer := actor(7), actor(99)
	category, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "Membership", Status: 1})
	require.NoError(t, err)
	product, err := s.SaveProduct(admin, &cv1.SaveProductRequest{CategoryId: category.Id, Code: "membership", Name: "会员", DeliveryType: "SERVICE"})
	require.NoError(t, err)
	sku, err := s.SaveSKU(admin, &cv1.SaveSKURequest{ProductId: product.Id, Code: "member", Name: "黄金会员", PointsPrice: "10", Status: 1, ProviderCode: "membership", EntitlementVersionId: "member-v1"})
	require.NoError(t, err)
	_, err = s.SetProductStatus(admin, &cv1.SetProductStatusRequest{Id: product.Id, LockVersion: product.LockVersion, Status: 2})
	require.NoError(t, err)
	fund(t, s, 99, "30", "membership_fund_99")
	oldOrder, err := s.Redeem(buyer, redeemRequest(t, s, sku.Id, "membership_order_98"))
	require.NoError(t, err)
	uncertain, err := s.Redeem(buyer, redeemRequest(t, s, sku.Id, "membership_order_99"))
	require.NoError(t, err)
	require.NoError(t, base.db.Exec(`UPDATE blade_commerce_fulfillment_task SET state = ?, failure_code = 'buyer_unavailable', next_attempt = NULL WHERE tenant_id = ? AND id = ?`,
		int32(fulfillment.NotDelivered), "shop", oldOrder.Fulfillment.GetId()).Error)
	require.NoError(t, base.db.Exec(`UPDATE blade_commerce_fulfillment_task SET state = ? WHERE tenant_id = ? AND id = ?`,
		int32(fulfillment.Uncertain), "shop", uncertain.Fulfillment.GetId()).Error)

	require.NoError(t, base.db.WithContext(t.Context()).Exec(string(script)).Error)
	wrongTenant := servicefulfillment.Worker{DB: base.db, Tenant: "other"}
	found, err := wrongTenant.DispatchOne(t.Context())
	require.NoError(t, err)
	require.False(t, found)
	worker := servicefulfillment.Worker{DB: base.db, Tenant: "shop"}
	found, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	require.NoError(t, base.db.WithContext(t.Context()).Exec(string(script)).Error)
	found, err = worker.DispatchOne(t.Context())
	require.NoError(t, err)
	require.False(t, found)
	old, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: oldOrder.Order.Id})
	require.NoError(t, err)
	require.Equal(t, "REFUNDED", old.Order.SettlementStatus)
	unresolved, err := s.GetMyOrder(buyer, &cv1.IDRequest{Id: uncertain.Order.Id})
	require.NoError(t, err)
	require.Equal(t, "UNCERTAIN", unresolved.Order.FulfillmentStatus)
	require.Equal(t, "SETTLED", unresolved.Order.SettlementStatus)
	balance, err := s.GetMyAsset(buyer, &cv1.Empty{})
	require.NoError(t, err)
	require.Equal(t, "20", balance.Available)
}

func postgresUXServerWithProviders(t *testing.T) *Server {
	t.Helper()
	base := postgresServer(t)
	_, client := membershipRPC(t)
	return NewWithProviders(base.db, "shop", base.inventory.Keys, base.files.Resource, base.policy, servicefulfillment.Providers{
		"membership": {
			Config: config.FulfillmentProvider{Name: "会员中心", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
		"paused": {
			Config: config.FulfillmentProvider{Name: "停售服务", TenantIDs: []string{"shop"}, SalesEnabled: false},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
	})
}

// TestPostgreSQLCommerceCatalogUXv2 验证真实 PostgreSQL 18 上 BE-02、BE-03 与 BE-04 全链路行为与约束。
func TestPostgreSQLCommerceCatalogUXv2(t *testing.T) {
	t.Run("BE-02_管理端列表健康度聚合_状态计数_跨SKU搜索_4种排序与买家隔离", func(t *testing.T) {
		s := postgresUXServerWithProviders(t)
		admin7, admin9, buyer := actor(7), actor(9), actor(8)

		cat, err := s.SaveCategory(admin7, &cv1.SaveCategoryRequest{Name: "PG健康度类目", Status: 1})
		require.NoError(t, err)

		// 1. CARD 0 SKU -> ERROR (Draft, Sort=1)
		pZeroSKU, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_card_zerosku", Name: "零规格卡密", DeliveryType: model.DeliveryCard, Sort: 1,
		})
		require.NoError(t, err)

		// 2. CARD OK (>5 cards) -> OK (Published, Sort=2, price="10")
		pCardOK, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_card_ok", Name: "充足卡密", DeliveryType: model.DeliveryCard, Sort: 2,
		})
		require.NoError(t, err)
		skuCardOK, err := s.SaveSKU(admin7, &cv1.SaveSKURequest{
			ProductId: pCardOK.Id, Code: "pg_sku_ok", Name: "充足档", PointsPrice: "10", Status: 1,
		})
		require.NoError(t, err)
		importTestCards(t, s, "pgok", skuCardOK.Id, 6, "pg_imp_ok")
		_, err = s.SetProductStatus(admin7, &cv1.SetProductStatusRequest{Id: pCardOK.Id, Status: int32(model.ProductPublished), LockVersion: pCardOK.LockVersion})
		require.NoError(t, err)

		// 3. CARD Low Stock (5 cards, big-int price) -> WARNING (Published, Sort=3)
		pCardLow, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_card_low", Name: "低库存卡密", DeliveryType: model.DeliveryCard, Sort: 3,
		})
		require.NoError(t, err)
		skuCardLow, err := s.SaveSKU(admin7, &cv1.SaveSKURequest{
			ProductId: pCardLow.Id, Code: "pg_sku_low_unique", Name: "低库存专项档", PointsPrice: "9007199254740995", Status: 1,
		})
		require.NoError(t, err)
		importTestCards(t, s, "pglow", skuCardLow.Id, 5, "pg_imp_low")
		_, err = s.SetProductStatus(admin7, &cv1.SetProductStatusRequest{Id: pCardLow.Id, Status: int32(model.ProductPublished), LockVersion: pCardLow.LockVersion})
		require.NoError(t, err)

		// 4. FILE Bound -> OK (Published, Sort=4, price="20")
		pFileBound, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_file_bound", Name: "已绑资料", DeliveryType: model.DeliveryFile, Sort: 4,
		})
		require.NoError(t, err)
		skuFileBound, err := s.SaveSKU(admin7, &cv1.SaveSKURequest{
			ProductId: pFileBound.Id, Code: "pg_sku_file_ok", Name: "PDF档", PointsPrice: "20", Status: 1,
		})
		require.NoError(t, err)
		_, err = s.BindFile(admin7, &cv1.BindFileRequest{SkuId: skuFileBound.Id, AttachId: "888", LockVersion: skuFileBound.LockVersion})
		require.NoError(t, err)
		_, err = s.SetProductStatus(admin7, &cv1.SetProductStatusRequest{Id: pFileBound.Id, Status: int32(model.ProductPublished), LockVersion: pFileBound.LockVersion})
		require.NoError(t, err)

		// 5. FILE Unbound -> WARNING (Draft, Sort=5, price="30")
		pFileUnbound, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_file_unbound", Name: "未绑资料", DeliveryType: model.DeliveryFile, Sort: 5,
		})
		require.NoError(t, err)
		_, err = s.SaveSKU(admin7, &cv1.SaveSKURequest{
			ProductId: pFileUnbound.Id, Code: "pg_sku_file_unb", Name: "待绑档", PointsPrice: "30", Status: 1,
		})
		require.NoError(t, err)

		// 6. SERVICE Paused -> WARNING (Unpublished, Sort=6, price="40")
		pSvcPaused, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_svc_paused", Name: "停售服务", DeliveryType: model.DeliveryService, Sort: 6,
		})
		require.NoError(t, err)
		_, err = s.SaveSKU(admin7, &cv1.SaveSKURequest{
			ProductId: pSvcPaused.Id, Code: "pg_sku_svc_paused", Name: "停售档", PointsPrice: "40", Status: 1,
			ProviderCode: "paused", EntitlementVersionId: "member-v1",
		})
		require.NoError(t, err)
		_, err = s.SetProductStatus(admin7, &cv1.SetProductStatusRequest{Id: pSvcPaused.Id, Status: int32(model.ProductUnpublished), LockVersion: pSvcPaused.LockVersion})
		require.NoError(t, err)

		// 7. SERVICE OK -> OK (Published, Sort=7, price="50")
		pSvcOK, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_svc_ok", Name: "正常服务", DeliveryType: model.DeliveryService, Sort: 7,
		})
		require.NoError(t, err)
		_, err = s.SaveSKU(admin7, &cv1.SaveSKURequest{
			ProductId: pSvcOK.Id, Code: "pg_sku_svc_ok", Name: "正常服务档", PointsPrice: "50", Status: 1,
			ProviderCode: "membership", EntitlementVersionId: "member-v1",
		})
		require.NoError(t, err)
		_, err = s.SetProductStatus(admin7, &cv1.SetProductStatusRequest{Id: pSvcOK.Id, Status: int32(model.ProductPublished), LockVersion: pSvcOK.LockVersion})
		require.NoError(t, err)

		// 8. 他人创建的商品（用于 DataScopeSelf 隔离验证）
		pOther, err := s.SaveProduct(admin9, &cv1.SaveProductRequest{
			CategoryId: cat.Id, Code: "pg_other_scope", Name: "他人商品", DeliveryType: model.DeliveryCard, Sort: 8,
		})
		require.NoError(t, err)
		_, err = s.SaveSKU(admin9, &cv1.SaveSKURequest{
			ProductId: pOther.Id, Code: "pg_sku_other", Name: "他人档", PointsPrice: "5", Status: 1,
		})
		require.NoError(t, err)

		// 验证 StatusCounts 与各行健康度
		allList, err := s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20})
		require.NoError(t, err)
		require.NotNil(t, allList.StatusCounts)
		require.EqualValues(t, 8, allList.StatusCounts.All)
		require.EqualValues(t, 4, allList.StatusCounts.Published)
		require.EqualValues(t, 3, allList.StatusCounts.Draft)
		require.EqualValues(t, 1, allList.StatusCounts.Unpublished)
		require.EqualValues(t, 5, allList.StatusCounts.Alert) // pZeroSKU, pCardLow, pFileUnbound, pSvcPaused, pOther(0 cards -> ERROR)
		require.EqualValues(t, 7, allList.StatusCounts.TotalSkus)

		// AlertOnly 与 StatusCounts.Alert 完全一致
		alertList, err := s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20, AlertOnly: true})
		require.NoError(t, err)
		require.EqualValues(t, allList.StatusCounts.Alert, alertList.Total)
		for _, rec := range alertList.Records {
			require.Contains(t, []string{"WARNING", "ERROR"}, rec.HealthLevel)
		}

		// EXISTS 跨 SKU 搜索无重复行
		kwRes, err := s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20, Keyword: "pg_sku_low_unique"})
		require.NoError(t, err)
		require.EqualValues(t, 1, kwRes.Total)
		require.Len(t, kwRes.Records, 1)
		require.Equal(t, pCardLow.Id, kwRes.Records[0].Id)
		require.Equal(t, "9007199254740995", kwRes.Records[0].MinPointsPrice)
		require.Equal(t, "WARNING", kwRes.Records[0].HealthLevel)
		require.EqualValues(t, 1, kwRes.Records[0].LowStockSkuCount)
		require.Equal(t, "5", kwRes.Records[0].AvailableStockTotal)

		// 4 种排序（过滤到 actor 7 范围排除 pOther 以精确校验）
		s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeSelf}}
		scopedList, err := s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20, SortBy: "sort_asc"})
		require.NoError(t, err)
		require.EqualValues(t, 7, scopedList.StatusCounts.All)
		require.EqualValues(t, 4, scopedList.StatusCounts.Alert)
		require.Equal(t, []string{pZeroSKU.Id, pCardOK.Id, pCardLow.Id, pFileBound.Id, pFileUnbound.Id, pSvcPaused.Id, pSvcOK.Id}, productIDs(scopedList.Records))

		priceAsc, err := s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20, SortBy: "price_asc"})
		require.NoError(t, err)
		require.Equal(t, []string{pCardOK.Id, pFileBound.Id, pFileUnbound.Id, pSvcPaused.Id, pSvcOK.Id, pCardLow.Id, pZeroSKU.Id}, productIDs(priceAsc.Records))

		priceDesc, err := s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20, SortBy: "price_desc"})
		require.NoError(t, err)
		require.Equal(t, []string{pCardLow.Id, pSvcOK.Id, pSvcPaused.Id, pFileUnbound.Id, pFileBound.Id, pCardOK.Id, pZeroSKU.Id}, productIDs(priceDesc.Records))

		stockAsc, err := s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20, SortBy: "stock_asc"})
		require.NoError(t, err)
		// CARD 优先按库存升序: pZeroSKU(0), pCardLow(5), pCardOK(6), 之后非 CARD 按 sort ASC
		require.Equal(t, []string{pZeroSKU.Id, pCardLow.Id, pCardOK.Id, pFileBound.Id, pFileUnbound.Id, pSvcPaused.Id, pSvcOK.Id}, productIDs(stockAsc.Records))

		_, err = s.ListProducts(admin7, &cv1.ProductListRequest{Current: 1, Size: 20, SortBy: "invalid_sort"})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeAll}}

		// GetProduct 返回 product_asset_name；买家端隔离不返回健康度与后台字段
		detail, err := s.GetProduct(admin7, &cv1.IDRequest{Id: pFileBound.Id})
		require.NoError(t, err)
		require.Len(t, detail.Skus, 1)
		require.Equal(t, "synthetic.txt", detail.Skus[0].ProductAssetName)

		_, err = s.ListShopProducts(buyer, &cv1.ProductListRequest{AlertOnly: true})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		_, err = s.ListShopProducts(buyer, &cv1.ProductListRequest{SortBy: "stock_asc"})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		_, err = s.ListShopProducts(buyer, &cv1.ProductListRequest{SortBy: "price_asc"})
		require.NoError(t, err)

		shopList, err := s.ListShopProducts(buyer, &cv1.ProductListRequest{Current: 1, Size: 20})
		require.NoError(t, err)
		require.Nil(t, shopList.StatusCounts)
		for _, rec := range shopList.Records {
			require.Empty(t, rec.HealthLevel)
			require.Empty(t, rec.BoundSummary)
			require.Zero(t, rec.ActiveSkuCount)
			require.Empty(t, rec.AvailableStockTotal)
		}
		shopDetail, err := s.GetShopProduct(buyer, &cv1.IDRequest{Id: pFileBound.Id})
		require.NoError(t, err)
		require.Len(t, shopDetail.Skus, 1)
		require.Empty(t, shopDetail.Skus[0].ProductAssetName)
	})

	t.Run("BE-03_统一多规格一站式保存_删除引用回滚与多规格复制", func(t *testing.T) {
		s := postgresUXServerWithProviders(t)
		admin, buyer := actor(7), actor(88)
		cat, err := s.SaveCategory(admin, &cv1.SaveCategoryRequest{Name: "PG多规格类目", Status: 1})
		require.NoError(t, err)

		// 1. 新建多规格 CARD（含 status=2 停用规格与首批卡密）
		multiCard, err := s.SaveProductOneStop(admin, &cv1.SaveProductOneStopRequest{
			CategoryId: cat.Id, Name: "多规格卡密", DeliveryType: model.DeliveryCard, Publish: true,
			Skus: []*cv1.OneStopSKUInput{
				{Name: "月卡", PointsPrice: "10", Status: 1, Sort: 1, InitialCards: []string{"pg-card-m1-a", "pg-card-m1-b"}},
				{Name: "停用年卡", PointsPrice: "90", Status: 2, Sort: 2},
			},
		})
		require.NoError(t, err)

		cardDetail, err := s.GetProduct(admin, &cv1.IDRequest{Id: multiCard.Id})
		require.NoError(t, err)
		require.EqualValues(t, model.ProductPublished, cardDetail.Product.Status)
		require.Len(t, cardDetail.Skus, 2)
		require.EqualValues(t, 1, cardDetail.Skus[0].Status)
		require.Equal(t, "2", cardDetail.Skus[0].AvailableStock)
		require.EqualValues(t, 2, cardDetail.Skus[1].Status)

		// 2. 兑换消耗一张卡密使月卡产生订单与卡密引用；尝试删除月卡应触发回滚，删除未引用停用年卡应成功
		fund(t, s, 88, "50", "pg_be03_fund_0001")
		_, err = s.Redeem(buyer, redeemRequest(t, s, cardDetail.Skus[0].Id, "pg_be03_redeem_0001"))
		require.NoError(t, err)

		cardDetail, err = s.GetProduct(admin, &cv1.IDRequest{Id: multiCard.Id})
		require.NoError(t, err)
		_, err = s.SaveProductOneStop(admin, &cv1.SaveProductOneStopRequest{
			Id: multiCard.Id, LockVersion: cardDetail.Product.LockVersion, CategoryId: cat.Id,
			Name: "不应落库的改名", DeliveryType: model.DeliveryCard, Publish: true,
			Skus: []*cv1.OneStopSKUInput{
				{Id: cardDetail.Skus[1].Id, LockVersion: cardDetail.Skus[1].LockVersion, Name: "停用改启用", PointsPrice: "95", Status: 1, Sort: 2},
			},
			RemovedSkus: []*cv1.DeleteRequest{
				{Id: cardDetail.Skus[0].Id, LockVersion: cardDetail.Skus[0].LockVersion},
			},
		})
		wantCode(t, err, xerr.CommerceDeleteForbidden)
		afterRollback, err := s.GetProduct(admin, &cv1.IDRequest{Id: multiCard.Id})
		require.NoError(t, err)
		require.Equal(t, "多规格卡密", afterRollback.Product.Name)
		require.Len(t, afterRollback.Skus, 2)

		// 删除未引用的停用年卡并新增季卡
		_, err = s.SaveProductOneStop(admin, &cv1.SaveProductOneStopRequest{
			Id: multiCard.Id, LockVersion: afterRollback.Product.LockVersion, CategoryId: cat.Id,
			Name: "多规格卡密v2", DeliveryType: model.DeliveryCard, Publish: true,
			Skus: []*cv1.OneStopSKUInput{
				{Id: afterRollback.Skus[0].Id, LockVersion: afterRollback.Skus[0].LockVersion, Name: "月卡", PointsPrice: "12", Status: 1, Sort: 1},
				{Name: "季卡", PointsPrice: "30", Status: 1, Sort: 3},
			},
			RemovedSkus: []*cv1.DeleteRequest{
				{Id: afterRollback.Skus[1].Id, LockVersion: afterRollback.Skus[1].LockVersion},
			},
		})
		require.NoError(t, err)
		updatedCard, err := s.GetProduct(admin, &cv1.IDRequest{Id: multiCard.Id})
		require.NoError(t, err)
		require.Equal(t, "多规格卡密v2", updatedCard.Product.Name)
		require.Len(t, updatedCard.Skus, 2)
		require.Equal(t, "季卡", updatedCard.Skus[1].Name)

		// 3. FILE 多规格：ON DELETE RESTRICT 保护已绑定 product_asset 的规格删除并整体回滚
		multiFile, err := s.SaveProductOneStop(admin, &cv1.SaveProductOneStopRequest{
			CategoryId: cat.Id, Name: "多规格资料", DeliveryType: model.DeliveryFile, Publish: false,
			Skus: []*cv1.OneStopSKUInput{
				{Name: "基础包", PointsPrice: "15", Status: 1, Sort: 1, AttachId: "777"},
				{Name: "扩展包", PointsPrice: "25", Status: 2, Sort: 2},
			},
		})
		require.NoError(t, err)
		fileDetail, err := s.GetProduct(admin, &cv1.IDRequest{Id: multiFile.Id})
		require.NoError(t, err)
		_, err = s.SaveProductOneStop(admin, &cv1.SaveProductOneStopRequest{
			Id: multiFile.Id, LockVersion: fileDetail.Product.LockVersion, CategoryId: cat.Id,
			Name: "资料回滚名", DeliveryType: model.DeliveryFile, Publish: false,
			Skus: []*cv1.OneStopSKUInput{
				{Id: fileDetail.Skus[1].Id, LockVersion: fileDetail.Skus[1].LockVersion, Name: "扩展包", PointsPrice: "25", Status: 2, Sort: 2},
			},
			RemovedSkus: []*cv1.DeleteRequest{
				{Id: fileDetail.Skus[0].Id, LockVersion: fileDetail.Skus[0].LockVersion},
			},
		})
		wantCode(t, err, xerr.CommerceDeleteForbidden)
		fileAfterRB, err := s.GetProduct(admin, &cv1.IDRequest{Id: multiFile.Id})
		require.NoError(t, err)
		require.Equal(t, "多规格资料", fileAfterRB.Product.Name)
		require.Len(t, fileAfterRB.Skus, 2)

		// 4. 多规格复制：保留全部有效 SKU 与 FILE 绑定，强制草稿且不复制卡密库存
		dupCard, err := s.DuplicateProduct(admin, &cv1.DuplicateProductRequest{
			Id: updatedCard.Product.Id, LockVersion: updatedCard.Product.LockVersion, NewName: "复制多规格卡密",
		})
		require.NoError(t, err)
		dupCardDetail, err := s.GetProduct(admin, &cv1.IDRequest{Id: dupCard.Id})
		require.NoError(t, err)
		require.EqualValues(t, model.ProductDraft, dupCardDetail.Product.Status)
		require.Len(t, dupCardDetail.Skus, 2)
		for _, sku := range dupCardDetail.Skus {
			require.Equal(t, "0", sku.AvailableStock)
			require.Equal(t, "1", sku.SaleRevision)
		}

		dupFile, err := s.DuplicateProduct(admin, &cv1.DuplicateProductRequest{
			Id: fileAfterRB.Product.Id, LockVersion: fileAfterRB.Product.LockVersion, NewName: "复制多规格资料",
		})
		require.NoError(t, err)
		dupFileDetail, err := s.GetProduct(admin, &cv1.IDRequest{Id: dupFile.Id})
		require.NoError(t, err)
		require.EqualValues(t, model.ProductDraft, dupFileDetail.Product.Status)
		require.Len(t, dupFileDetail.Skus, 2)
		require.NotEmpty(t, dupFileDetail.Skus[0].ProductAssetId)
		require.Equal(t, "synthetic.txt", dupFileDetail.Skus[0].ProductAssetName)
		require.Empty(t, dupFileDetail.Skus[1].ProductAssetId)
	})

	t.Run("BE-04_批量上下架_类目迁移与安全删除部分失败隔离", func(t *testing.T) {
		s := postgresUXServerWithProviders(t)
		admin7, admin9 := actor(7), actor(9)
		catSrc, err := s.SaveCategory(admin7, &cv1.SaveCategoryRequest{Name: "PG源类目", Status: 1})
		require.NoError(t, err)
		catDst, err := s.SaveCategory(admin7, &cv1.SaveCategoryRequest{Name: "PG目标类目", Status: 1})
		require.NoError(t, err)
		catDis, err := s.SaveCategory(admin7, &cv1.SaveCategoryRequest{Name: "PG停用类目", Status: 2})
		require.NoError(t, err)

		pCard, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{CategoryId: catSrc.Id, Code: "pg_b_card", Name: "批量卡密", DeliveryType: model.DeliveryCard})
		require.NoError(t, err)
		_, err = s.SaveSKU(admin7, &cv1.SaveSKURequest{ProductId: pCard.Id, Code: "pg_b_card_s1", Name: "档", PointsPrice: "10", Status: 1})
		require.NoError(t, err)

		pUnboundFile, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{CategoryId: catSrc.Id, Code: "pg_b_file", Name: "未绑文件", DeliveryType: model.DeliveryFile})
		require.NoError(t, err)
		_, err = s.SaveSKU(admin7, &cv1.SaveSKURequest{ProductId: pUnboundFile.Id, Code: "pg_b_file_s1", Name: "档", PointsPrice: "10", Status: 1})
		require.NoError(t, err)

		pDraftEmpty, err := s.SaveProduct(admin7, &cv1.SaveProductRequest{CategoryId: catSrc.Id, Code: "pg_b_empty", Name: "空草稿", DeliveryType: model.DeliveryCard})
		require.NoError(t, err)

		pOther, err := s.SaveProduct(admin9, &cv1.SaveProductRequest{CategoryId: catSrc.Id, Code: "pg_b_other", Name: "他人品", DeliveryType: model.DeliveryCard})
		require.NoError(t, err)

		// 1. 批量上架部分失败
		s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeSelf}}
		pubRes, err := s.BatchSetProductStatus(admin7, &cv1.BatchSetProductStatusRequest{
			Status: int32(model.ProductPublished),
			Items: []*cv1.BatchVersionedItem{
				{Id: pCard.Id, LockVersion: pCard.LockVersion},
				{Id: pUnboundFile.Id, LockVersion: pUnboundFile.LockVersion},
				{Id: pDraftEmpty.Id, LockVersion: "99"},
				{Id: pOther.Id, LockVersion: pOther.LockVersion},
			},
		})
		require.NoError(t, err)
		require.Equal(t, int32(1), pubRes.SucceededCount)
		require.Equal(t, int32(3), pubRes.FailedCount)
		require.Equal(t, []string{pCard.Id}, pubRes.SucceededIds)
		fm := failureMap(pubRes.Failures)
		assertSafeFailure(t, fm[pUnboundFile.Id], pUnboundFile.Id, xerr.CommerceFileUnavailable)
		assertSafeFailure(t, fm[pDraftEmpty.Id], pDraftEmpty.Id, xerr.CommerceConflict)
		assertSafeFailure(t, fm[pOther.Id], pOther.Id, xerr.CommerceNotFound)

		// 2. 批量迁移类目：停用类目预检整批拒绝，合法类目局部隔离
		_, err = s.BatchMoveProductCategory(admin7, &cv1.BatchMoveProductCategoryRequest{
			CategoryId: catDis.Id,
			Items:      []*cv1.BatchVersionedItem{{Id: pDraftEmpty.Id, LockVersion: pDraftEmpty.LockVersion}},
		})
		wantCode(t, err, xerr.CommerceNotFound)

		mvRes, err := s.BatchMoveProductCategory(admin7, &cv1.BatchMoveProductCategoryRequest{
			CategoryId: catDst.Id,
			Items: []*cv1.BatchVersionedItem{
				{Id: pCard.Id, LockVersion: "2"},
				{Id: pUnboundFile.Id, LockVersion: "99"},
			},
		})
		require.NoError(t, err)
		require.Equal(t, int32(1), mvRes.SucceededCount)
		require.Equal(t, int32(1), mvRes.FailedCount)
		require.Equal(t, []string{pCard.Id}, mvRes.SucceededIds)
		assertSafeFailure(t, mvRes.Failures[0], pUnboundFile.Id, xerr.CommerceConflict)

		// 3. 批量安全删除：已上架、含有效SKU草稿、版本冲突均拒删，空草稿软删成功
		delRes, err := s.BatchDeleteProducts(admin7, &cv1.BatchDeleteProductsRequest{
			Items: []*cv1.BatchVersionedItem{
				{Id: pDraftEmpty.Id, LockVersion: pDraftEmpty.LockVersion},
				{Id: pCard.Id, LockVersion: "3"},
				{Id: pUnboundFile.Id, LockVersion: pUnboundFile.LockVersion},
				{Id: pOther.Id, LockVersion: pOther.LockVersion},
			},
		})
		require.NoError(t, err)
		require.Equal(t, int32(1), delRes.SucceededCount)
		require.Equal(t, int32(3), delRes.FailedCount)
		require.Equal(t, []string{pDraftEmpty.Id}, delRes.SucceededIds)
		delFM := failureMap(delRes.Failures)
		assertSafeFailure(t, delFM[pCard.Id], pCard.Id, xerr.CommerceDeleteForbidden)
		assertSafeFailure(t, delFM[pUnboundFile.Id], pUnboundFile.Id, xerr.CommerceDeleteForbidden)
		assertSafeFailure(t, delFM[pOther.Id], pOther.Id, xerr.CommerceNotFound)

		var deletedRow model.Product
		require.NoError(t, s.db.WithContext(admin7).Table("blade_commerce_product").Where("tenant_id = ? AND id = ?", "shop", pDraftEmpty.Id).Take(&deletedRow).Error)
		require.EqualValues(t, 1, deletedRow.IsDeleted)
		require.EqualValues(t, 2, deletedRow.LockVersion)
	})
}

func productIDs(records []*cv1.Product) []string {
	out := make([]string, 0, len(records))
	for _, r := range records {
		out = append(out, r.GetId())
	}
	return out
}
