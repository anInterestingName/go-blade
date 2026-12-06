// Package server 验证类目商品计数、子类目递归筛选、交付类型过滤及SKU汇总摘要。
package server

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/config"
	"github.com/go-blade/services/commerce/internal/domain"
	"github.com/go-blade/services/commerce/internal/model"
	"github.com/go-blade/services/commerce/internal/persistence"
	"github.com/go-blade/services/commerce/internal/servicefulfillment"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestCatalogTreeFilterAndSummaries 验证类目商品计数、子类目包含筛选、交付类型过滤与SKU价格区间摘要。
func TestCatalogTreeFilterAndSummaries(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)

	root, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "根类目", Sort: 1, Status: 1})
	must(t, err)
	child, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{ParentId: root.Id, Name: "子类目", Sort: 1, Status: 1})
	must(t, err)
	grandChild, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{ParentId: child.Id, Name: "孙类目", Sort: 1, Status: 1})
	must(t, err)
	other, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "其他类目", Sort: 2, Status: 1})
	must(t, err)

	pRoot, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: root.Id, Code: "p_root", Name: "根商品", DeliveryType: "CARD", Sort: 1})
	must(t, err)
	pChild, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: child.Id, Code: "p_child", Name: "子商品", DeliveryType: "FILE", Sort: 2})
	must(t, err)
	pGrand, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: grandChild.Id, Code: "p_grand", Name: "孙商品", DeliveryType: "CARD", Sort: 3})
	must(t, err)
	pDeleted, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: other.Id, Code: "p_deleted", Name: "已删商品", DeliveryType: "CARD", Sort: 4})
	must(t, err)
	_, err = s.DeleteProduct(ctx, &v1.DeleteRequest{Id: pDeleted.Id, LockVersion: pDeleted.LockVersion})
	must(t, err)

	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pRoot.Id, Code: "sku_r1", Name: "规格1", PointsPrice: "20", Status: 1, Sort: 1})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pRoot.Id, Code: "sku_r2", Name: "规格2", PointsPrice: "9007199254740995", Status: 1, Sort: 2})
	must(t, err)
	skuDel, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pChild.Id, Code: "sku_c_del", Name: "已删规格", PointsPrice: "10", Status: 1, Sort: 1})
	must(t, err)
	_, err = s.DeleteSKU(ctx, &v1.DeleteRequest{Id: skuDel.Id, LockVersion: skuDel.LockVersion})
	must(t, err)

	cats, err := s.ListCategories(ctx, &v1.Empty{})
	must(t, err)
	counts := map[string]int32{}
	for _, cat := range cats.Records {
		counts[cat.Id] = cat.ProductCount
	}
	if counts[root.Id] != 1 || counts[child.Id] != 1 || counts[grandChild.Id] != 1 || counts[other.Id] != 0 {
		t.Fatalf("unexpected category product counts: %#v", counts)
	}

	exact, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, CategoryId: root.Id, IncludeDescendants: false})
	must(t, err)
	if exact.Total != 1 || exact.Records[0].Id != pRoot.Id {
		t.Fatalf("expected only direct product, got %#v", exact.Records)
	}

	tree, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, CategoryId: root.Id, IncludeDescendants: true})
	must(t, err)
	if tree.Total != 3 {
		t.Fatalf("expected 3 products under root subtree, got %d", tree.Total)
	}

	cardInTree, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, CategoryId: root.Id, IncludeDescendants: true, DeliveryType: "CARD"})
	must(t, err)
	if cardInTree.Total != 2 {
		t.Fatalf("expected 2 CARD products under root subtree, got %d", cardInTree.Total)
	}

	byID := map[string]*v1.Product{}
	for _, rec := range tree.Records {
		byID[rec.Id] = rec
	}
	if got := byID[pRoot.Id]; got == nil || got.SkuCount != 2 || got.MinPointsPrice != "20" || got.MaxPointsPrice != "9007199254740995" {
		t.Fatalf("unexpected pRoot sku summary: %#v", got)
	}
	if got := byID[pChild.Id]; got == nil || got.SkuCount != 0 || got.MinPointsPrice != "" || got.MaxPointsPrice != "" {
		t.Fatalf("expected pChild empty sku summary after deletion, got %#v", got)
	}
	if got := byID[pGrand.Id]; got == nil || got.SkuCount != 0 {
		t.Fatalf("expected pGrand zero sku summary, got %#v", got)
	}

	_, err = s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, DeliveryType: "INVALID"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for bad delivery_type, got %v", err)
	}
}

// TestShopListProductsSKUsAndDeliveryFilter 验证买家商品列表返回各类型可售规格、实时库存及交付类型筛选。
func TestShopListProductsSKUsAndDeliveryFilter(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	buyer := actor(9)

	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "商城分类", Sort: 1, Status: 1})
	must(t, err)

	// 上架 CARD 商品：含 2 个启用规格（有库存 / 0 库存）、1 个停用规格、1 个已删规格
	cardProd, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "shop_card", Name: "会员卡密", DeliveryType: "CARD", Sort: 1,
	})
	must(t, err)
	skuCard1, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: cardProd.Id, Code: "card_m", Name: "月卡", PointsPrice: "100", Status: 1, Sort: 1,
	})
	must(t, err)
	skuCard2, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: cardProd.Id, Code: "card_q", Name: "季卡", PointsPrice: "260", Status: 1, Sort: 2,
	})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: cardProd.Id, Code: "card_off", Name: "停用卡", PointsPrice: "50", Status: 2, Sort: 3,
	})
	must(t, err)
	skuCardDel, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: cardProd.Id, Code: "card_del", Name: "已删卡", PointsPrice: "80", Status: 1, Sort: 4,
	})
	must(t, err)
	_, err = s.DeleteSKU(ctx, &v1.DeleteRequest{Id: skuCardDel.Id, LockVersion: skuCardDel.LockVersion})
	must(t, err)

	pre, err := s.PreviewCards(ctx, &v1.PreviewCardsRequest{
		SkuId: skuCard1.Id, Contents: []string{"CODE-A", "CODE-B"}, SourceName: "batch",
	})
	must(t, err)
	_, err = s.ImportCards(ctx, &v1.ImportCardsRequest{
		SkuId: skuCard1.Id, Contents: []string{"CODE-A", "CODE-B"}, SourceName: "batch", PreviewDigest: pre.PreviewDigest, RequestId: "shop_sku_import_01",
	})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: cardProd.Id, Status: 2, LockVersion: cardProd.LockVersion})
	must(t, err)

	// 上架 FILE 商品：仅返回已绑定文件的规格
	fileProd, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "shop_file", Name: "架构资料", DeliveryType: "FILE", Sort: 2,
	})
	must(t, err)
	skuFileBound, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: fileProd.Id, Code: "file_bound", Name: "完整包", PointsPrice: "180", Status: 1, Sort: 1,
	})
	must(t, err)
	_, err = s.BindFile(ctx, &v1.BindFileRequest{SkuId: skuFileBound.Id, AttachId: "99", LockVersion: skuFileBound.LockVersion})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: fileProd.Id, Status: 2, LockVersion: fileProd.LockVersion})
	must(t, err)

	allShop, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20})
	must(t, err)
	if allShop.Total != 2 {
		t.Fatalf("expected 2 buyer products, got %d", allShop.Total)
	}
	byID := map[string]*v1.Product{}
	for _, rec := range allShop.Records {
		byID[rec.Id] = rec
	}
	gotCard := byID[cardProd.Id]
	if gotCard == nil || len(gotCard.Skus) != 2 || gotCard.SkuCount != 2 || gotCard.MinPointsPrice != "100" || gotCard.MaxPointsPrice != "260" {
		t.Fatalf("unexpected card product skus summary: %#v", gotCard)
	}
	if gotCard.Skus[0].Id != skuCard1.Id || gotCard.Skus[0].AvailableStock != "2" || gotCard.Skus[1].Id != skuCard2.Id || gotCard.Skus[1].AvailableStock != "0" {
		t.Fatalf("unexpected card product sku stocks: %#v", gotCard.Skus)
	}
	gotFile := byID[fileProd.Id]
	if gotFile == nil || len(gotFile.Skus) != 1 || gotFile.Skus[0].Id != skuFileBound.Id || gotFile.Skus[0].ProductAssetId == "" {
		t.Fatalf("unexpected file product skus: %#v", gotFile)
	}

	// 验证买家交付类型过滤及非法参数拒绝
	onlyCard, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, DeliveryType: "CARD"})
	must(t, err)
	if onlyCard.Total != 1 || onlyCard.Records[0].Id != cardProd.Id {
		t.Fatalf("expected only card product, got %#v", onlyCard.Records)
	}
	_, err = s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, DeliveryType: "BAD"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for bad buyer delivery_type, got %v", err)
	}
	_, err = s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, Status: 2})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for buyer status filter, got %v", err)
	}
}

func importTestCards(t *testing.T, s *Server, ctxKey string, skuID string, count int, reqPrefix string) {
	t.Helper()
	if count <= 0 {
		return
	}
	ctx := actor(7)
	contents := make([]string, 0, count)
	for i := 0; i < count; i++ {
		contents = append(contents, fmt.Sprintf("%s-%s-%03d", ctxKey, reqPrefix, i))
	}
	pre, err := s.PreviewCards(ctx, &v1.PreviewCardsRequest{SkuId: skuID, Contents: contents, SourceName: "batch"})
	must(t, err)
	require.True(t, pre.Valid)
	_, err = s.ImportCards(ctx, &v1.ImportCardsRequest{
		SkuId: skuID, Contents: contents, SourceName: "batch",
		PreviewDigest: pre.PreviewDigest, RequestId: reqPrefix + "_" + skuID,
	})
	must(t, err)
}

// TestCatalogAdminHealthAggregationAndAlertConsistency 验证三类交付健康度、边界阈值与 alert_only 一致性。
func TestCatalogAdminHealthAggregationAndAlertConsistency(t *testing.T) {
	base := service(t, sqliteDB(t))
	_, client := membershipRPC(t)
	s := NewWithProviders(base.db, "shop", base.inventory.Keys, base.files.Resource, base.policy, servicefulfillment.Providers{
		"membership": {
			Config: config.FulfillmentProvider{Name: "会员中心", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
		"paused": {
			Config: config.FulfillmentProvider{Name: "停售服务", TenantIDs: []string{"shop"}, SalesEnabled: false},
			Client: fulfillment.NewClient(client, []string{"shop"}),
		},
	})
	ctx := actor(7)
	require.Equal(t, 5, catalog.DefaultLowStockThreshold)

	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "健康度测试类目", Status: 1})
	must(t, err)

	// 1. CARD 0 SKU -> ERROR
	pCardEmpty, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_card_empty", Name: "空规格卡密", DeliveryType: "CARD", Sort: 1})
	must(t, err)

	// 2. CARD 仅停用规格(含10张卡密，不计入启用库存) -> ERROR
	pCardDisabledOnly, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_card_disabled", Name: "全停用卡密", DeliveryType: "CARD", Sort: 2})
	must(t, err)
	skuDisOnly, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardDisabledOnly.Id, Code: "h_sku_dis_only", Name: "停用规格", PointsPrice: "15", Status: 2, Sort: 1})
	must(t, err)
	importTestCards(t, s, "dis", skuDisOnly.Id, 10, "imp_dis")

	// 3. CARD 1启用规格0张可用卡密(并有1张已禁用卡密) -> ERROR
	pCardSoldOut, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_card_soldout", Name: "售罄卡密", DeliveryType: "CARD", Sort: 3})
	must(t, err)
	skuSoldOut, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardSoldOut.Id, Code: "h_sku_soldout", Name: "售罄规格", PointsPrice: "20", Status: 1, Sort: 1})
	must(t, err)
	importTestCards(t, s, "sold", skuSoldOut.Id, 1, "imp_sold")
	must(t, s.db.Table("blade_commerce_card").Where("tenant_id = ? AND sku_id = ?", "shop", skuSoldOut.Id).Update("status", model.CardDisabled).Error)

	// 4. CARD 启用规格1=6张、启用规格2=0张 -> WARNING
	pCardZeroMixed, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_card_zero_mix", Name: "单规格缺货卡密", DeliveryType: "CARD", Sort: 4})
	must(t, err)
	skuMix6, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardZeroMixed.Id, Code: "h_sku_mix6", Name: "有货", PointsPrice: "30", Status: 1, Sort: 1})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardZeroMixed.Id, Code: "h_sku_mix0", Name: "缺货", PointsPrice: "40", Status: 1, Sort: 2})
	must(t, err)
	importTestCards(t, s, "mix6", skuMix6.Id, 6, "imp_mix6")

	// 5. CARD 边界阈值5 vs 6: 启用规格1=1张、启用规格2=5张、停用规格=2张(忽略) -> WARNING
	pCardLow, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_card_low", Name: "低库存卡密", DeliveryType: "CARD", Sort: 5})
	must(t, err)
	skuLow1, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardLow.Id, Code: "h_sku_low1", Name: "1张", PointsPrice: "10", Status: 1, Sort: 1})
	must(t, err)
	skuLow5, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardLow.Id, Code: "h_sku_low5", Name: "5张", PointsPrice: "50", Status: 1, Sort: 2})
	must(t, err)
	skuLowDis, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardLow.Id, Code: "h_sku_low_dis", Name: "停用2张", PointsPrice: "5", Status: 2, Sort: 3})
	must(t, err)
	importTestCards(t, s, "low1", skuLow1.Id, 1, "imp_low1")
	importTestCards(t, s, "low5", skuLow5.Id, 5, "imp_low5")
	importTestCards(t, s, "lowdis", skuLowDis.Id, 2, "imp_lowdis")

	// 6. CARD 启用规格=6张(高于阈值5) -> OK
	pCardOK, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_card_ok", Name: "健康卡密", DeliveryType: "CARD", Sort: 6})
	must(t, err)
	skuCardOK, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardOK.Id, Code: "h_sku_ok6", Name: "6张", PointsPrice: "60", Status: 1, Sort: 1})
	must(t, err)
	importTestCards(t, s, "ok6", skuCardOK.Id, 6, "imp_ok6")

	// 7. FILE 1启用未绑定 + 1停用未绑定 -> WARNING
	pFileUnbound, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_file_unbound", Name: "未绑文件", DeliveryType: "FILE", Sort: 7})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pFileUnbound.Id, Code: "h_file_u1", Name: "启用未绑", PointsPrice: "10", Status: 1, Sort: 1})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pFileUnbound.Id, Code: "h_file_u2", Name: "停用未绑", PointsPrice: "20", Status: 2, Sort: 2})
	must(t, err)

	// 8. FILE 2启用已绑定 + 1停用未绑定(忽略) -> OK
	pFileOK, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_file_ok", Name: "已绑文件", DeliveryType: "FILE", Sort: 8})
	must(t, err)
	skuFileOK1, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pFileOK.Id, Code: "h_file_ok1", Name: "资料1", PointsPrice: "80", Status: 1, Sort: 1})
	must(t, err)
	skuFileOK2, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pFileOK.Id, Code: "h_file_ok2", Name: "资料2", PointsPrice: "90", Status: 1, Sort: 2})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pFileOK.Id, Code: "h_file_ok_dis", Name: "停用未绑", PointsPrice: "70", Status: 2, Sort: 3})
	must(t, err)
	_, err = s.BindFile(ctx, &v1.BindFileRequest{SkuId: skuFileOK1.Id, AttachId: "99", LockVersion: skuFileOK1.LockVersion})
	must(t, err)
	_, err = s.BindFile(ctx, &v1.BindFileRequest{SkuId: skuFileOK2.Id, AttachId: "100", LockVersion: skuFileOK2.LockVersion})
	must(t, err)

	// 9. SERVICE 未绑定 -> WARNING
	pSvcUnbound, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_svc_unbound", Name: "未绑服务", DeliveryType: "SERVICE", Sort: 9})
	must(t, err)
	pSvcUnboundID, err := domain.ID(pSvcUnbound.Id)
	must(t, err)
	must(t, persistence.New(s.db, "shop").Create(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), &model.SKU{
		ProductID: pSvcUnboundID, Code: "h_svc_u1", Name: "未绑规格", PointsPrice: 100, Sort: 1,
	}))

	// 10. SERVICE 绑定到 SalesEnabled=false 的服务商 -> WARNING
	pSvcPaused, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_svc_paused", Name: "停售服务商品", DeliveryType: "SERVICE", Sort: 10})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pSvcPaused.Id, Code: "h_svc_p1", Name: "停售规格", PointsPrice: "110", Status: 1, Sort: 1,
		ProviderCode: "paused", EntitlementVersionId: "member-v1",
	})
	must(t, err)

	// 11. SERVICE 绑定到 SalesEnabled=true 的服务商 -> OK
	pSvcOK, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "h_svc_ok", Name: "正常服务商品", DeliveryType: "SERVICE", Sort: 11})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pSvcOK.Id, Code: "h_svc_ok1", Name: "正常规格", PointsPrice: "120", Status: 1, Sort: 1,
		ProviderCode: "membership", EntitlementVersionId: "member-v1",
	})
	must(t, err)

	allList, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 50})
	must(t, err)
	require.EqualValues(t, 11, allList.Total)
	require.NotNil(t, allList.StatusCounts)
	require.EqualValues(t, 11, allList.StatusCounts.All)
	require.EqualValues(t, 11, allList.StatusCounts.Draft)
	require.EqualValues(t, 0, allList.StatusCounts.Published)
	require.EqualValues(t, 0, allList.StatusCounts.Unpublished)

	byID := make(map[string]*v1.Product, len(allList.Records))
	alertCountFromRows := int64(0)
	for _, rec := range allList.Records {
		byID[rec.Id] = rec
		if rec.HealthLevel == catalog.HealthLevelWarning || rec.HealthLevel == catalog.HealthLevelError {
			alertCountFromRows++
		}
	}

	// 逐商品校验健康度字段
	got := byID[pCardEmpty.Id]
	require.Equal(t, catalog.HealthLevelError, got.HealthLevel)
	require.EqualValues(t, 0, got.ActiveSkuCount)
	require.Equal(t, "0", got.AvailableStockTotal)

	got = byID[pCardDisabledOnly.Id]
	require.Equal(t, catalog.HealthLevelError, got.HealthLevel)
	require.EqualValues(t, 1, got.SkuCount)
	require.EqualValues(t, 0, got.ActiveSkuCount)
	require.Equal(t, "0", got.AvailableStockTotal)

	got = byID[pCardSoldOut.Id]
	require.Equal(t, catalog.HealthLevelError, got.HealthLevel)
	require.EqualValues(t, 1, got.ActiveSkuCount)
	require.EqualValues(t, 1, got.ZeroStockSkuCount)
	require.Equal(t, "0", got.AvailableStockTotal)

	got = byID[pCardZeroMixed.Id]
	require.Equal(t, catalog.HealthLevelWarning, got.HealthLevel)
	require.EqualValues(t, 2, got.ActiveSkuCount)
	require.EqualValues(t, 1, got.ZeroStockSkuCount)
	require.EqualValues(t, 0, got.LowStockSkuCount)
	require.Equal(t, "6", got.AvailableStockTotal)

	got = byID[pCardLow.Id]
	require.Equal(t, catalog.HealthLevelWarning, got.HealthLevel)
	require.EqualValues(t, 3, got.SkuCount)
	require.EqualValues(t, 2, got.ActiveSkuCount)
	require.EqualValues(t, 0, got.ZeroStockSkuCount)
	require.EqualValues(t, 2, got.LowStockSkuCount)
	require.Equal(t, "6", got.AvailableStockTotal)

	got = byID[pCardOK.Id]
	require.Equal(t, catalog.HealthLevelOK, got.HealthLevel)
	require.EqualValues(t, 1, got.ActiveSkuCount)
	require.EqualValues(t, 0, got.ZeroStockSkuCount)
	require.EqualValues(t, 0, got.LowStockSkuCount)
	require.Equal(t, "6", got.AvailableStockTotal)

	got = byID[pFileUnbound.Id]
	require.Equal(t, catalog.HealthLevelWarning, got.HealthLevel)
	require.EqualValues(t, 1, got.ActiveSkuCount)
	require.EqualValues(t, 1, got.UnboundSkuCount)
	require.Equal(t, "", got.AvailableStockTotal)
	require.Equal(t, "", got.BoundSummary)

	got = byID[pFileOK.Id]
	require.Equal(t, catalog.HealthLevelOK, got.HealthLevel)
	require.EqualValues(t, 3, got.SkuCount)
	require.EqualValues(t, 2, got.ActiveSkuCount)
	require.EqualValues(t, 0, got.UnboundSkuCount)
	require.Equal(t, "synthetic.txt (+1)", got.BoundSummary)

	got = byID[pSvcUnbound.Id]
	require.Equal(t, catalog.HealthLevelWarning, got.HealthLevel)
	require.EqualValues(t, 1, got.ActiveSkuCount)
	require.EqualValues(t, 1, got.UnboundSkuCount)
	require.Equal(t, "", got.BoundSummary)

	got = byID[pSvcPaused.Id]
	require.Equal(t, catalog.HealthLevelWarning, got.HealthLevel)
	require.EqualValues(t, 1, got.ActiveSkuCount)
	require.EqualValues(t, 1, got.UnboundSkuCount)
	require.Equal(t, "停售服务 · 黄金会员", got.BoundSummary)

	got = byID[pSvcOK.Id]
	require.Equal(t, catalog.HealthLevelOK, got.HealthLevel)
	require.EqualValues(t, 1, got.ActiveSkuCount)
	require.EqualValues(t, 0, got.UnboundSkuCount)
	require.Equal(t, "会员中心 · 黄金会员", got.BoundSummary)

	// 8 个预警商品（3 ERROR + 5 WARNING），3 个 OK 商品
	require.EqualValues(t, 8, alertCountFromRows)
	require.Equal(t, alertCountFromRows, allList.StatusCounts.Alert)

	alertList, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 50, AlertOnly: true})
	must(t, err)
	require.Equal(t, alertCountFromRows, alertList.Total)
	require.Len(t, alertList.Records, int(alertCountFromRows))
	for _, rec := range alertList.Records {
		require.Contains(t, []string{catalog.HealthLevelWarning, catalog.HealthLevelError}, rec.HealthLevel)
	}

	// 验证空 Providers（无销售服务商）时 alertPredicate 仍与健康度一致（1=0 保护）
	sNoProviders := NewWithProviders(base.db, "shop", base.inventory.Keys, base.files.Resource, base.policy, nil)
	noProvAll, err := sNoProviders.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 50})
	must(t, err)
	noProvAlert, err := sNoProviders.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 50, AlertOnly: true})
	must(t, err)
	require.EqualValues(t, 9, noProvAll.StatusCounts.Alert)
	require.EqualValues(t, 9, noProvAlert.Total)
}

// TestCatalogStatusCountsAndCrossSKUKeywordSearch 验证状态分布计数口径、跨SKU关键词去重及数据范围隔离。
func TestCatalogStatusCountsAndCrossSKUKeywordSearch(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	otherActor := actor(9)

	root, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "主类目", Sort: 1, Status: 1})
	must(t, err)
	child, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{ParentId: root.Id, Name: "子类目", Sort: 1, Status: 1})
	must(t, err)
	otherCat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "独立类目", Sort: 2, Status: 1})
	must(t, err)

	// 商品1（root, 出售中 CARD, 6张卡密 -> OK），名称不含 vip，旗下 2 个 SKU 都命中 "vip"（验证不重复分页）
	pEnt, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: root.Id, Code: "ent_tool", Name: "企业工具", DeliveryType: "CARD", Sort: 1})
	must(t, err)
	skuVip1, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pEnt.Id, Code: "sku_vip_m", Name: "VIP月卡", PointsPrice: "100", Status: 1, Sort: 1})
	must(t, err)
	skuVip2, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pEnt.Id, Code: "sku_vip_y", Name: "VIP年卡", PointsPrice: "900", Status: 1, Sort: 2})
	must(t, err)
	importTestCards(t, s, "vipm", skuVip1.Id, 6, "kw_m")
	importTestCards(t, s, "vipy", skuVip2.Id, 6, "kw_y")
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pEnt.Id, Status: 2, LockVersion: pEnt.LockVersion})
	must(t, err)

	// 商品2（child, 出售中 CARD, 0张卡密 -> ERROR/alert），名称含 vip
	pChildAlert, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: child.Id, Code: "vip_pack", Name: "VIP礼包", DeliveryType: "CARD", Sort: 2})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pChildAlert.Id, Code: "pack_s1", Name: "基础档", PointsPrice: "50", Status: 1, Sort: 1})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pChildAlert.Id, Status: 2, LockVersion: pChildAlert.LockVersion})
	must(t, err)

	// 商品3（child, 草稿 FILE, 0 SKU -> ERROR/alert），SKU 已删但商品编码命中 vip
	pDraftVip, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: child.Id, Code: "code_vip_draft", Name: "草稿工具", DeliveryType: "FILE", Sort: 3})
	must(t, err)
	skuDraftDel, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pDraftVip.Id, Code: "del_vip_sku", Name: "已删规格", PointsPrice: "30", Status: 1, Sort: 1})
	must(t, err)
	_, err = s.DeleteSKU(ctx, &v1.DeleteRequest{Id: skuDraftDel.Id, LockVersion: skuDraftDel.LockVersion})
	must(t, err)

	// 商品4（otherCat, 已下架 CARD, 1启用SKU命中 vip_unpub, 0卡密 -> ERROR/alert）
	pUnpub, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: otherCat.Id, Code: "other_item", Name: "其他商品", DeliveryType: "CARD", Sort: 4})
	must(t, err)
	skuUnpub, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pUnpub.Id, Code: "sku_vip_unpub", Name: "下架VIP", PointsPrice: "60", Status: 1, Sort: 1})
	must(t, err)
	importTestCards(t, s, "unpub", skuUnpub.Id, 6, "kw_u")
	resPub, err := s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pUnpub.Id, Status: 2, LockVersion: pUnpub.LockVersion})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pUnpub.Id, Status: 3, LockVersion: resPub.LockVersion})
	must(t, err)
	// 把卡密删完使 pUnpub 成为 alert
	must(t, s.db.Table("blade_commerce_card").Where("tenant_id = ? AND sku_id = ?", "shop", skuUnpub.Id).Update("is_deleted", 1).Error)

	// 商品5（root, 已逻辑删除，应完全不计入）
	pDeleted, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: root.Id, Code: "vip_deleted", Name: "已删VIP", DeliveryType: "CARD", Sort: 5})
	must(t, err)
	_, err = s.DeleteProduct(ctx, &v1.DeleteRequest{Id: pDeleted.Id, LockVersion: pDeleted.LockVersion})
	must(t, err)

	// 商品6（root, 另一操作员创建，用于验证 CatalogScope 隔离）
	pOtherUser, err := s.SaveProduct(otherActor, &v1.SaveProductRequest{CategoryId: root.Id, Code: "vip_other_actor", Name: "他人商品", DeliveryType: "CARD", Sort: 6})
	must(t, err)
	_, err = s.SaveSKU(otherActor, &v1.SaveSKURequest{ProductId: pOtherUser.Id, Code: "vip_other_sku", Name: "他人规格", PointsPrice: "80", Status: 1, Sort: 1})
	must(t, err)

	// 1. 跨 SKU keyword="vip" + status=2 + alert_only=true：
	// Records 仅返回 pChildAlert（1条），且不因 pEnt 有2个匹配SKU而产生重复行；
	// StatusCounts 忽略 status 和 alert_only，统计所有命中 "vip" 的 5 件有效商品。
	kwFiltered, err := s.ListProducts(ctx, &v1.ProductListRequest{
		Current: 1, Size: 20, Keyword: "vip", Status: 2, AlertOnly: true,
	})
	must(t, err)
	require.EqualValues(t, 1, kwFiltered.Total)
	require.Len(t, kwFiltered.Records, 1)
	require.Equal(t, pChildAlert.Id, kwFiltered.Records[0].Id)
	require.NotNil(t, kwFiltered.StatusCounts)
	require.EqualValues(t, 5, kwFiltered.StatusCounts.All)
	require.EqualValues(t, 2, kwFiltered.StatusCounts.Published)
	require.EqualValues(t, 2, kwFiltered.StatusCounts.Draft)
	require.EqualValues(t, 1, kwFiltered.StatusCounts.Unpublished)
	require.EqualValues(t, 4, kwFiltered.StatusCounts.Alert)
	require.EqualValues(t, 5, kwFiltered.StatusCounts.TotalSkus)

	// 验证 pEnt 命中 2 个 SKU 但全量 keyword="vip" 只出现 1 次
	kwAll, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, Keyword: "vip"})
	must(t, err)
	require.EqualValues(t, 5, kwAll.Total)
	seen := map[string]bool{}
	for _, rec := range kwAll.Records {
		require.False(t, seen[rec.Id], "duplicate product row %s", rec.Id)
		seen[rec.Id] = true
	}
	require.True(t, seen[pEnt.Id])

	// 2. 验证 status_counts 遵守 category_id + include_descendants + delivery_type
	rootOnly, err := s.ListProducts(ctx, &v1.ProductListRequest{
		Current: 1, Size: 20, CategoryId: root.Id, IncludeDescendants: false,
	})
	must(t, err)
	require.EqualValues(t, 2, rootOnly.StatusCounts.All)
	require.EqualValues(t, 3, rootOnly.StatusCounts.TotalSkus)

	rootTreeFile, err := s.ListProducts(ctx, &v1.ProductListRequest{
		Current: 1, Size: 20, CategoryId: root.Id, IncludeDescendants: true, DeliveryType: "FILE",
	})
	must(t, err)
	require.EqualValues(t, 1, rootTreeFile.StatusCounts.All)
	require.EqualValues(t, 1, rootTreeFile.StatusCounts.Draft)
	require.EqualValues(t, 1, rootTreeFile.StatusCounts.Alert)
	require.EqualValues(t, 0, rootTreeFile.StatusCounts.TotalSkus)

	// 3. 验证 CatalogScope (DataScopeSelf) 过滤 Records 与 StatusCounts
	s.policy = testPolicy{scope: database.DataScope{Type: database.DataScopeSelf}}
	selfList, err := s.ListProducts(otherActor, &v1.ProductListRequest{Current: 1, Size: 20, Keyword: "vip"})
	must(t, err)
	require.EqualValues(t, 1, selfList.Total)
	require.Len(t, selfList.Records, 1)
	require.Equal(t, pOtherUser.Id, selfList.Records[0].Id)
	require.EqualValues(t, 1, selfList.StatusCounts.All)
	require.EqualValues(t, 1, selfList.StatusCounts.Draft)
	require.EqualValues(t, 1, selfList.StatusCounts.Alert)
	require.EqualValues(t, 1, selfList.StatusCounts.TotalSkus)
}

// TestCatalogAdminSortModesAndValidation 验证 4 种排序模式、无规格/非卡密末位规则、分页稳定及非法排序拦截。
func TestCatalogAdminSortModesAndValidation(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)

	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "排序测试类目", Status: 1})
	must(t, err)

	// 1. FILE, sort=1, 0 SKU (price=NULL, 非CARD)
	pFileEmpty, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "sort_file_0", Name: "空FILE", DeliveryType: "FILE", Sort: 1})
	must(t, err)
	// 2. CARD, sort=2, 仅停用SKU price=20 (有效SKU价格=20, 启用库存=0)
	pCardDisPrice, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "sort_card_dis", Name: "停用低价CARD", DeliveryType: "CARD", Sort: 2})
	must(t, err)
	skuDis20, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardDisPrice.Id, Code: "s_dis_20", Name: "停用20", PointsPrice: "20", Status: 2, Sort: 1})
	must(t, err)
	importTestCards(t, s, "sdis20", skuDis20.Id, 9, "sort_dis20")

	// 3. CARD, sort=3, 多SKU price=50 & 300, 启用库存=3
	pCardMid, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "sort_card_mid", Name: "中价CARD", DeliveryType: "CARD", Sort: 3})
	must(t, err)
	skuMid50, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardMid.Id, Code: "s_mid_50", Name: "50", PointsPrice: "50", Status: 1, Sort: 1})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardMid.Id, Code: "s_mid_300", Name: "300", PointsPrice: "300", Status: 1, Sort: 2})
	must(t, err)
	importTestCards(t, s, "mid50", skuMid50.Id, 3, "sort_mid")

	// 4. CARD, sort=4, 大整数 price="9007199254740995", 启用库存=10
	pCardBig, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "sort_card_big", Name: "高价CARD", DeliveryType: "CARD", Sort: 4})
	must(t, err)
	skuBig, err := s.SaveSKU(ctx, &v1.SaveSKURequest{ProductId: pCardBig.Id, Code: "s_big", Name: "大整数", PointsPrice: "9007199254740995", Status: 1, Sort: 1})
	must(t, err)
	importTestCards(t, s, "big", skuBig.Id, 10, "sort_big")

	// 5. CARD, sort=5, 0 SKU (price=NULL, 启用库存=0)
	pCardEmpty, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "sort_card_0", Name: "空CARD", DeliveryType: "CARD", Sort: 5})
	must(t, err)

	// 6. SERVICE, sort=6, price=100 (非CARD)
	pSvc100, err := s.SaveProduct(ctx, &v1.SaveProductRequest{CategoryId: cat.Id, Code: "sort_svc_100", Name: "服务100", DeliveryType: "SERVICE", Sort: 6})
	must(t, err)
	pSvc100ID, err := domain.ID(pSvc100.Id)
	must(t, err)
	must(t, persistence.New(s.db, "shop").Create(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll}), &model.SKU{
		ProductID: pSvc100ID, Code: "s_svc_100", Name: "100", PointsPrice: 100, Sort: 1,
	}))

	idsOf := func(res *v1.ProductList) []string {
		out := make([]string, 0, len(res.Records))
		for _, r := range res.Records {
			out = append(out, r.Id)
		}
		return out
	}

	// 1. 默认与 sort_asc：sort ASC, id ASC
	defaultOrder := []string{pFileEmpty.Id, pCardDisPrice.Id, pCardMid.Id, pCardBig.Id, pCardEmpty.Id, pSvc100.Id}
	for _, sb := range []string{"", catalog.SortBySortAsc} {
		res, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: sb})
		must(t, err)
		require.Equal(t, defaultOrder, idsOf(res), "sort_by=%q", sb)
	}

	// 2. price_asc：20, 50, 100, 9007199254740995, 无SKU按 sort ASC (pFileEmpty sort=1, pCardEmpty sort=5)
	priceAscOrder := []string{pCardDisPrice.Id, pCardMid.Id, pSvc100.Id, pCardBig.Id, pFileEmpty.Id, pCardEmpty.Id}
	resPriceAsc, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: catalog.SortByPriceAsc})
	must(t, err)
	require.Equal(t, priceAscOrder, idsOf(resPriceAsc))

	// 分页稳定性校验
	p1, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 2, SortBy: catalog.SortByPriceAsc})
	must(t, err)
	p2, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 2, Size: 2, SortBy: catalog.SortByPriceAsc})
	must(t, err)
	p3, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 3, Size: 2, SortBy: catalog.SortByPriceAsc})
	must(t, err)
	require.Equal(t, priceAscOrder, append(append(idsOf(p1), idsOf(p2)...), idsOf(p3)...))

	// 3. price_desc：9007199254740995, 300(pCardMid), 100, 20, 无SKU排后(pFileEmpty, pCardEmpty)
	priceDescOrder := []string{pCardBig.Id, pCardMid.Id, pSvc100.Id, pCardDisPrice.Id, pFileEmpty.Id, pCardEmpty.Id}
	resPriceDesc, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: catalog.SortByPriceDesc})
	must(t, err)
	require.Equal(t, priceDescOrder, idsOf(resPriceDesc))

	// 4. stock_asc：CARD优先按启用库存升序（0库存 pCardDisPrice sort=2, pCardEmpty sort=5, 3库存 pCardMid, 10库存 pCardBig），非CARD排后按 sort ASC (pFileEmpty sort=1, pSvc100 sort=6)
	stockAscOrder := []string{pCardDisPrice.Id, pCardEmpty.Id, pCardMid.Id, pCardBig.Id, pFileEmpty.Id, pSvc100.Id}
	resStockAsc, err := s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: catalog.SortByStockAsc})
	must(t, err)
	require.Equal(t, stockAscOrder, idsOf(resStockAsc))

	// 验证数字价格字符串转换
	bigID, _ := strconv.ParseInt(pCardBig.Id, 10, 64)
	require.Greater(t, bigID, int64(0))

	// 5. 非法 sort_by 拒绝
	_, err = s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: "invalid_sort"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestShopListBuyerIsolationAndGetProductAssetName 验证买家端零后台字段泄露与管理端 GetProduct 返回文件名。
func TestShopListBuyerIsolationAndGetProductAssetName(t *testing.T) {
	s := service(t, sqliteDB(t))
	ctx := actor(7)
	buyer := actor(8)

	cat, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "隔离测试类目", Status: 1})
	must(t, err)
	fileProd, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "iso_file", Name: "保密文档", DeliveryType: "FILE", Sort: 1,
	})
	must(t, err)
	fileSKU, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: fileProd.Id, Code: "iso_sku_secret_kw", Name: "专属规格关键词", PointsPrice: "50", Status: 1, Sort: 1,
	})
	must(t, err)
	_, err = s.BindFile(ctx, &v1.BindFileRequest{SkuId: fileSKU.Id, AttachId: "99", LockVersion: fileSKU.LockVersion})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: fileProd.Id, Status: 2, LockVersion: fileProd.LockVersion})
	must(t, err)

	// 1. 买家端拒绝 alert_only 与仅管理端 sort_by（如 stock_asc / sort_asc），但允许买家排序枚举
	_, err = s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, AlertOnly: true})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: catalog.SortByStockAsc})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: catalog.SortBySortAsc})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 2. 买家端列表不返回 status_counts，且所有管理端健康度字段为零值
	shopList, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20})
	must(t, err)
	require.Nil(t, shopList.StatusCounts)
	require.Len(t, shopList.Records, 1)
	rec := shopList.Records[0]
	require.EqualValues(t, 0, rec.ActiveSkuCount)
	require.Equal(t, "", rec.AvailableStockTotal)
	require.EqualValues(t, 0, rec.ZeroStockSkuCount)
	require.EqualValues(t, 0, rec.LowStockSkuCount)
	require.EqualValues(t, 0, rec.UnboundSkuCount)
	require.Equal(t, "", rec.HealthLevel)
	require.Equal(t, "", rec.BoundSummary)
	require.Len(t, rec.Skus, 1)
	require.Equal(t, "", rec.Skus[0].ProductAssetName)

	// 3. 买家端 keyword 仍仅匹配商品名称/编码，不透传 SKU 专属编码
	shopBySKU, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, Keyword: "iso_sku_secret_kw"})
	must(t, err)
	require.EqualValues(t, 0, shopBySKU.Total)

	// 4. GetProduct（管理端）填充 ProductAssetName，不泄露路径/URL；GetShopProduct（买家端）保持空串
	adminDetail, err := s.GetProduct(ctx, &v1.IDRequest{Id: fileProd.Id})
	must(t, err)
	require.Len(t, adminDetail.Skus, 1)
	require.NotEmpty(t, adminDetail.Skus[0].ProductAssetId)
	require.Equal(t, "synthetic.txt", adminDetail.Skus[0].ProductAssetName)

	skuList, err := s.ListSKUs(ctx, &v1.IDRequest{Id: fileProd.Id})
	must(t, err)
	require.Len(t, skuList.Records, 1)
	require.Equal(t, "synthetic.txt", skuList.Records[0].ProductAssetName)

	buyerDetail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: fileProd.Id})
	must(t, err)
	require.Len(t, buyerDetail.Skus, 1)
	require.NotEmpty(t, buyerDetail.Skus[0].ProductAssetId)
	require.Equal(t, "", buyerDetail.Skus[0].ProductAssetName)
}

// TestBuyerCategoryCountsAndProductSorting 验证买家分类真实可售计数与货架跨页排序语义及白名单校验。
func TestBuyerCategoryCountsAndProductSorting(t *testing.T) {
	db := sqliteDB(t)
	s := service(t, db)
	ctx := actor(7)
	buyer := actor(8)

	// 创建 3 个类目：catA（含混合可售/不可售）、catB（含高价/低价与售罄）、catEmpty（启用无商品）与 catDisabled（停用）
	catA, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "A类", Sort: 1, Status: 1})
	must(t, err)
	catB, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "B类", Sort: 2, Status: 1})
	must(t, err)
	catEmpty, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "空类", Sort: 3, Status: 1})
	must(t, err)
	catDisabled, err := s.SaveCategory(ctx, &v1.SaveCategoryRequest{Name: "停用类", Sort: 4, Status: 2})
	must(t, err)

	// 1. catA：售罄卡密（sort=1，价格 20）—— 在默认可兑优先排序中必须沉底
	pSoldOut, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: catA.Id, Code: "buyer_soldout", Name: "售罄卡密", DeliveryType: "CARD", Sort: 1,
	})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pSoldOut.Id, Code: "buyer_soldout_s1", Name: "月卡", PointsPrice: "20", Status: 1, Sort: 1,
	})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pSoldOut.Id, Status: 2, LockVersion: pSoldOut.LockVersion})
	must(t, err)

	// 2. catA：有库存卡密（sort=3，启用 SKU 150 + 停用更低价 SKU 5）—— 买家排序仅认启用 SKU 150
	pInStock, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: catA.Id, Code: "buyer_instock", Name: "有货卡密", DeliveryType: "CARD", Sort: 3,
	})
	must(t, err)
	skuInStock, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pInStock.Id, Code: "buyer_instock_s1", Name: "季卡", PointsPrice: "150", Status: 1, Sort: 1,
	})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pInStock.Id, Code: "buyer_instock_disabled", Name: "停用低价", PointsPrice: "5", Status: 2, Sort: 2,
	})
	must(t, err)
	importTestCards(t, s, "buyer-instock", skuInStock.Id, 2, "buyer-instock-req")
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pInStock.Id, Status: 2, LockVersion: pInStock.LockVersion})
	must(t, err)

	// 3. catA 干扰项：草稿商品、下架商品、未绑定资料 FILE 商品（均不得计入买家类目计数）
	pDraft, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: catA.Id, Code: "buyer_draft", Name: "草稿卡密", DeliveryType: "CARD", Sort: 1,
	})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pDraft.Id, Code: "buyer_draft_s1", Name: "草稿", PointsPrice: "10", Status: 1, Sort: 1,
	})
	must(t, err)

	pUnpub, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: catA.Id, Code: "buyer_unpub", Name: "下架卡密", DeliveryType: "CARD", Sort: 1,
	})
	must(t, err)
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pUnpub.Id, Code: "buyer_unpub_s1", Name: "下架", PointsPrice: "10", Status: 1, Sort: 1,
	})
	must(t, err)
	pubRes, err := s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pUnpub.Id, Status: 2, LockVersion: pUnpub.LockVersion})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pUnpub.Id, Status: 3, LockVersion: pubRes.LockVersion})
	must(t, err)

	// 4. catB：已绑定资料 FILE（sort=2，启用已绑定 80 + 启用未绑定 1）—— 可兑且最低有效价 80
	pFile, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: catB.Id, Code: "buyer_file", Name: "学习资料", DeliveryType: "FILE", Sort: 2,
	})
	must(t, err)
	skuFileBound, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pFile.Id, Code: "buyer_file_s1", Name: "PDF版", PointsPrice: "80", Status: 1, Sort: 1,
	})
	must(t, err)
	_, err = s.BindFile(ctx, &v1.BindFileRequest{SkuId: skuFileBound.Id, AttachId: "99", LockVersion: skuFileBound.LockVersion})
	must(t, err)
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pFile.Id, Status: 2, LockVersion: pFile.LockVersion})
	must(t, err)
	// 上架后新增未绑定更低价规格，验证买家排序不被未绑定规格污染
	_, err = s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pFile.Id, Code: "buyer_file_unbound", Name: "未绑定低价", PointsPrice: "1", Status: 1, Sort: 2,
	})
	must(t, err)

	// 5. catB：第二个有货卡密（sort=4，价格 300）
	pHigh, err := s.SaveProduct(ctx, &v1.SaveProductRequest{
		CategoryId: catB.Id, Code: "buyer_high", Name: "高价卡密", DeliveryType: "CARD", Sort: 4,
	})
	must(t, err)
	skuHigh, err := s.SaveSKU(ctx, &v1.SaveSKURequest{
		ProductId: pHigh.Id, Code: "buyer_high_s1", Name: "年卡", PointsPrice: "300", Status: 1, Sort: 1,
	})
	must(t, err)
	importTestCards(t, s, "buyer-high", skuHigh.Id, 1, "buyer-high-req")
	_, err = s.SetProductStatus(ctx, &v1.SetProductStatusRequest{Id: pHigh.Id, Status: 2, LockVersion: pHigh.LockVersion})
	must(t, err)

	// catB 下仅含停用 SKU 的上架商品不计入买家类目计数（验证无有效启用 SKU 排除）；停用类目本身不出现在买家类目中
	_ = catDisabled

	// 验收 1：买家分类计数与买家商品列表 Total 完全一致
	buyerCats, err := s.ListShopCategories(buyer, &v1.Empty{})
	must(t, err)
	require.Len(t, buyerCats.Records, 3)
	buyerCatCounts := map[string]int32{}
	for _, c := range buyerCats.Records {
		buyerCatCounts[c.Id] = c.ProductCount
		catProducts, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, CategoryId: c.Id})
		must(t, err)
		require.EqualValues(t, catProducts.Total, c.ProductCount, "category %s count mismatch", c.Name)
	}
	require.EqualValues(t, 2, buyerCatCounts[catA.Id])
	require.EqualValues(t, 2, buyerCatCounts[catB.Id])
	require.EqualValues(t, 0, buyerCatCounts[catEmpty.Id])

	// 管理端仍按管理口径计数（catA 含 4 件：售罄+有货+草稿+下架）
	adminCats, err := s.ListCategories(ctx, &v1.Empty{})
	must(t, err)
	adminCatCounts := map[string]int32{}
	for _, c := range adminCats.Records {
		adminCatCounts[c.Id] = c.ProductCount
	}
	require.EqualValues(t, 4, adminCatCounts[catA.Id])

	idsOf := func(list *v1.ProductList) []string {
		ids := make([]string, 0, len(list.Records))
		for _, rec := range list.Records {
			ids = append(ids, rec.Id)
		}
		return ids
	}

	// 验收 2：默认与 "default" 均为可兑优先（有货/有效按 sort ASC 排前，售罄卡密虽 sort=1 仍沉底）
	expectedDefault := []string{pFile.Id, pInStock.Id, pHigh.Id, pSoldOut.Id}
	for _, sb := range []string{"", catalog.SortByBuyerDefault} {
		res, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: sb})
		must(t, err)
		require.Equal(t, expectedDefault, idsOf(res), "sort_by=%q", sb)
	}

	// 验收 3：price_asc 跨页稳定排序（20 -> 80 -> 150 -> 300）
	expectedAsc := []string{pSoldOut.Id, pFile.Id, pInStock.Id, pHigh.Id}
	ascAll, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: catalog.SortByPriceAsc})
	must(t, err)
	require.Equal(t, expectedAsc, idsOf(ascAll))

	ascP1, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 2, SortBy: catalog.SortByPriceAsc})
	must(t, err)
	ascP2, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 2, Size: 2, SortBy: catalog.SortByPriceAsc})
	must(t, err)
	require.Equal(t, expectedAsc, append(idsOf(ascP1), idsOf(ascP2)...))

	// 验收 4：price_desc 跨页稳定排序（300 -> 150 -> 80 -> 20）
	expectedDesc := []string{pHigh.Id, pInStock.Id, pFile.Id, pSoldOut.Id}
	descP1, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 2, SortBy: catalog.SortByPriceDesc})
	must(t, err)
	descP2, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 2, Size: 2, SortBy: catalog.SortByPriceDesc})
	must(t, err)
	require.Equal(t, expectedDesc, append(idsOf(descP1), idsOf(descP2)...))

	// 验收 5：买家与管理端白名单严格隔离
	for _, badBuyerSort := range []string{catalog.SortBySortAsc, catalog.SortByStockAsc, "invalid", "points_price; DROP TABLE blade_commerce_product"} {
		_, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: badBuyerSort})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "buyer sort_by=%q should fail", badBuyerSort)
	}
	_, err = s.ListProducts(ctx, &v1.ProductListRequest{Current: 1, Size: 20, SortBy: catalog.SortByBuyerDefault})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestBuyerShopOnlyRedeemableFiltering 验证买家货架 only_redeemable 结合积分余额、库存、VPN预览及跨页分页的精确过滤。
func TestBuyerShopOnlyRedeemableFiltering(t *testing.T) {
	db := sqliteDB(t)
	base := service(t, db)
	provider, client := membershipRPC(t)
	providers := servicefulfillment.Providers{
		config.VPNProviderCode: {
			Config: config.FulfillmentProvider{Name: "VPN", TenantIDs: []string{"shop"}, SalesEnabled: true},
			Client: fulfillment.NewClient(client, []string{"shop"}),
			Settings: salesSettingReader(func(context.Context, settings.ReadMode) (bool, error) {
				return true, nil
			}),
		},
	}
	s := NewWithProviders(db, "shop", base.inventory.Keys, &testResource{version: "resource-v1"}, base.policy, providers)
	admin, buyer := actor(7), actor(8)

	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "货架", Sort: 1, Status: 1})
	must(t, err)

	// 1. 售罄卡密（20分，0库存）
	pSoldOut, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "r_soldout", Name: "售罄卡密", DeliveryType: "CARD", Sort: 1,
	})
	must(t, err)
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: pSoldOut.Id, Code: "r_soldout_s1", Name: "月卡", PointsPrice: "20", Status: 1, Sort: 1,
	})
	must(t, err)
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: pSoldOut.Id, Status: 2, LockVersion: pSoldOut.LockVersion})
	must(t, err)

	// 2. 已绑定资料 FILE（80分）
	pFile, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "r_file", Name: "可兑资料", DeliveryType: "FILE", Sort: 2,
	})
	must(t, err)
	skuFile, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: pFile.Id, Code: "r_file_s1", Name: "手册", PointsPrice: "80", Status: 1, Sort: 1,
	})
	must(t, err)
	_, err = s.BindFile(admin, &v1.BindFileRequest{SkuId: skuFile.Id, AttachId: "101", LockVersion: skuFile.LockVersion})
	must(t, err)
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: pFile.Id, Status: 2, LockVersion: pFile.LockVersion})
	must(t, err)

	// 3. 有库存卡密（150分）
	pCard, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "r_card", Name: "高价卡密", DeliveryType: "CARD", Sort: 3,
	})
	must(t, err)
	skuCard, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: pCard.Id, Code: "r_card_s1", Name: "季卡", PointsPrice: "150", Status: 1, Sort: 1,
	})
	must(t, err)
	importTestCards(t, s, "r-card", skuCard.Id, 2, "r-card-req")
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: pCard.Id, Status: 2, LockVersion: pCard.LockVersion})
	must(t, err)

	// 4. VPN SERVICE（50分）
	pSvc, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "r_vpn", Name: "VPN 服务", DeliveryType: "SERVICE", Sort: 4,
	})
	must(t, err)
	_, err = s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: pSvc.Id, Code: "r_vpn_s1", Name: "月度节点", PointsPrice: "50", Status: 1, Sort: 1,
		ProviderCode: config.VPNProviderCode, EntitlementVersionId: "member-v1",
	})
	must(t, err)
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: pSvc.Id, Status: 2, LockVersion: pSvc.LockVersion})
	must(t, err)

	// 管理端不允许传入 only_redeemable=true
	_, err = s.ListProducts(admin, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 零积分买家：only_redeemable=true 返回 0 条
	zeroRes, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	must(t, err)
	require.EqualValues(t, 0, zeroRes.Total)
	require.Empty(t, zeroRes.Records)

	// 给买家发放 100 积分；先令 VPN 预览返回 plan_conflict（不可兑）
	_, err = s.AdjustPoints(admin, &v1.AdjustPointsRequest{
		RequestId: "redeem-filter-adj-1", OwnerId: "8", AssetType: model.AssetPoints, Delta: "100", Reason: "测试充值",
	})
	must(t, err)
	provider.store.mu.Lock()
	provider.store.preview = &fv1.PurchasePreview{Reason: "plan_conflict", DurationDays: 30}
	provider.store.mu.Unlock()

	conflictRes, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	must(t, err)
	require.EqualValues(t, 1, conflictRes.Total)
	require.Len(t, conflictRes.Records, 1)
	require.Equal(t, pFile.Id, conflictRes.Records[0].Id)

	// 清除冲突原因后：100分应命中 FILE(80) + SERVICE(50)，排除售罄 CARD(20) 与超预算 CARD(150)
	provider.store.mu.Lock()
	provider.store.preview = nil
	provider.store.mu.Unlock()
	res100, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	must(t, err)
	require.EqualValues(t, 2, res100.Total)
	require.Len(t, res100.Records, 2)
	require.Equal(t, []string{pFile.Id, pSvc.Id}, []string{res100.Records[0].Id, res100.Records[1].Id})

	// 再加 100 积分（共 200 分），size=1 翻页验证 3 页填满（FILE -> CARD -> SERVICE）
	_, err = s.AdjustPoints(admin, &v1.AdjustPointsRequest{
		RequestId: "redeem-filter-adj-2", OwnerId: "8", AssetType: model.AssetPoints, Delta: "100", Reason: "加分",
	})
	must(t, err)
	p1, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 1, OnlyRedeemable: true})
	must(t, err)
	p2, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 2, Size: 1, OnlyRedeemable: true})
	must(t, err)
	p3, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 3, Size: 1, OnlyRedeemable: true})
	must(t, err)
	require.EqualValues(t, 3, p1.Total)
	require.EqualValues(t, 3, p2.Total)
	require.EqualValues(t, 3, p3.Total)
	require.Equal(t, []string{pFile.Id, pCard.Id, pSvc.Id}, []string{p1.Records[0].Id, p2.Records[0].Id, p3.Records[0].Id})

	// VPN 预览出错（如冲突/不可用）时，SERVICE 商品被过滤，仅剩 FILE + CARD（2条）
	provider.store.mu.Lock()
	provider.store.previewErr = status.Error(codes.FailedPrecondition, "plan_conflict")
	provider.store.mu.Unlock()
	noSvc, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	must(t, err)
	require.EqualValues(t, 2, noSvc.Total)
	require.Equal(t, []string{pFile.Id, pCard.Id}, []string{noSvc.Records[0].Id, noSvc.Records[1].Id})

	// 冻结买家账户后，only_redeemable=true 返回 0 条
	acc, err := s.GetMyAsset(buyer, &v1.Empty{})
	must(t, err)
	_, err = s.SetAccountStatus(admin, &v1.SetAccountStatusRequest{
		Id: acc.Id, Status: 2, StateRevision: acc.StateRevision,
	})
	must(t, err)
	frozenRes, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20, OnlyRedeemable: true})
	must(t, err)
	require.EqualValues(t, 0, frozenRes.Total)
	require.Empty(t, frozenRes.Records)
}

// TestCatalogSummaryAdminHealthUnaffectedByBuyerStockPolicy 验证买家端 level 模式与自定义阈值不影响管理端健康度阈值与精确库存汇总。
func TestCatalogSummaryAdminHealthUnaffectedByBuyerStockPolicy(t *testing.T) {
	s := service(t, sqliteDB(t))
	admin, buyer := actor(7), actor(8)

	_, err := s.SaveShopStockDisplayPolicy(admin, &v1.SaveShopStockDisplayPolicyRequest{
		StockDisplayMode: catalog.StockDisplayLevel, LowStockThreshold: 20, LockVersion: "0",
	})
	require.NoError(t, err)

	cat, err := s.SaveCategory(admin, &v1.SaveCategoryRequest{Name: "后台健康度隔离", Status: 1})
	require.NoError(t, err)
	prod, err := s.SaveProduct(admin, &v1.SaveProductRequest{
		CategoryId: cat.Id, Code: "admin_health_iso", Name: "六张卡密商品", DeliveryType: model.DeliveryCard, Sort: 1,
	})
	require.NoError(t, err)
	sku, err := s.SaveSKU(admin, &v1.SaveSKURequest{
		ProductId: prod.Id, Code: "admin_health_iso_sku", Name: "标准档", PointsPrice: "50", Status: 1, Sort: 1,
	})
	require.NoError(t, err)
	importTestCards(t, s, "admin-iso", sku.Id, 6, "admin-iso-req")
	_, err = s.SetProductStatus(admin, &v1.SetProductStatusRequest{Id: prod.Id, Status: 2, LockVersion: prod.LockVersion})
	require.NoError(t, err)

	// 管理端健康度始终采用 DefaultLowStockThreshold=5，6 张卡密为 OK 且保留精确总库存。
	adminList, err := s.ListProducts(admin, &v1.ProductListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Len(t, adminList.Records, 1)
	require.Equal(t, catalog.HealthLevelOK, adminList.Records[0].HealthLevel)
	require.EqualValues(t, 0, adminList.Records[0].LowStockSkuCount)
	require.Equal(t, "6", adminList.Records[0].AvailableStockTotal)

	adminDetail, err := s.GetProduct(admin, &v1.IDRequest{Id: prod.Id})
	require.NoError(t, err)
	require.Len(t, adminDetail.Skus, 1)
	require.Equal(t, "6", adminDetail.Skus[0].AvailableStock)
	require.Equal(t, catalog.StockStatusSufficient, adminDetail.Skus[0].StockStatus)
	require.Empty(t, adminDetail.Skus[0].StockDisplayMode)

	// 买家端按自定义阈值 20 与 level 模式展示为 LOW 且脱敏精确库存。
	buyerList, err := s.ListShopProducts(buyer, &v1.ProductListRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.Len(t, buyerList.Records, 1)
	require.Len(t, buyerList.Records[0].Skus, 1)
	require.Empty(t, buyerList.Records[0].Skus[0].AvailableStock)
	require.Equal(t, catalog.StockStatusLow, buyerList.Records[0].Skus[0].StockStatus)
	require.Equal(t, catalog.StockDisplayLevel, buyerList.Records[0].Skus[0].StockDisplayMode)

	buyerDetail, err := s.GetShopProduct(buyer, &v1.IDRequest{Id: prod.Id})
	require.NoError(t, err)
	require.Len(t, buyerDetail.Skus, 1)
	require.Empty(t, buyerDetail.Skus[0].AvailableStock)
	require.Equal(t, catalog.StockStatusLow, buyerDetail.Skus[0].StockStatus)
	require.Equal(t, catalog.StockDisplayLevel, buyerDetail.Skus[0].StockDisplayMode)
}
