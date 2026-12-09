// Package handler 为HTTP边界测试提供类型化RPC记录器；领域行为由真实桥接测试验证。
package handler

import (
	"context"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"google.golang.org/grpc"
)

type commerceMock struct {
	calls             int
	last              any
	err               error
	myOrder           *v1.Order
	myEntry           *v1.Entry
	orderDetail       *v1.OrderDetail
	orderList         *v1.OrderList
	productList       *v1.ProductList
	shopProductList   *v1.ProductList
	shopCategoryList  *v1.CategoryList
	productDetail     *v1.ProductDetail
	shopProductDetail *v1.ProductDetail
	skuList           *v1.SKUList
	cardList          *v1.CardList
	batchList         *v1.BatchList
	cardPreview       *v1.CardPreview
	skuOptions        *v1.InventorySKUOptions
	lookupResult      *v1.LookupCardResult
	batchCardResult   *v1.BatchCardOperationResult
	shopPolicy        *v1.ShopPolicy
	buyerShopPolicy   *v1.ShopPolicy
	batchResult       *v1.BatchProductMutationResult
	cancelVPNResult   *v1.CancelMyVPNOrderResult
}

// SaveProductOneStop 记录一站式上货请求。
func (m *commerceMock) SaveProductOneStop(_ context.Context, req *v1.SaveProductOneStopRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = req
	return &v1.MutationResult{Id: "9007199254740993"}, m.err
}

// DuplicateProduct 记录商品复制请求。
func (m *commerceMock) DuplicateProduct(_ context.Context, req *v1.DuplicateProductRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = req
	return &v1.MutationResult{Id: "9007199254740993"}, m.err
}

// GetShopPolicy 返回管理端须知与库存展示策略。
func (m *commerceMock) GetShopPolicy(_ context.Context, req *v1.Empty, _ ...grpc.CallOption) (*v1.ShopPolicy, error) {
	m.calls++
	m.last = req
	if m.shopPolicy != nil {
		return m.shopPolicy, m.err
	}
	return &v1.ShopPolicy{
		LockVersion:             "0",
		EffectiveExchangeNotice: "默认须知",
		StockDisplayMode:        "exact",
		LowStockThreshold:       5,
		ShelfDisplayMode:        "flat",
	}, m.err
}

// SaveShopPolicy 记录租户须知编辑。
func (m *commerceMock) SaveShopPolicy(_ context.Context, req *v1.SaveShopPolicyRequest, _ ...grpc.CallOption) (*v1.ShopPolicy, error) {
	m.calls++
	m.last = req
	return &v1.ShopPolicy{
		DefaultExchangeNotice:   req.GetDefaultExchangeNotice(),
		LockVersion:             "1",
		EffectiveExchangeNotice: req.GetDefaultExchangeNotice(),
		StockDisplayMode:        "exact",
		LowStockThreshold:       5,
		ShelfDisplayMode:        "flat",
	}, m.err
}

// SaveShopStockDisplayPolicy 记录租户库存展示策略编辑。
func (m *commerceMock) SaveShopStockDisplayPolicy(_ context.Context, req *v1.SaveShopStockDisplayPolicyRequest, _ ...grpc.CallOption) (*v1.ShopPolicy, error) {
	m.calls++
	m.last = req
	if m.shopPolicy != nil {
		return m.shopPolicy, m.err
	}
	return &v1.ShopPolicy{
		DefaultExchangeNotice:   "默认须知",
		LockVersion:             "1",
		EffectiveExchangeNotice: "默认须知",
		StockDisplayMode:        req.GetStockDisplayMode(),
		LowStockThreshold:       req.GetLowStockThreshold(),
		ShelfDisplayMode:        "flat",
	}, m.err
}

// SaveShopShelfDisplayPolicy 记录租户货架展示策略编辑。
func (m *commerceMock) SaveShopShelfDisplayPolicy(_ context.Context, req *v1.SaveShopShelfDisplayPolicyRequest, _ ...grpc.CallOption) (*v1.ShopPolicy, error) {
	m.calls++
	m.last = req
	if m.shopPolicy != nil {
		return m.shopPolicy, m.err
	}
	return &v1.ShopPolicy{
		DefaultExchangeNotice:   "默认须知",
		LockVersion:             "1",
		EffectiveExchangeNotice: "默认须知",
		StockDisplayMode:        "exact",
		LowStockThreshold:       5,
		ShelfDisplayMode:        req.GetShelfDisplayMode(),
	}, m.err
}

// GetBuyerShopPolicy 返回买家端生效须知与库存/货架展示策略。
func (m *commerceMock) GetBuyerShopPolicy(_ context.Context, req *v1.Empty, _ ...grpc.CallOption) (*v1.ShopPolicy, error) {
	m.calls++
	m.last = req
	if m.buyerShopPolicy != nil {
		return m.buyerShopPolicy, m.err
	}
	return &v1.ShopPolicy{
		EffectiveExchangeNotice: "默认须知",
		StockDisplayMode:        "exact",
		LowStockThreshold:       5,
		ShelfDisplayMode:        "flat",
	}, m.err
}

// UploadProductCover 记录封面内容并返回其引用。
func (m *commerceMock) UploadProductCover(_ context.Context, req *v1.UploadProductCoverRequest, _ ...grpc.CallOption) (*v1.ProductCover, error) {
	m.calls++
	m.last = req
	return &v1.ProductCover{AttachId: "9007199254740993", CoverUrl: "/blade-commerce/shop/cover?id=9007199254740993"}, m.err
}

// GetShopCover 返回合成图片内容。
func (m *commerceMock) GetShopCover(_ context.Context, req *v1.IDRequest, _ ...grpc.CallOption) (*v1.ShopCover, error) {
	m.calls++
	m.last = req
	return &v1.ShopCover{ContentType: "image/png", Content: coverHTTPFixture}, m.err
}

// ListOrderBuyerOptions 记录已授权的兑换人筛选请求。
func (m *commerceMock) ListOrderBuyerOptions(_ context.Context, req *v1.OrderBuyerOptionsRequest, _ ...grpc.CallOption) (*v1.OrderBuyerOptions, error) {
	m.calls++
	m.last = req
	return &v1.OrderBuyerOptions{Records: []*systemv1.TranslationItem{{Value: "9007199254740993", Label: "林晓明"}}}, m.err
}

// PreviewShopPurchase 记录预览请求并返回精确积分及预约示例。
func (m *commerceMock) PreviewShopPurchase(_ context.Context, r *v1.ShopPurchasePreviewRequest, _ ...grpc.CallOption) (*v1.ShopPurchasePreview, error) {
	m.calls++
	m.last = r
	return &v1.ShopPurchasePreview{
		PointsPrice: "9007199254740993", SaleRevision: "7", VersionId: "9007199254740995", VersionTitle: "月度套餐",
		Action: "renew", StartsAt: 1800000000, ExpiresAt: 1802592000, CommittedUntil: 1800000000,
		DurationDays: 30, QuotaBytes: "10737418240", Confirmation: "1111111111111111111111111111111111111111111111111111111111111111",
	}, m.err
}

// ListFulfillmentProviders 记录已授权的交付方查询。
func (m *commerceMock) ListFulfillmentProviders(_ context.Context, r *v1.Empty, _ ...grpc.CallOption) (*v1.FulfillmentProviders, error) {
	m.calls++
	m.last = r
	return &v1.FulfillmentProviders{}, m.err
}

// ListFulfillmentVersions 记录已授权的交付方权益分页。
func (m *commerceMock) ListFulfillmentVersions(_ context.Context, r *v1.FulfillmentVersionsRequest, _ ...grpc.CallOption) (*fv1.ListEntitlementVersionsResponse, error) {
	m.calls++
	m.last = r
	return &fv1.ListEntitlementVersionsResponse{Current: r.Current, Size: r.Size}, m.err
}

// ListCategories 记录已通过HTTP边界的请求。
func (m *commerceMock) ListCategories(ctx context.Context, r *v1.Empty, _ ...grpc.CallOption) (*v1.CategoryList, error) {
	m.calls++
	m.last = r
	return &v1.CategoryList{}, m.err
}

// SaveCategory 记录已通过HTTP边界的请求。
func (m *commerceMock) SaveCategory(ctx context.Context, r *v1.SaveCategoryRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// DeleteCategory 记录已通过HTTP边界的请求。
func (m *commerceMock) DeleteCategory(ctx context.Context, r *v1.DeleteRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// ListProducts 记录已通过HTTP边界的请求。
func (m *commerceMock) ListProducts(ctx context.Context, r *v1.ProductListRequest, _ ...grpc.CallOption) (*v1.ProductList, error) {
	m.calls++
	m.last = r
	if m.productList != nil {
		return m.productList, m.err
	}
	return &v1.ProductList{}, m.err
}

// GetProduct 记录已通过HTTP边界的请求。
func (m *commerceMock) GetProduct(ctx context.Context, r *v1.IDRequest, _ ...grpc.CallOption) (*v1.ProductDetail, error) {
	m.calls++
	m.last = r
	if m.productDetail != nil {
		return m.productDetail, m.err
	}
	return &v1.ProductDetail{}, m.err
}

// SaveProduct 记录已通过HTTP边界的请求。
func (m *commerceMock) SaveProduct(ctx context.Context, r *v1.SaveProductRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// SetProductStatus 记录已通过HTTP边界的请求。
func (m *commerceMock) SetProductStatus(ctx context.Context, r *v1.SetProductStatusRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// DeleteProduct 记录已通过HTTP边界的请求。
func (m *commerceMock) DeleteProduct(ctx context.Context, r *v1.DeleteRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// ListSKUs 记录已通过HTTP边界的请求。
func (m *commerceMock) ListSKUs(ctx context.Context, r *v1.IDRequest, _ ...grpc.CallOption) (*v1.SKUList, error) {
	m.calls++
	m.last = r
	if m.skuList != nil {
		return m.skuList, m.err
	}
	return &v1.SKUList{}, m.err
}

// SaveSKU 记录已通过HTTP边界的请求。
func (m *commerceMock) SaveSKU(ctx context.Context, r *v1.SaveSKURequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// DeleteSKU 记录已通过HTTP边界的请求。
func (m *commerceMock) DeleteSKU(ctx context.Context, r *v1.DeleteRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// BindFile 记录已通过HTTP边界的请求。
func (m *commerceMock) BindFile(ctx context.Context, r *v1.BindFileRequest, _ ...grpc.CallOption) (*v1.FileBinding, error) {
	m.calls++
	m.last = r
	return &v1.FileBinding{}, m.err
}

// ListCards 记录已通过HTTP边界的请求。
func (m *commerceMock) ListCards(ctx context.Context, r *v1.InventoryListRequest, _ ...grpc.CallOption) (*v1.CardList, error) {
	m.calls++
	m.last = r
	if m.cardList != nil {
		return m.cardList, m.err
	}
	return &v1.CardList{}, m.err
}

// ListCardBatches 记录已通过HTTP边界的请求。
func (m *commerceMock) ListCardBatches(ctx context.Context, r *v1.InventoryListRequest, _ ...grpc.CallOption) (*v1.BatchList, error) {
	m.calls++
	m.last = r
	if m.batchList != nil {
		return m.batchList, m.err
	}
	return &v1.BatchList{}, m.err
}

// PreviewCards 记录已通过HTTP边界的请求。
func (m *commerceMock) PreviewCards(ctx context.Context, r *v1.PreviewCardsRequest, _ ...grpc.CallOption) (*v1.CardPreview, error) {
	m.calls++
	m.last = r
	if m.cardPreview != nil {
		return m.cardPreview, m.err
	}
	return &v1.CardPreview{}, m.err
}

// ImportCards 记录已通过HTTP边界的请求。
func (m *commerceMock) ImportCards(ctx context.Context, r *v1.ImportCardsRequest, _ ...grpc.CallOption) (*v1.BatchSummary, error) {
	m.calls++
	m.last = r
	return &v1.BatchSummary{}, m.err
}

// SetCardStatus 记录已通过HTTP边界的请求。
func (m *commerceMock) SetCardStatus(ctx context.Context, r *v1.SetCardStatusRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// ListInventorySKUOptions 记录库存规格聚合查询请求。
func (m *commerceMock) ListInventorySKUOptions(ctx context.Context, r *v1.InventorySKUOptionsRequest, _ ...grpc.CallOption) (*v1.InventorySKUOptions, error) {
	m.calls++
	m.last = r
	if m.skuOptions != nil {
		return m.skuOptions, m.err
	}
	return &v1.InventorySKUOptions{}, m.err
}

// LookupCardByContent 记录卡密盲索引查询请求。
func (m *commerceMock) LookupCardByContent(ctx context.Context, r *v1.LookupCardByContentRequest, _ ...grpc.CallOption) (*v1.LookupCardResult, error) {
	m.calls++
	m.last = r
	if m.lookupResult != nil {
		return m.lookupResult, m.err
	}
	return &v1.LookupCardResult{}, m.err
}

// BatchSetCardStatus 记录批量卡密状态变更请求。
func (m *commerceMock) BatchSetCardStatus(ctx context.Context, r *v1.BatchSetCardStatusRequest, _ ...grpc.CallOption) (*v1.BatchCardOperationResult, error) {
	m.calls++
	m.last = r
	if m.batchCardResult != nil {
		return m.batchCardResult, m.err
	}
	return &v1.BatchCardOperationResult{}, m.err
}

// BatchDeleteCards 记录批量逻辑删除卡密请求。
func (m *commerceMock) BatchDeleteCards(ctx context.Context, r *v1.BatchDeleteCardsRequest, _ ...grpc.CallOption) (*v1.BatchCardOperationResult, error) {
	m.calls++
	m.last = r
	if m.batchCardResult != nil {
		return m.batchCardResult, m.err
	}
	return &v1.BatchCardOperationResult{}, m.err
}

// BatchOperateCardsByScope 记录按批次或规格范围处置卡密请求。
func (m *commerceMock) BatchOperateCardsByScope(ctx context.Context, r *v1.BatchOperateCardsByScopeRequest, _ ...grpc.CallOption) (*v1.BatchCardOperationResult, error) {
	m.calls++
	m.last = r
	if m.batchCardResult != nil {
		return m.batchCardResult, m.err
	}
	return &v1.BatchCardOperationResult{}, m.err
}

// TransferCards 记录跨规格转移卡密请求。
func (m *commerceMock) TransferCards(ctx context.Context, r *v1.TransferCardsRequest, _ ...grpc.CallOption) (*v1.BatchCardOperationResult, error) {
	m.calls++
	m.last = r
	if m.batchCardResult != nil {
		return m.batchCardResult, m.err
	}
	return &v1.BatchCardOperationResult{}, m.err
}

// ListAccounts 记录已通过HTTP边界的请求。
func (m *commerceMock) ListAccounts(ctx context.Context, r *v1.AccountListRequest, _ ...grpc.CallOption) (*v1.AccountList, error) {
	m.calls++
	m.last = r
	return &v1.AccountList{}, m.err
}

// AdjustPoints 记录已通过HTTP边界的请求。
func (m *commerceMock) AdjustPoints(ctx context.Context, r *v1.AdjustPointsRequest, _ ...grpc.CallOption) (*v1.Entry, error) {
	m.calls++
	m.last = r
	return &v1.Entry{}, m.err
}

// ReverseEntry 记录已通过HTTP边界的请求。
func (m *commerceMock) ReverseEntry(ctx context.Context, r *v1.ReverseEntryRequest, _ ...grpc.CallOption) (*v1.Entry, error) {
	m.calls++
	m.last = r
	return &v1.Entry{}, m.err
}

// SetAccountStatus 记录已通过HTTP边界的请求。
func (m *commerceMock) SetAccountStatus(ctx context.Context, r *v1.SetAccountStatusRequest, _ ...grpc.CallOption) (*v1.MutationResult, error) {
	m.calls++
	m.last = r
	return &v1.MutationResult{}, m.err
}

// ListEntries 记录已通过HTTP边界的请求。
func (m *commerceMock) ListEntries(ctx context.Context, r *v1.EntryListRequest, _ ...grpc.CallOption) (*v1.EntryList, error) {
	m.calls++
	m.last = r
	return &v1.EntryList{}, m.err
}

// ListOrders 记录已通过HTTP边界的请求。
func (m *commerceMock) ListOrders(ctx context.Context, r *v1.OrderListRequest, _ ...grpc.CallOption) (*v1.OrderList, error) {
	m.calls++
	m.last = r
	if m.orderList != nil {
		return m.orderList, m.err
	}
	return &v1.OrderList{}, m.err
}

// GetOrder 记录已通过HTTP边界的请求。
func (m *commerceMock) GetOrder(ctx context.Context, r *v1.IDRequest, _ ...grpc.CallOption) (*v1.OrderDetail, error) {
	m.calls++
	m.last = r
	if m.orderDetail != nil {
		return m.orderDetail, m.err
	}
	return &v1.OrderDetail{}, m.err
}

// Reconcile 记录已通过HTTP边界的请求。
func (m *commerceMock) Reconcile(ctx context.Context, r *v1.ReconcileRequest, _ ...grpc.CallOption) (*v1.ReconcileResult, error) {
	m.calls++
	m.last = r
	return &v1.ReconcileResult{}, m.err
}

// ListShopCategories 记录已通过HTTP边界的请求。
func (m *commerceMock) ListShopCategories(ctx context.Context, r *v1.Empty, _ ...grpc.CallOption) (*v1.CategoryList, error) {
	m.calls++
	m.last = r
	if m.shopCategoryList != nil {
		return m.shopCategoryList, m.err
	}
	return &v1.CategoryList{}, m.err
}

// ListShopProducts 记录已通过HTTP边界的请求。
func (m *commerceMock) ListShopProducts(ctx context.Context, r *v1.ProductListRequest, _ ...grpc.CallOption) (*v1.ProductList, error) {
	m.calls++
	m.last = r
	if m.shopProductList != nil {
		return m.shopProductList, m.err
	}
	return &v1.ProductList{}, m.err
}

// GetShopProduct 记录已通过HTTP边界的请求。
func (m *commerceMock) GetShopProduct(ctx context.Context, r *v1.IDRequest, _ ...grpc.CallOption) (*v1.ProductDetail, error) {
	m.calls++
	m.last = r
	if m.shopProductDetail != nil {
		return m.shopProductDetail, m.err
	}
	return &v1.ProductDetail{}, m.err
}

// GetMyAsset 记录已通过HTTP边界的请求。
func (m *commerceMock) GetMyAsset(ctx context.Context, r *v1.Empty, _ ...grpc.CallOption) (*v1.Account, error) {
	m.calls++
	m.last = r
	return &v1.Account{}, m.err
}

// ListMyEntries 记录已通过HTTP边界的请求。
func (m *commerceMock) ListMyEntries(ctx context.Context, r *v1.EntryListRequest, _ ...grpc.CallOption) (*v1.EntryList, error) {
	m.calls++
	m.last = r
	if m.myEntry != nil {
		return &v1.EntryList{Current: r.GetCurrent(), Size: r.GetSize(), Total: 1, Records: []*v1.Entry{m.myEntry}}, m.err
	}
	return &v1.EntryList{}, m.err
}

// Redeem 记录已通过HTTP边界的请求。
func (m *commerceMock) Redeem(ctx context.Context, r *v1.RedeemRequest, _ ...grpc.CallOption) (*v1.OrderDetail, error) {
	m.calls++
	m.last = r
	return &v1.OrderDetail{}, m.err
}

// ListMyOrders 记录已通过HTTP边界的请求。
func (m *commerceMock) ListMyOrders(ctx context.Context, r *v1.OrderListRequest, _ ...grpc.CallOption) (*v1.OrderList, error) {
	m.calls++
	m.last = r
	if m.myOrder != nil {
		return &v1.OrderList{Current: 1, Size: 10, Total: 1, Records: []*v1.Order{m.myOrder}}, m.err
	}
	return &v1.OrderList{}, m.err
}

// GetMyOrder 记录已通过HTTP边界的请求。
func (m *commerceMock) GetMyOrder(ctx context.Context, r *v1.IDRequest, _ ...grpc.CallOption) (*v1.OrderDetail, error) {
	m.calls++
	m.last = r
	if m.orderDetail != nil {
		return m.orderDetail, m.err
	}
	return &v1.OrderDetail{Order: m.myOrder}, m.err
}

// GetMyDelivery 记录已通过HTTP边界的请求。
func (m *commerceMock) GetMyDelivery(ctx context.Context, r *v1.IDRequest, _ ...grpc.CallOption) (*v1.MyDelivery, error) {
	m.calls++
	m.last = r
	return &v1.MyDelivery{}, m.err
}

// MarkMyDeliveryUsed 记录已通过HTTP边界的请求。
func (m *commerceMock) MarkMyDeliveryUsed(ctx context.Context, r *v1.MarkDeliveryUsedRequest, _ ...grpc.CallOption) (*v1.DeliveryUsageResult, error) {
	m.calls++
	m.last = r
	return &v1.DeliveryUsageResult{OrderId: r.GetOrderId(), UnitNo: r.GetUnitNo()}, m.err
}

// GetMyDownload 记录已通过HTTP边界的请求。
func (m *commerceMock) GetMyDownload(ctx context.Context, r *v1.IDRequest, _ ...grpc.CallOption) (*v1.DownloadResult, error) {
	m.calls++
	m.last = r
	return &v1.DownloadResult{}, m.err
}

// BatchSetProductStatus 记录批量上下架商品请求。
func (m *commerceMock) BatchSetProductStatus(_ context.Context, req *v1.BatchSetProductStatusRequest, _ ...grpc.CallOption) (*v1.BatchProductMutationResult, error) {
	m.calls++
	m.last = req
	if m.batchResult != nil {
		return m.batchResult, m.err
	}
	return &v1.BatchProductMutationResult{}, m.err
}

// BatchMoveProductCategory 记录批量迁移商品类目请求。
func (m *commerceMock) BatchMoveProductCategory(_ context.Context, req *v1.BatchMoveProductCategoryRequest, _ ...grpc.CallOption) (*v1.BatchProductMutationResult, error) {
	m.calls++
	m.last = req
	if m.batchResult != nil {
		return m.batchResult, m.err
	}
	return &v1.BatchProductMutationResult{}, m.err
}

// BatchDeleteProducts 记录批量删除商品请求。
func (m *commerceMock) BatchDeleteProducts(_ context.Context, req *v1.BatchDeleteProductsRequest, _ ...grpc.CallOption) (*v1.BatchProductMutationResult, error) {
	m.calls++
	m.last = req
	if m.batchResult != nil {
		return m.batchResult, m.err
	}
	return &v1.BatchProductMutationResult{}, m.err
}

// CancelMyVPNOrder 记录取消本人 VPN 订单请求。
func (m *commerceMock) CancelMyVPNOrder(_ context.Context, req *v1.CancelMyVPNOrderRequest, _ ...grpc.CallOption) (*v1.CancelMyVPNOrderResult, error) {
	m.calls++
	m.last = req
	if m.cancelVPNResult != nil {
		return m.cancelVPNResult, m.err
	}
	return &v1.CancelMyVPNOrderResult{
		OrderId:          req.GetOrderId(),
		CancelStatus:     "CANCELLED",
		SettlementStatus: "REFUNDED",
		RefundPoints:     "100",
	}, m.err
}
