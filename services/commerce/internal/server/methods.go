// Package server 将稳定RPC映射到领域入口，统一收敛安全业务错误。
package server

import (
	"context"
	v1 "github.com/go-blade/api/proto/commerce/v1"
	"github.com/go-blade/services/commerce/internal/catalog"
	"github.com/go-blade/services/commerce/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// DirectPayOptionsChecker 提供按终端查询当前租户直付可用性的配置能力。
type DirectPayOptionsChecker interface {
	ListDirectPayOptions(context.Context, *v1.RechargeOptionsRequest) (*v1.DirectPayOptions, error)
}

type directPayCheckerAdapter struct {
	cfg DirectPayOptionsChecker
}

// NewDirectPayChecker 将支付配置服务适配为目录货架使用的直付可用性检查器。
func NewDirectPayChecker(cfg DirectPayOptionsChecker) catalog.DirectPayChecker {
	return directPayCheckerAdapter{cfg: cfg}
}

func (a directPayCheckerAdapter) DirectPayAvailable(ctx context.Context) (bool, error) {
	if a.cfg == nil {
		return false, nil
	}
	for _, terminal := range []string{"DESKTOP", "MOBILE"} {
		opts, err := a.cfg.ListDirectPayOptions(ctx, &v1.RechargeOptionsRequest{Terminal: terminal})
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			continue
		}
		if opts != nil && opts.GetEnabled() && len(opts.GetMethods()) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// WithDirectPayChecker 装配商城目录使用的直付可用性检查器，须在服务注册前调用。
func (s *Server) WithDirectPayChecker(checker catalog.DirectPayChecker) *Server {
	s.catalog.DirectPay = checker
	return s
}

// ListCategories 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ListCategories(ctx context.Context, r *v1.Empty) (*v1.CategoryList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.ListCategories(ctx, false)
	return result, domain.PublicError(err)
}

// SaveCategory 执行对应后台授权领域操作并返回安全契约。
func (s *Server) SaveCategory(ctx context.Context, r *v1.SaveCategoryRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.SaveCategory(ctx, r)
	return result, domain.PublicError(err)
}

// DeleteCategory 执行对应后台授权领域操作并返回安全契约。
func (s *Server) DeleteCategory(ctx context.Context, r *v1.DeleteRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogDelete, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.Delete(ctx, "category", r)
	return result, domain.PublicError(err)
}

// ListProducts 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ListProducts(ctx context.Context, r *v1.ProductListRequest) (*v1.ProductList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.ListProducts(ctx, r, false)
	return result, domain.PublicError(err)
}

// GetProduct 执行对应后台授权领域操作并返回安全契约。
func (s *Server) GetProduct(ctx context.Context, r *v1.IDRequest) (*v1.ProductDetail, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.GetProduct(ctx, r.GetId(), false)
	return result, domain.PublicError(err)
}

// SaveProduct 执行对应后台授权领域操作并返回安全契约。
func (s *Server) SaveProduct(ctx context.Context, r *v1.SaveProductRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.SaveProduct(ctx, r)
	return result, domain.PublicError(err)
}

// SetProductStatus 执行对应后台授权领域操作并返回安全契约。
func (s *Server) SetProductStatus(ctx context.Context, r *v1.SetProductStatusRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogPublish, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.SetProductStatus(ctx, r)
	return result, domain.PublicError(err)
}

// DeleteProduct 执行对应后台授权领域操作并返回安全契约。
func (s *Server) DeleteProduct(ctx context.Context, r *v1.DeleteRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogDelete, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.Delete(ctx, "product", r)
	return result, domain.PublicError(err)
}

// SaveSKU 执行对应后台授权领域操作并返回安全契约。
func (s *Server) SaveSKU(ctx context.Context, r *v1.SaveSKURequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.SaveSKU(ctx, r)
	return result, domain.PublicError(err)
}

// DeleteSKU 执行对应后台授权领域操作并返回安全契约。
func (s *Server) DeleteSKU(ctx context.Context, r *v1.DeleteRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogDelete, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.Delete(ctx, "sku", r)
	return result, domain.PublicError(err)
}

// BindFile 执行对应后台授权领域操作并返回安全契约。
func (s *Server) BindFile(ctx context.Context, r *v1.BindFileRequest) (*v1.FileBinding, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogFile, "")
	if err != nil {
		return nil, err
	}
	result, err := s.files.Bind(ctx, r)
	return result, domain.PublicError(err)
}

// ListCards 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ListCards(ctx context.Context, r *v1.InventoryListRequest) (*v1.CardList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.ListCards(ctx, r)
	return result, domain.PublicError(err)
}

// ListCardBatches 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ListCardBatches(ctx context.Context, r *v1.InventoryListRequest) (*v1.BatchList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.ListBatches(ctx, r)
	return result, domain.PublicError(err)
}

// PreviewCards 执行对应后台授权领域操作并返回安全契约。
func (s *Server) PreviewCards(ctx context.Context, r *v1.PreviewCardsRequest) (*v1.CardPreview, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryImport, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.Preview(ctx, r)
	return result, domain.PublicError(err)
}

// ImportCards 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ImportCards(ctx context.Context, r *v1.ImportCardsRequest) (*v1.BatchSummary, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryImport, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.Import(ctx, r)
	return result, domain.PublicError(err)
}

// SetCardStatus 执行对应后台授权领域操作并返回安全契约。
func (s *Server) SetCardStatus(ctx context.Context, r *v1.SetCardStatusRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.SetStatus(ctx, r)
	return result, domain.PublicError(err)
}

// ListInventorySKUOptions 聚合返回当前租户授权范围内的 CARD 商品规格与库存分布。
func (s *Server) ListInventorySKUOptions(ctx context.Context, r *v1.InventorySKUOptionsRequest) (*v1.InventorySKUOptions, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.ListSKUOptions(ctx, r)
	return result, domain.PublicError(err)
}

// LookupCardByContent 通过 HMAC 盲索引定位活跃卡密摘要，严禁返回或记录明文。
func (s *Server) LookupCardByContent(ctx context.Context, r *v1.LookupCardByContentRequest) (*v1.LookupCardResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.LookupByContent(ctx, r)
	return result, domain.PublicError(err)
}

// BatchSetCardStatus 勾选批量停用或启用未售卡密。
func (s *Server) BatchSetCardStatus(ctx context.Context, r *v1.BatchSetCardStatusRequest) (*v1.BatchCardOperationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.BatchSetStatus(ctx, r)
	return result, domain.PublicError(err)
}

// BatchDeleteCards 勾选批量逻辑删除未售卡密。
func (s *Server) BatchDeleteCards(ctx context.Context, r *v1.BatchDeleteCardsRequest) (*v1.BatchCardOperationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.BatchDelete(ctx, r)
	return result, domain.PublicError(err)
}

// BatchOperateCardsByScope 按批次或规格范围整批停用、启用或清理未售/已停用卡密。
func (s *Server) BatchOperateCardsByScope(ctx context.Context, r *v1.BatchOperateCardsByScopeRequest) (*v1.BatchCardOperationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.BatchOperateByScope(ctx, r)
	return result, domain.PublicError(err)
}

// TransferCards 将未售卡密在事务内解密重加密转移至目标规格。
func (s *Server) TransferCards(ctx context.Context, r *v1.TransferCardsRequest) (*v1.BatchCardOperationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionInventoryEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.inventory.Transfer(ctx, r)
	return result, domain.PublicError(err)
}

// ListAccounts 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ListAccounts(ctx context.Context, r *v1.AccountListRequest) (*v1.AccountList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionAssetView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.asset.ListUserAccounts(ctx, r)
	switch status.Code(err) {
	case codes.Unavailable, codes.PermissionDenied, codes.Unauthenticated:
		return nil, err
	}
	return result, domain.PublicError(err)
}

// AdjustPoints 执行对应后台授权领域操作并返回安全契约。
func (s *Server) AdjustPoints(ctx context.Context, r *v1.AdjustPointsRequest) (*v1.Entry, error) {
	ctx, dept, err := s.authorize(ctx, v1.PermissionAssetAdjust, r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	result, err := s.asset.Adjust(ctx, r, dept)
	return result, domain.PublicError(err)
}

// ReverseEntry 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ReverseEntry(ctx context.Context, r *v1.ReverseEntryRequest) (*v1.Entry, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionAssetReverse, "")
	if err != nil {
		return nil, err
	}
	result, err := s.asset.Reverse(ctx, r)
	return result, domain.PublicError(err)
}

// SetAccountStatus 执行对应后台授权领域操作并返回安全契约。
func (s *Server) SetAccountStatus(ctx context.Context, r *v1.SetAccountStatusRequest) (*v1.MutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionAssetFreeze, "")
	if err != nil {
		return nil, err
	}
	result, err := s.asset.SetStatus(ctx, r)
	return result, domain.PublicError(err)
}

// ListEntries 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ListEntries(ctx context.Context, r *v1.EntryListRequest) (*v1.EntryList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionAssetView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.asset.ListEntries(ctx, r, false)
	return result, domain.PublicError(err)
}

// ListOrders 执行对应后台授权领域操作并返回安全契约。
func (s *Server) ListOrders(ctx context.Context, r *v1.OrderListRequest) (*v1.OrderList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionOrderView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.order.List(ctx, r, false)
	if status.Code(err) == codes.Unavailable {
		return nil, err
	}
	return result, domain.PublicError(err)
}

// GetOrder 执行对应后台授权领域操作并返回安全契约。
func (s *Server) GetOrder(ctx context.Context, r *v1.IDRequest) (*v1.OrderDetail, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionOrderView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.order.Get(ctx, r.GetId(), false)
	return result, domain.PublicError(err)
}

// ListOrderBuyerOptions 在订单读取权限及买家数据范围内返回筛选选项。
func (s *Server) ListOrderBuyerOptions(ctx context.Context, r *v1.OrderBuyerOptionsRequest) (*v1.OrderBuyerOptions, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionOrderView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.order.BuyerOptions(ctx, r.GetKeyword())
	if status.Code(err) == codes.Unavailable {
		return nil, err
	}
	return result, domain.PublicError(err)
}

// Reconcile 执行对应后台授权领域操作并返回安全契约。
func (s *Server) Reconcile(ctx context.Context, r *v1.ReconcileRequest) (*v1.ReconcileResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionReconcileView, "")
	if err != nil {
		return nil, err
	}
	unposted := false
	if id, parseErr := domain.OptionalID(r.GetAccountId()); parseErr != nil {
		return nil, domain.PublicError(parseErr)
	} else if id != nil {
		unposted, err = s.asset.CheckUnpostedAccount(ctx, *id)
		if err != nil {
			return nil, domain.PublicError(err)
		}
	}
	result, err := s.reconcile.Check(ctx, r, unposted)
	return result, domain.PublicError(err)
}

// ListShopCategories 执行对应本人领域操作并返回安全契约。
func (s *Server) ListShopCategories(ctx context.Context, r *v1.Empty) (*v1.CategoryList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionShopView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.ListCategories(ctx, true)
	return result, domain.PublicError(err)
}

// ListShopProducts 执行对应本人领域操作并返回安全契约。
func (s *Server) ListShopProducts(ctx context.Context, r *v1.ProductListRequest) (*v1.ProductList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionShopView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.ListProducts(ctx, r, true)
	return result, domain.PublicError(err)
}

// GetShopProduct 执行对应本人领域操作并返回安全契约。
func (s *Server) GetShopProduct(ctx context.Context, r *v1.IDRequest) (*v1.ProductDetail, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionShopView, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.GetProduct(ctx, r.GetId(), true)
	return result, domain.PublicError(err)
}

// GetMyAsset 执行对应本人领域操作并返回安全契约。
func (s *Server) GetMyAsset(ctx context.Context, r *v1.Empty) (*v1.Account, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionMyAssets, "")
	if err != nil {
		return nil, err
	}
	result, err := s.asset.MyAsset(ctx)
	return result, domain.PublicError(err)
}

// ListMyEntries 执行对应本人领域操作并返回安全契约。
func (s *Server) ListMyEntries(ctx context.Context, r *v1.EntryListRequest) (*v1.EntryList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionMyAssets, "")
	if err != nil {
		return nil, err
	}
	result, err := s.asset.ListEntries(ctx, r, true)
	return result, domain.PublicError(err)
}

// Redeem 执行对应本人领域操作并返回安全契约。
func (s *Server) Redeem(ctx context.Context, r *v1.RedeemRequest) (*v1.OrderDetail, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionShopRedeem, "")
	if err != nil {
		return nil, err
	}
	result, err := s.order.Redeem(ctx, r)
	return result, domain.PublicError(err)
}

// PreviewShopPurchase 核验本人兑换权限并查询 VPN 规格的结算预览。
func (s *Server) PreviewShopPurchase(ctx context.Context, r *v1.ShopPurchasePreviewRequest) (*v1.ShopPurchasePreview, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionShopRedeem, "")
	if err != nil {
		return nil, err
	}
	result, err := s.order.PreviewPurchase(ctx, r)
	return result, domain.PublicError(err)
}

// ListMyOrders 执行对应本人领域操作并返回安全契约。
func (s *Server) ListMyOrders(ctx context.Context, r *v1.OrderListRequest) (*v1.OrderList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionMyOrders, "")
	if err != nil {
		return nil, err
	}
	result, err := s.order.List(ctx, r, true)
	return result, domain.PublicError(err)
}

// GetMyOrder 执行对应本人领域操作并返回安全契约。
func (s *Server) GetMyOrder(ctx context.Context, r *v1.IDRequest) (*v1.OrderDetail, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionMyOrders, "")
	if err != nil {
		return nil, err
	}
	result, err := s.order.Get(ctx, r.GetId(), true)
	return result, domain.PublicError(err)
}

// CancelMyVPNOrder 校验本人订单或兑换权限后，取消未生效 VPN 订单并按规则退还积分余额。
func (s *Server) CancelMyVPNOrder(ctx context.Context, r *v1.CancelMyVPNOrderRequest) (*v1.CancelMyVPNOrderResult, error) {
	ctx, _, err := s.authorizeAny(ctx, "", v1.PermissionMyOrders, v1.PermissionShopRedeem)
	if err != nil {
		return nil, err
	}
	result, err := s.order.CancelMyVPNOrder(ctx, r)
	return result, domain.PublicError(err)
}

// GetMyDelivery 执行对应本人领域操作并返回安全契约。
func (s *Server) GetMyDelivery(ctx context.Context, r *v1.IDRequest) (*v1.MyDelivery, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionMyDelivery, "")
	if err != nil {
		return nil, err
	}
	_ = grpc.SetHeader(ctx, metadata.Pairs("cache-control", "no-store"))
	result, err := s.order.Delivery(ctx, r.GetId())
	return result, domain.PublicError(err)
}

// MarkMyDeliveryUsed 标记或撤销本人订单指定卡密份的已使用状态并返回最新进度。
func (s *Server) MarkMyDeliveryUsed(ctx context.Context, r *v1.MarkDeliveryUsedRequest) (*v1.DeliveryUsageResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionMyDelivery, "")
	if err != nil {
		return nil, err
	}
	_ = grpc.SetHeader(ctx, metadata.Pairs("cache-control", "no-store"))
	result, err := s.order.MarkDeliveryUsed(ctx, r)
	return result, domain.PublicError(err)
}

// GetMyDownload 执行对应本人领域操作并返回安全契约。
func (s *Server) GetMyDownload(ctx context.Context, r *v1.IDRequest) (*v1.DownloadResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionMyDelivery, "")
	if err != nil {
		return nil, err
	}
	_ = grpc.SetHeader(ctx, metadata.Pairs("cache-control", "no-store"))
	result, err := s.files.Download(ctx, r.GetId())
	return result, domain.PublicError(err)
}

// ListSKUs 返回授权商品的规格，沿用商品父对象范围。
func (s *Server) ListSKUs(ctx context.Context, r *v1.IDRequest) (*v1.SKUList, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogView, "")
	if err != nil {
		return nil, err
	}
	p, err := s.catalog.GetProduct(ctx, r.GetId(), false)
	if err != nil {
		return nil, domain.PublicError(err)
	}
	return &v1.SKUList{Records: p.Skus}, nil
}

// BatchSetProductStatus 校验上架权限后批量调整商品上下架状态。
func (s *Server) BatchSetProductStatus(ctx context.Context, r *v1.BatchSetProductStatusRequest) (*v1.BatchProductMutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogPublish, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.BatchSetProductStatus(ctx, r)
	return result, domain.PublicError(err)
}

// BatchMoveProductCategory 校验编辑权限后批量迁移商品所属类目。
func (s *Server) BatchMoveProductCategory(ctx context.Context, r *v1.BatchMoveProductCategoryRequest) (*v1.BatchProductMutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogEdit, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.BatchMoveProductCategory(ctx, r)
	return result, domain.PublicError(err)
}

// BatchDeleteProducts 校验删除权限后批量逻辑删除非上架无引用商品。
func (s *Server) BatchDeleteProducts(ctx context.Context, r *v1.BatchDeleteProductsRequest) (*v1.BatchProductMutationResult, error) {
	ctx, _, err := s.authorize(ctx, v1.PermissionCatalogDelete, "")
	if err != nil {
		return nil, err
	}
	result, err := s.catalog.BatchDeleteProducts(ctx, r)
	return result, domain.PublicError(err)
}
