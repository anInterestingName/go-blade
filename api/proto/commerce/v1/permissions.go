// Package commercev1 提供商城 RPC 与接口授权契约。
package commercev1

const (
	// PermissionCatalogView 允许查看后台商品目录。
	PermissionCatalogView = "commerce:catalog:view"
	// PermissionCatalogEdit 允许维护商品目录。
	PermissionCatalogEdit = "commerce:catalog:edit"
	// PermissionCatalogDelete 允许删除目录数据。
	PermissionCatalogDelete = "commerce:catalog:delete"
	// PermissionCatalogPublish 允许调整商品上下架状态。
	PermissionCatalogPublish = "commerce:catalog:publish"
	// PermissionCatalogFile 允许绑定商品交付资料。
	PermissionCatalogFile = "commerce:catalog:file"
	// PermissionInventoryView 允许查看卡密库存。
	PermissionInventoryView = "commerce:inventory:view"
	// PermissionInventoryImport 允许预览和导入卡密。
	PermissionInventoryImport = "commerce:inventory:import"
	// PermissionInventoryEdit 允许调整库存状态。
	PermissionInventoryEdit = "commerce:inventory:edit"
	// PermissionAssetView 允许查看后台积分账户与流水。
	PermissionAssetView = "commerce:asset:view"
	// PermissionAssetAdjust 允许调整积分。
	PermissionAssetAdjust = "commerce:asset:adjust"
	// PermissionAssetReverse 允许冲正积分流水。
	PermissionAssetReverse = "commerce:asset:reverse"
	// PermissionAssetFreeze 允许调整积分账户状态。
	PermissionAssetFreeze = "commerce:asset:freeze"
	// PermissionOrderView 允许查看后台订单。
	PermissionOrderView = "commerce:order:view"
	// PermissionReconcileView 允许执行只读对账。
	PermissionReconcileView = "commerce:reconcile:view"
	// PermissionShopView 允许查看可兑换目录与商品规格。
	PermissionShopView = "commerce:shop:view"
	// PermissionShopRedeem 允许使用本人积分提交兑换。
	PermissionShopRedeem = "commerce:shop:redeem"
	// PermissionMyAssets 允许查看本人账户及流水。
	PermissionMyAssets = "commerce:me:assets"
	// PermissionMyOrders 允许查看本人订单列表及详情。
	PermissionMyOrders = "commerce:me:orders"
	// PermissionMyDelivery 允许获取本人订单交付及下载授权。
	PermissionMyDelivery = "commerce:me:delivery"
	// PermissionSettingsView 允许查看当前租户的商城设置。
	PermissionSettingsView = "commerce:settings:view"
	// PermissionSettingsEdit 允许修改当前租户的商城设置。
	PermissionSettingsEdit = "commerce:settings:edit"
	// PermissionPaymentSettingsView 允许查看租户支付配置、商户、绑定和充值档位。
	PermissionPaymentSettingsView = "commerce:payment:settings:view"
	// PermissionPaymentSettingsEdit 允许修改租户支付总开关、商户、绑定和充值档位。
	PermissionPaymentSettingsEdit = "commerce:payment:settings:edit"
	// PermissionMyRecharge 允许买家获取充值选项、发起充值及查询本人充值单。
	PermissionMyRecharge = "commerce:me:recharge"
	// PermissionRechargeView 允许运营查看租户充值订单列表及详情。
	PermissionRechargeView = "commerce:payment:recharge:view"
	// PermissionRechargeRefund 允许运营对已支付充值单发起或重试退款。
	PermissionRechargeRefund = "commerce:payment:refund"
	// PermissionPaymentReconcileView 允许运营查看支付对账差异列表。
	PermissionPaymentReconcileView = "commerce:payment:reconcile:view"
	// PermissionPaymentReconcileResolve 允许运营处置并关闭支付对账差异记录。
	PermissionPaymentReconcileResolve = "commerce:payment:reconcile:resolve"
	// PermissionPromoView 允许运营查看充值优惠活动、批次、优惠码与使用记录。
	PermissionPromoView = "commerce:promo:view"
	// PermissionPromoEdit 允许运营维护充值优惠活动规则、状态与总开关。
	PermissionPromoEdit = "commerce:promo:edit"
	// PermissionPromoCodeGenerate 允许运营创建优惠码、单码作废与整批作废。
	PermissionPromoCodeGenerate = "commerce:promo:code:generate"
	// PermissionPromoCodeExport 允许运营导出批次优惠码 CSV。
	PermissionPromoCodeExport = "commerce:promo:code:export"
)

// IsSettingsPermission 判断权限是否为商城设置的精确动作权限。
func IsSettingsPermission(permission string) bool {
	return permission == PermissionSettingsView || permission == PermissionSettingsEdit
}

// SelfServiceMenuPermission 返回个人商城叶子菜单的查看权限。
func SelfServiceMenuPermission(path string) string {
	switch path {
	case "/commerce/shop":
		return PermissionShopView
	case "/commerce/my-assets":
		return PermissionMyAssets
	case "/commerce/my-orders":
		return PermissionMyOrders
	default:
		return ""
	}
}

// SelfServicePermission 返回个人商城 RPC 所需的操作权限码。
func SelfServicePermission(fullMethod string) string {
	switch fullMethod {
	case CommerceService_ListShopCategories_FullMethodName, CommerceService_ListShopProducts_FullMethodName, CommerceService_GetShopProduct_FullMethodName,
		CommerceService_GetBuyerShopPolicy_FullMethodName, CommerceService_GetShopCover_FullMethodName:
		return PermissionShopView
	case CommerceService_Redeem_FullMethodName, CommerceService_PreviewShopPurchase_FullMethodName:
		return PermissionShopRedeem
	case CommerceService_GetMyAsset_FullMethodName, CommerceService_ListMyEntries_FullMethodName:
		return PermissionMyAssets
	case CommerceService_ListMyOrders_FullMethodName, CommerceService_GetMyOrder_FullMethodName:
		return PermissionMyOrders
	case CommerceService_GetMyDelivery_FullMethodName, CommerceService_MarkMyDeliveryUsed_FullMethodName, CommerceService_GetMyDownload_FullMethodName:
		return PermissionMyDelivery
	default:
		return ""
	}
}
