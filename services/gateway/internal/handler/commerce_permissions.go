// Package handler 显式映射商城后端action至Saber按钮，保留后端原action供既有调用方使用。
package handler

import (
	v1 "github.com/go-blade/api/proto/commerce/v1"
)

var commerceButtonMap = map[string]string{
	v1.PermissionCatalogView:     "commerce_catalog_view",
	v1.PermissionCatalogEdit:     "commerce_catalog_edit",
	v1.PermissionCatalogDelete:   "commerce_catalog_delete",
	v1.PermissionCatalogPublish:  "commerce_catalog_publish",
	v1.PermissionCatalogFile:     "commerce_catalog_file",
	v1.PermissionInventoryView:   "commerce_inventory_view",
	v1.PermissionInventoryImport: "commerce_inventory_import",
	v1.PermissionInventoryEdit:   "commerce_inventory_edit",
	v1.PermissionAssetView:       "commerce_asset_view",
	v1.PermissionAssetAdjust:     "commerce_asset_adjust",
	v1.PermissionAssetReverse:    "commerce_asset_reverse",
	v1.PermissionAssetFreeze:     "commerce_asset_freeze",
	v1.PermissionOrderView:       "commerce_order_view",
	v1.PermissionReconcileView:   "commerce_reconcile_view",
	v1.PermissionShopView:        "commerce_shop_view",
	v1.PermissionShopRedeem:      "commerce_shop_redeem",
	v1.PermissionMyAssets:        "commerce_me_assets",
	v1.PermissionMyOrders:        "commerce_me_orders",
	v1.PermissionMyDelivery:      "commerce_me_delivery",
}

func commerceButtonAliases(actions []string) []string {
	out := make([]string, 0, len(actions)*2)
	seen := map[string]bool{}
	for _, action := range actions {
		for _, v := range []string{action, commerceButtonMap[action]} {
			if v != "" && !seen[v] {
				seen[v] = true
				out = append(out, v)
			}
		}
	}
	return out
}
