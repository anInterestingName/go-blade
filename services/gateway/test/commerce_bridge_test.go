// Package test 验证HTTP到Commerce/System普通gRPC链路、事务回放和本人取货。
package test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/glebarez/sqlite"
	cv1 "github.com/go-blade/api/proto/commerce/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	ct "github.com/go-blade/services/commerce/testkit"
	"github.com/go-blade/services/gateway/internal/config"
	"github.com/go-blade/services/gateway/internal/handler"
	"github.com/go-blade/services/gateway/internal/svc"
	st "github.com/go-blade/services/system/testkit"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func commerceSQLite(t *testing.T) *gorm.DB {
	t.Helper()
	db, e := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "bridge.db")), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent), TranslateError: true})
	require.NoError(t, e)
	pool, e := db.DB()
	require.NoError(t, e)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewAuditPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	return db
}

// TestCommerceRealHTTPBridge 验证网关JWT及内部RPC授权和HTTP重试；SQLite仅用于快速工程回归。
func TestCommerceRealHTTPBridge(t *testing.T) {
	systemDB, commerceDB := commerceSQLite(t), commerceSQLite(t)
	_, e := st.NewEmbeddedSystemServer(systemDB, nil)
	require.NoError(t, e)
	require.NoError(t, ct.CreateSQLiteSchema(t.Context(), commerceDB))
	exerciseCommerceBridge(t, systemDB, commerceDB)
}

func exerciseCommerceBridge(t *testing.T, systemDB, commerceDB *gorm.DB) {
	t.Helper()
	ctx := t.Context()
	// 只写独立测试库，主体7为部门经营人员，8/9为普通买家；无真实用户和真实卡密。
	require.NoError(t, systemDB.Exec("INSERT INTO blade_tenant(id,tenant_id,tenant_name,status,is_deleted) VALUES(700,'shop','test',1,0)").Error)
	require.NoError(t, systemDB.Exec("INSERT INTO blade_role(id,tenant_id,role_name,role_alias,data_scope_type,status,is_deleted) VALUES(701,'shop','operator','operator',3,1,0),(702,'shop','shop member','shop_member',0,1,0),(703,'shop','test administrator','administrator',1,1,0)").Error)
	for _, user := range []struct{ id, role int64 }{{7, 701}, {8, 702}, {9, 702}, {10, 703}} {
		u, role := user.id, fmt.Sprint(user.role)
		require.NoError(t, systemDB.Exec("INSERT INTO blade_user(id,tenant_id,account,password,name,dept_id,role_id,status,is_deleted) VALUES(?,'shop',?,'synthetic','test',81,?,1,0)", u, fmt.Sprintf("user%d", u), role).Error)
	}
	actions := []string{"commerce:catalog:view", "commerce:catalog:edit", "commerce:catalog:publish", "commerce:inventory:import", "commerce:asset:adjust", "commerce:order:view",
		cv1.PermissionSettingsView, cv1.PermissionSettingsEdit}
	for n, action := range actions {
		require.NoError(t, systemDB.Exec("INSERT INTO blade_menu(id,code,name,category,action,status,is_deleted) VALUES(?,?,?,2,?,1,0)", 800+n, fmt.Sprintf("test_%d", n), "test", action).Error)
		require.NoError(t, systemDB.Exec("INSERT INTO blade_role_menu(id,role_id,menu_id) VALUES(?,701,?)", 900+n, 800+n).Error)
	}
	for index, action := range []string{cv1.PermissionShopView, cv1.PermissionShopRedeem, cv1.PermissionMyAssets, cv1.PermissionMyOrders, cv1.PermissionMyDelivery} {
		require.NoError(t, systemDB.Exec("INSERT INTO blade_menu(id,code,name,category,action,status,is_deleted) VALUES(?,?,?,2,?,1,0)", 820+index, fmt.Sprintf("test_self_%d", index), "test", action).Error)
		require.NoError(t, systemDB.Exec("INSERT INTO blade_role_menu(id,role_id,menu_id) VALUES(?,702,?)", 920+index, 820+index).Error)
	}
	require.NoError(t, systemDB.Exec("INSERT INTO blade_menu(id,parent_id,code,name,path,component,category,status,is_deleted) VALUES(830,0,'commerce-test','商城','/commerce','Layout',1,1,0),(831,830,'shop-test','商品兑换','/commerce/shop','views/commerce/shop',1,1,0)").Error)
	require.NoError(t, systemDB.Exec("INSERT INTO blade_role_menu(id,role_id,menu_id) VALUES(930,701,830),(931,701,831),(932,702,830),(933,702,831),(934,703,830),(935,703,831)").Error)
	var buyerLabelCalls atomic.Int64
	var businessAccessCalls atomic.Int64
	systemServer := rpc.NewServer(grpc.ChainUnaryInterceptor(func(ctx context.Context, request any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if info.FullMethod == sv1.SystemService_ResolveBusinessAccess_FullMethodName {
			businessAccessCalls.Add(1)
		}
		if info.FullMethod == sv1.SystemService_ResolveReferencedUserLabels_FullMethodName {
			buyerLabelCalls.Add(1)
		}
		return next(ctx, request)
	}))
	sv1.RegisterSystemServiceServer(systemServer, st.NewSystemServerForExistingSchema(systemDB))
	systemListen, e := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, e)
	go systemServer.Serve(systemListen)
	t.Cleanup(systemServer.Stop)
	sysConn, e := rpc.Dial(systemListen.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, e)
	t.Cleanup(func() { sysConn.Close() })
	key := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32)))
	hash := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	registrations, machineIssuer, memberRules := memberRegistration(t)
	service, auth, dispatch, e := ct.NewEmbeddedCommerceWithFulfillment(t, commerceDB, "shop", sv1.NewSystemServiceClient(sysConn), key, hash, registrations, machineIssuer, memberRules)
	require.NoError(t, e)
	var drop atomic.Bool
	commerceServer := rpc.NewServer(grpc.ChainUnaryInterceptor(auth, func(ctx context.Context, r any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		out, e := next(ctx, r)
		if e == nil && info.FullMethod == cv1.CommerceService_Redeem_FullMethodName && drop.CompareAndSwap(false, true) {
			return nil, status.Error(codes.DeadlineExceeded, "synthetic post-commit lost response")
		}
		return out, e
	}))
	cv1.RegisterCommerceServiceServer(commerceServer, service)
	commerceListen, e := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, e)
	go commerceServer.Serve(commerceListen)
	t.Cleanup(commerceServer.Stop)
	disabled := false
	c := config.Config{CommerceTenantID: "shop", Auth: config.AuthConfig{AccessSecret: "commerce-test-only-secret-at-least32"}}
	c.Redis.Enabled = &disabled
	c.MQ.Enabled = &disabled
	c.Upstreams.System = rpc.ClientConfig{Target: systemListen.Addr().String(), DisableBreaker: true}
	c.Upstreams.Commerce = rpc.ClientConfig{Target: commerceListen.Addr().String(), DisableBreaker: true}
	gateway := svc.NewServiceContext(c)
	t.Cleanup(gateway.Close)
	// 保留已缓存的网关权限，验证撤权由统一 System 二次检查拦截。
	gateway.PermCache = cache.NewCache[[]string](cache.Options{Prefix: "test-commerce-bridge"})
	httpServer := rest.MustNewServer(rest.RestConf{Host: "127.0.0.1", Port: 0})
	t.Cleanup(httpServer.Stop)
	handler.RegisterHandlers(httpServer, gateway)
	tokens := map[int64]string{}
	for _, id := range []int64{7, 8, 9, 10} {
		res, e := gateway.JWTHandler.GenerateTokenCtx(ctx, jwt.TokenPayload{TenantID: "shop", UserID: id, DeptID: 999, RoleName: "admin"})
		require.NoError(t, e)
		tokens[id] = res.AccessToken
	}
	call := func(uid int64, method, path string, body any, key string) map[string]any {
		raw, e := json.Marshal(body)
		require.NoError(t, e)
		r := httptest.NewRequest(method, path, strings.NewReader(string(raw)))
		r.Header.Set("Blade-Auth", "bearer "+tokens[uid])
		r.Header.Set("Content-Type", "application/json")
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		httpServer.ServeHTTP(w, r)
		if strings.HasPrefix(path, "/blade-commerce/") {
			require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		}
		var out map[string]any
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out
	}
	success := func(out map[string]any) map[string]any {
		require.Equal(t, true, out["success"], "code=%v message=%v", out["code"], out["msg"])
		return out["data"].(map[string]any)
	}
	routeList := func(uid int64) []any {
		return success(call(uid, "GET", "/blade-system/menu/routes", nil, ""))["routes"].([]any)
	}
	require.Empty(t, routeList(7), "只勾选页面而未授予查看权限，不能进入商品兑换且不暴露空商城目录")
	selfRoutes := routeList(8)
	require.Len(t, selfRoutes, 2)
	require.Equal(t, "Layout", selfRoutes[0].(map[string]any)["component"])
	require.Equal(t, "/commerce/shop", selfRoutes[1].(map[string]any)["path"])
	require.Len(t, routeList(10), 2, "实时超管权限应适用于已授予的自助菜单")
	post := func(path string, body any) map[string]any {
		return success(call(7, "POST", "/blade-commerce/"+path, body, ""))
	}
	category := post("category/submit", map[string]any{"name": "test category", "status": 1})["id"]
	product := post("product/submit", map[string]any{"category_id": category, "code": "BRIDGE_PRODUCT", "name": "test product", "delivery_type": "CARD"})
	sku := post("product/sku/submit", map[string]any{"product_id": product["id"], "code": "BRIDGE_SKU", "name": "test sku", "points_price": "10", "status": 1})
	synthetic := "SYNTHETIC_CARD_FOR_ISOLATED_BRIDGE"
	preview := post("inventory/preview", map[string]any{"sku_id": sku["id"], "contents": []string{synthetic}, "source_name": "test"})
	post("inventory/import", map[string]any{"sku_id": sku["id"], "contents": []string{synthetic}, "source_name": "test", "preview_digest": preview["preview_digest"], "request_id": "bridge_import_0001"})
	post("asset/adjust", map[string]any{"owner_id": "8", "asset_type": "POINTS", "delta": "20", "reason": "isolated test", "request_id": "bridge_credit_0001"})
	post("product/status", map[string]any{"id": product["id"], "status": 2, "lock_version": product["lock_version"]})
	require.Equal(t, false, call(7, "GET", "/blade-commerce/shop/products", nil, "")["success"])
	detail := success(call(8, "GET", "/blade-commerce/shop/product?id="+product["id"].(string), nil, ""))
	revision := detail["skus"].([]any)[0].(map[string]any)["sale_revision"]
	redeem := map[string]any{"sku_id": sku["id"], "quantity": 1, "sale_revision": revision, "settlement_method": "POINTS"}
	first := call(8, "POST", "/blade-commerce/shop/redeem", redeem, "bridge_redeem_0001")
	require.Equal(t, false, first["success"])
	order := success(call(8, "POST", "/blade-commerce/shop/redeem", redeem, "bridge_redeem_0001"))
	again := success(call(8, "POST", "/blade-commerce/shop/redeem", redeem, "bridge_redeem_0001"))
	require.Equal(t, order, again)
	orderID := order["order"].(map[string]any)["id"].(string)
	orders := success(call(8, "GET", "/blade-commerce/me/orders", nil, ""))
	require.EqualValues(t, 1, orders["total"])
	balance := success(call(8, "GET", "/blade-commerce/me/assets", nil, ""))
	require.Equal(t, "10", balance["available"])
	delivery := success(call(8, "GET", "/blade-commerce/me/deliveries?id="+orderID, nil, ""))
	require.Equal(t, synthetic, delivery["records"].([]any)[0].(map[string]any)["card_content"])
	require.Equal(t, false, call(9, "GET", "/blade-commerce/me/deliveries?id="+orderID, nil, "")["success"])
	success(call(10, "GET", "/blade-commerce/shop/products", nil, ""))
	require.Equal(t, false, call(10, "GET", "/blade-commerce/me/deliveries?id="+orderID, nil, "")["success"])
	registered := call(7, "GET", "/blade-commerce/product/fulfillment/providers", nil, "")
	require.Equal(t, true, registered["success"])
	require.Equal(t, "member", registered["data"].([]any)[0].(map[string]any)["code"])
	require.Equal(t, false, call(8, "GET", "/blade-commerce/product/fulfillment/providers", nil, "")["success"])
	memberVersions := success(call(7, "GET", "/blade-commerce/product/fulfillment/versions?provider_code=member", nil, ""))
	memberVersion := memberVersions["records"].([]any)[0].(map[string]any)["version_id"]
	member := post("product/submit", map[string]any{"category_id": category, "code": "BRIDGE_MEMBER", "name": "模拟会员", "delivery_type": "SERVICE"})
	memberSKU := post("product/sku/submit", map[string]any{"product_id": member["id"], "code": "BRIDGE_MEMBER_MONTH", "name": "黄金会员", "points_price": "10", "status": 1, "provider_code": "member", "entitlement_version_id": memberVersion})
	post("product/status", map[string]any{"id": member["id"], "status": 2, "lock_version": member["lock_version"]})
	memberDetail := success(call(8, "GET", "/blade-commerce/shop/product?id="+member["id"].(string), nil, ""))
	memberOffer := memberDetail["skus"].([]any)[0].(map[string]any)
	require.NotContains(t, memberOffer, "provider_code")
	require.Equal(t, "会员月卡", memberOffer["entitlement_version"].(map[string]any)["title"])
	memberRequest := map[string]any{"sku_id": memberSKU["id"], "quantity": 1, "sale_revision": memberOffer["sale_revision"], "settlement_method": "POINTS"}
	memberOrder := success(call(8, "POST", "/blade-commerce/shop/redeem", memberRequest, "bridge_member_0001"))
	memberOrderID := memberOrder["order"].(map[string]any)["id"].(string)
	require.Equal(t, "SETTLED", memberOrder["order"].(map[string]any)["settlement_status"])
	require.Equal(t, "DISPATCH_PENDING", memberOrder["fulfillment"].(map[string]any)["status"])
	dispatched, e := dispatch(ctx)
	require.NoError(t, e)
	require.True(t, dispatched)
	after := success(call(8, "GET", "/blade-commerce/me/order?id="+memberOrderID, nil, ""))
	require.Equal(t, "DELIVERED", after["fulfillment"].(map[string]any)["status"])
	require.Equal(t, after, success(call(8, "POST", "/blade-commerce/shop/redeem", memberRequest, "bridge_member_0001")))
	require.Equal(t, "0", success(call(8, "GET", "/blade-commerce/me/assets", nil, ""))["available"])
	policy := success(call(7, "GET", "/blade-commerce/settings/policy", nil, ""))
	require.Equal(t, "0", policy["lock_version"])
	post("settings/policy", map[string]any{"default_exchange_notice": "本租户须知", "lock_version": policy["lock_version"]})
	require.Equal(t, "本租户须知", success(call(8, "GET", "/blade-commerce/shop/policy", nil, ""))["effective_exchange_notice"])
	published := post("product/onestop-submit", map[string]any{"category_id": category, "name": "网关上货", "delivery_type": "CARD",
		"points_price": "10", "publish": true, "notice_mode": "prepend", "exchange_notice": "单品须知", "highlights": []string{"卖点"},
		"initial_cards": []string{"synthetic-bridge-initial-card"}})
	visible := success(call(8, "GET", "/blade-commerce/shop/product?id="+published["id"].(string), nil, ""))
	require.Equal(t, "单品须知\n\n本租户须知", visible["product"].(map[string]any)["effective_exchange_notice"])
	require.Equal(t, []any{"卖点"}, visible["product"].(map[string]any)["highlights"])
	copied := post("product/duplicate", map[string]any{"id": published["id"], "lock_version": published["lock_version"]})
	require.Equal(t, false, call(8, "GET", "/blade-commerce/shop/product?id="+copied["id"].(string), nil, "")["success"])
	require.NoError(t, systemDB.Exec("UPDATE blade_menu SET status=0 WHERE id=820").Error)
	require.Equal(t, false, call(8, "GET", "/blade-commerce/shop/products", nil, "")["success"])
	require.Empty(t, routeList(8), "已停用的查看权限应同时关闭动态入口且不暴露空商城目录")
	adminOrder := success(call(7, "GET", "/blade-commerce/order/detail?id="+orderID, nil, ""))
	expectedLabels := map[string]any{"buyer_id": map[string]any{"items": []any{map[string]any{"value": "8", "label": "test"}}}}
	require.Equal(t, expectedLabels, adminOrder["order"].(map[string]any)["translations"])
	beforeLabels := buyerLabelCalls.Load()
	beforeAccess := businessAccessCalls.Load()
	adminList := success(call(7, "GET", "/blade-commerce/order/list", nil, ""))
	require.Len(t, adminList["records"], 2)
	require.Equal(t, beforeLabels+1, buyerLabelCalls.Load())
	require.Equal(t, beforeAccess+1, businessAccessCalls.Load())
	for _, entry := range adminList["records"].([]any) {
		require.Equal(t, expectedLabels, entry.(map[string]any)["translations"])
	}
	options := success(call(7, "GET", "/blade-commerce/order/buyer-options?keyword=user", nil, ""))
	require.Equal(t, []any{map[string]any{"value": "8", "label": "test · user8"}}, options["records"])
	beforeLabels = buyerLabelCalls.Load()
	require.Equal(t, false, call(8, "GET", "/blade-commerce/order/buyer-options?keyword=user", nil, "")["success"])
	require.Equal(t, beforeLabels, buyerLabelCalls.Load())
	require.NotContains(t, orders["records"].([]any)[0], "translations")
	raw, e := json.Marshal(adminOrder)
	require.NoError(t, e)
	require.NotContains(t, string(raw), synthetic)
	// 后端二次授权拒绝已停用action，即使网关按钮查询仍含旧action。
	require.NoError(t, systemDB.Exec("UPDATE blade_menu SET status=2 WHERE action='commerce:inventory:import'").Error)
	require.Equal(t, false, call(7, "POST", "/blade-commerce/inventory/preview", map[string]any{"sku_id": sku["id"], "contents": []string{synthetic}, "source_name": "test"}, "")["success"])
	require.Equal(t, false, call(7, "POST", "/blade-commerce/product/onestop-submit", map[string]any{
		"category_id": category, "name": "无库存权限", "delivery_type": "CARD", "points_price": "10",
		"initial_cards": []string{"synthetic-bridge-initial-card"},
	}, "")["success"])
	// 新开户按System当前目标部门；存量账户按开户快照，不因目标调岗改写历史归属。
	require.NoError(t, systemDB.Exec("UPDATE blade_user SET dept_id=82 WHERE id IN (8,9)").Error)
	movedBuyer := success(call(7, "GET", "/blade-commerce/order/detail?id="+orderID, nil, ""))
	require.Equal(t, expectedLabels, movedBuyer["order"].(map[string]any)["translations"])
	require.Equal(t, false, call(7, "POST", "/blade-commerce/asset/adjust", map[string]any{"owner_id": "9", "asset_type": "POINTS", "delta": "1", "reason": "outside scope", "request_id": "bridge_outside_001"}, "")["success"])
	post("asset/adjust", map[string]any{"owner_id": "8", "asset_type": "POINTS", "delta": "1", "reason": "existing snapshot", "request_id": "bridge_snapshot_01"})
	require.NoError(t, systemDB.Exec("UPDATE blade_user SET dept_id=82 WHERE id=7").Error)
	outside := success(call(7, "GET", "/blade-commerce/order/list", nil, ""))
	require.EqualValues(t, 0, outside["total"])
	require.Equal(t, false, call(7, "GET", "/blade-commerce/order/detail?id="+orderID, nil, "")["success"])
	require.Empty(t, success(call(7, "GET", "/blade-commerce/order/buyer-options?keyword=user8", nil, ""))["records"])
	// 内部RPC使用转发身份实时授权，不要求调用方证书；重复身份仍拒绝。
	direct := jwt.WithClaims(tenant.WithTenant(ctx, "shop"), &jwt.BladeClaims{TenantID: "shop", UserID: 7})
	access, e := gateway.SystemClient.ResolveBusinessAccess(direct, &sv1.ResolveBusinessAccessRequest{Permission: "commerce:catalog:view"})
	require.NoError(t, e)
	require.True(t, access.Allowed)
	require.EqualValues(t, 82, access.DeptId)
	rawSysConn, e := grpc.NewClient(systemListen.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, e)
	t.Cleanup(func() { rawSysConn.Close() })
	duplicate := metadata.NewOutgoingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, "shop", rpc.MetadataTenantID, "shop", rpc.MetadataUserID, "7"))
	_, e = sv1.NewSystemServiceClient(rawSysConn).ResolveBusinessAccess(duplicate, &sv1.ResolveBusinessAccessRequest{Permission: "commerce:catalog:view"})
	require.Equal(t, codes.Unauthenticated, status.Code(e))
	require.NoError(t, systemDB.Exec("UPDATE blade_menu SET status=2 WHERE action='commerce:order:view'").Error)
	beforeLabels = buyerLabelCalls.Load()
	_, e = gateway.CommerceClient.ListOrderBuyerOptions(direct, &cv1.OrderBuyerOptionsRequest{Keyword: "user8"})
	require.Equal(t, codes.PermissionDenied, status.Code(e))
	require.Equal(t, beforeLabels, buyerLabelCalls.Load())
	require.NoError(t, systemDB.Exec("UPDATE blade_tenant SET status=2 WHERE tenant_id='shop'").Error)
	require.Equal(t, false, call(8, "GET", "/blade-commerce/me/assets", nil, "")["success"])
	require.Equal(t, false, call(10, "GET", "/blade-commerce/category/list", nil, "")["success"])
	audit, e := json.Marshal(gateway.AuditRecorder.Entries())
	require.NoError(t, e)
	require.NotContains(t, string(audit), synthetic)
	require.NotContains(t, string(audit), "synthetic-bridge-initial-card")
	require.Contains(t, string(audit), "bridge_redeem_0001")
}
