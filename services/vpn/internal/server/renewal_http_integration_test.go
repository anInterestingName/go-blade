//go:build integration

// Package server 验证续期通过网关、商城、VPN 和面板的持久链路。
package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	ct "github.com/go-blade/services/commerce/testkit"
	gt "github.com/go-blade/services/gateway/testkit"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type renewalSystem struct {
	sv1.UnimplementedSystemServiceServer
}

// GetUser 返回隔离测试中的有效买家及入口权限。
func (renewalSystem) GetUser(ctx context.Context, req *sv1.GetUserRequest) (*sv1.GetUserResponse, error) {
	return &sv1.GetUserResponse{
		User:  &sv1.UserInfo{Id: req.GetUserId(), TenantId: tenant.FromTenant(ctx), RoleId: "1", Status: 1, DeptId: 12},
		Roles: []string{"administrator"}, Permissions: []string{v1.PermissionSubscriptionView, v1.PermissionSubscriptionLink},
	}, nil
}

// ResolveBusinessAccess 为隔离用例返回当前操作者和目标归属。
func (renewalSystem) ResolveBusinessAccess(ctx context.Context, req *sv1.ResolveBusinessAccessRequest) (*sv1.ResolveBusinessAccessResponse, error) {
	return subscriptionFixtureAccess(ctx, req)
}

type renewalSales struct{ on atomic.Bool }

type renewalRuntimeSettings struct{ defaultOperatorGrantReader }

// GetBool 在隔离环境开启订阅链接读取并保留其余开关的默认值。
func (r renewalRuntimeSettings) GetBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	if def.Key == v1.KeySelfLinkEnabled {
		return settings.BoolResult{Value: true}, nil
	}
	return r.defaultOperatorGrantReader.GetBool(ctx, def, mode)
}

// GetBool 提供可暂停新单的权威销售状态。
func (r *renewalSales) GetBool(_ context.Context, _ settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	return settings.BoolResult{Value: r.on.Load()}, nil
}

func renewalTestRPC(t *testing.T, register func(*grpc.Server), options ...grpc.ServerOption) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	checkErr(t, err)
	server := rpc.NewServer(options...)
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

// TestPostgreSQLVPNRenewalHTTP 验证从 JWT 网关到 HTTPS 面板及退款账本的续期。
func TestPostgreSQLVPNRenewalHTTP(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	operator := fixtureIdentity(t, "shop", 7)
	platform := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	panel := newRoutingPanel(t, "renewal-http", "vless")
	dir := t.TempDir()
	ca, keyFile := filepath.Join(dir, "panel.pem"), filepath.Join(dir, "keys.json")
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	checkErr(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: panel.Certificate().Raw}), 0600))
	checkErr(t, os.WriteFile(keyFile, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, key)), 0600))
	systemTarget := renewalTestRPC(t, func(server *grpc.Server) {
		sv1.RegisterSystemServiceServer(server, renewalSystem{})
	})
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: systemTarget})
	checkErr(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	system := sv1.NewSystemServiceClient(conn)
	vpn := New(system, nil, db)
	checkErr(t, vpn.EnablePanelStore(config.PanelStoreConfig{KeyFile: keyFile, CAFile: ca, AllowedOrigins: []string{panel.URL}}, true))
	t.Cleanup(vpn.ClosePanelStore)
	vpn.EnableAccountManagement(nil, "")
	vpn.EnableSubscriptions()
	vpn.SetRuntimeSettings(renewalRuntimeSettings{})
	boundPanel, err := vpn.SavePanel(platform, &v1.SavePanelRequest{
		Key: "renewal", Name: "Renewal", Enabled: true, Origin: panel.URL, CreateProtocol: "vless",
		Username: "renewal-http", Password: "renewal-http-secret",
	})
	checkErr(t, err)
	plan := bindingTestPlan(t, operator, vpn, "http-renewal", "")
	otherPlan := bindingTestPlan(t, operator, vpn, "http-renewal-other", "")
	for _, id := range []int64{plan.Id, otherPlan.Id} {
		_, err := vpn.SetPanelPlanBinding(platform, &v1.SetPanelPlanBindingRequest{
			PanelId: boundPanel.Id, PlanId: id, TenantId: "shop", Enabled: true,
		})
		checkErr(t, err)
	}
	catalog, err := vpn.RefreshPanelInbounds(platform, &v1.PanelIDRequest{Id: boundPanel.Id})
	checkErr(t, err)
	nodeID := make(map[string]int64)
	for _, node := range catalog.GetRecords() {
		nodeID[node.Tag] = node.Id
	}
	checkErr(t, panelInbounds(platform, db, snowflake.ID(boundPanel.Id)).Update("status", inboundPublished).Error)
	publishNodes := func(plan *v1.PlanView, terms *v1.PlanTerms, ids ...int64) *v1.PlanView {
		t.Helper()
		draft, err := vpn.SavePlanDraft(operator, &v1.SavePlanDraftRequest{
			Plan: &v1.PlanRevisionRequest{Id: plan.Id, Revision: plan.Revision}, Terms: terms,
			InboundSelection: &v1.PlanInboundSelection{PanelId: boundPanel.Id, InboundIds: ids},
		})
		checkErr(t, err)
		published, err := vpn.PublishPlan(operator, &v1.PlanRevisionRequest{Id: plan.Id, Revision: draft.Revision})
		checkErr(t, err)
		return published
	}
	plan = publishNodes(plan, &v1.PlanTerms{Name: "基础版", DurationDays: 30, QuotaBytes: 1000}, nodeID["Hong Kong"])
	versions, err := (&fulfillmentBackend{vpn: vpn}).ListEntitlementVersions(operator, &fv1.ListEntitlementVersionsRequest{Current: 1, Size: 10})
	checkErr(t, err)
	require.Equal(t, []string{"Hong Kong"}, versions.GetRecords()[0].GetNodeNames())
	fulfillmentRules := []rpctest.TestMachineRule{{
		Target:   "vpn",
		Methods:  []string{"/fulfillment.v1.FulfillmentService/*"},
		Scope:    "blade.rpc.vpn.fulfillment",
		Callers:  []string{"commerce"},
		Identity: "machine",
	}}
	machineIssuer := rpctest.NewTestMachineIssuer(t, "commerce", "vpn")
	vpnTarget := renewalTestRPC(t, func(server *grpc.Server) {
		v1.RegisterVPNServiceServer(server, vpn)
		fv1.RegisterFulfillmentServiceServer(server, NewFulfillment(vpn, system, []string{"shop"}))
	}, grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/fulfillment.v1.FulfillmentService/") {
			return machineIssuer.ServerInterceptor(t, "vpn", fulfillmentRules)(ctx, req, info, handler)
		}
		return handler(ctx, req)
	}))
	sales := &renewalSales{}
	sales.on.Store(true)
	providers := map[string]ct.FulfillmentProvider{"vpn": {
		Name: "VPN", RPC: rpc.ClientConfig{Target: vpnTarget}, TenantIDs: []string{"shop"},
	}}
	hash := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	commerce, authorize, dispatch, err := ct.NewEmbeddedCommerceWithFulfillment(t, db, "shop", system, key, hash, providers, machineIssuer, fulfillmentRules, sales)
	checkErr(t, err)
	commerceTarget := renewalTestRPC(t, func(server *grpc.Server) {
		cv1.RegisterCommerceServiceServer(server, commerce)
	}, grpc.ChainUnaryInterceptor(authorize))
	gateway, mint := gt.CommerceVPNGateway(t, "shop", systemTarget, commerceTarget, vpnTarget)
	token := func(tid string, id int64) string {
		token, err := mint(t.Context(), jwt.TokenPayload{TenantID: tid, UserID: id, RoleName: "administrator"})
		checkErr(t, err)
		return token
	}
	admin, buyer := token("shop", 7), token("shop", 22)
	call := func(auth, method, path string, body map[string]any) map[string]any {
		t.Helper()
		raw, err := json.Marshal(body)
		checkErr(t, err)
		req := httptest.NewRequest(method, path, strings.NewReader(string(raw))).WithContext(t.Context())
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Blade-Auth", "bearer "+auth)
		out := httptest.NewRecorder()
		gateway.ServeHTTP(out, req)
		var envelope map[string]any
		checkErr(t, json.Unmarshal(out.Body.Bytes(), &envelope))
		return envelope
	}
	data := func(result map[string]any) map[string]any {
		t.Helper()
		if result["success"] != true {
			t.Fatalf("HTTP 业务失败 %v", result)
		}
		return result["data"].(map[string]any)
	}
	adminPost := func(path string, body map[string]any) map[string]any {
		return data(call(admin, http.MethodPost, "/blade-commerce/"+path, body))
	}
	category := adminPost("category/submit", map[string]any{"name": "VPN renewal", "status": 1})["id"]
	sale := func(code string, version int64) string {
		product := adminPost("product/submit", map[string]any{"category_id": category, "code": code, "name": code, "delivery_type": "SERVICE"})
		sku := adminPost("product/sku/submit", map[string]any{
			"product_id": product["id"], "code": code, "name": code, "points_price": "10",
			"status": 1, "provider_code": "vpn", "entitlement_version_id": fmt.Sprint(version),
		})
		adminPost("product/status", map[string]any{"id": product["id"], "status": 2, "lock_version": product["lock_version"]})
		return sku["id"].(string)
	}
	sku := sale("vpn-renewal-http-main", plan.GetPublished().GetId())
	otherSKU := sale("vpn-renewal-http-other", otherPlan.GetPublished().GetId())
	samePlanOtherSKU := sale("vpn-renewal-http-same-plan", plan.GetPublished().GetId())
	adminPost("asset/adjust", map[string]any{
		"owner_id": "22", "asset_type": "POINTS", "delta": "50", "reason": "isolated renewal",
		"request_id": "renewal_http_fund_01",
	})
	quote := func(sku string) map[string]any {
		return data(call(buyer, http.MethodGet, "/blade-commerce/shop/preview?sku_id="+sku, nil))
	}
	buy := func(sku, id string, quote map[string]any) map[string]any {
		return call(buyer, http.MethodPost, "/blade-commerce/shop/redeem", map[string]any{
			"sku_id": sku, "quantity": 1, "settlement_method": "POINTS", "request_id": id,
			"sale_revision": quote["sale_revision"], "confirmation": quote["confirmation"],
		})
	}
	advanceCommerce := func() {
		t.Helper()
		found, err := dispatch(t.Context())
		checkErr(t, err)
		if !found {
			t.Fatal("缺少待派发任务")
		}
	}
	order := func(id string) map[string]any {
		return data(call(buyer, http.MethodGet, "/blade-commerce/me/order?id="+id, nil))["order"].(map[string]any)
	}
	balance := func() string {
		return data(call(buyer, http.MethodGet, "/blade-commerce/me/assets", nil))["available"].(string)
	}
	activation := quote(sku)
	if activation["action"] != "activate" {
		t.Fatalf("首次报价错误 %v", activation)
	}
	opened := data(buy(sku, "renewal_http_activate_01", activation))["order"].(map[string]any)
	advanceCommerce()
	for range 3 {
		makeSubscriptionsDue(t, db)
		vpn.processDueSubscriptions(t.Context())
	}
	if panel.creates.Load() != 1 || balance() != "40" {
		t.Fatal("首次开通没有且仅有一笔扣款和一次面板开户")
	}
	var initial subscription
	checkErr(t, subscriptionRows(operator, db).Where("owner_user_id = ? AND status = ?", 22, subscriptionDelivered).Take(&initial).Error)
	checkErr(t, db.Table("blade_commerce_fulfillment_task").Where("tenant_id = ? AND order_id = ?", "shop", opened["id"]).
		Update("next_attempt", time.Now().UTC().Add(-time.Second)).Error)
	advanceCommerce()
	settled, err := ct.SettledVPNPurchases(t.Context(), db, "shop", 22)
	checkErr(t, err)
	if len(settled) != 1 || settled[0].OrderID != opened["id"] || settled[0].ResourceID != initial.ID.String() ||
		settled[0].ProductID != initial.ProductID.String() {
		t.Fatalf("商城导出的原始成交凭据不匹配 %v", settled)
	}
	assertNodes := func(summary map[string]any, want ...any) {
		t.Helper()
		period := summary["currentPeriod"].(map[string]any)
		require.Equal(t, "confirmed", period["nodeState"])
		require.ElementsMatch(t, want, period["nodeNames"])
	}
	shopProduct := func() map[string]any {
		return data(call(buyer, http.MethodGet, "/blade-commerce/shop/product?id="+settled[0].ProductID, nil))
	}
	shopSKU := shopProduct()["skus"].([]any)[0].(map[string]any)
	require.Equal(t, []any{"Hong Kong"}, shopSKU["entitlement_version"].(map[string]any)["node_names"])
	link := func() any {
		return data(call(buyer, http.MethodGet, "/blade-vpn/subscriptions/mine/link?id="+initial.ID.String(), nil))["url"]
	}
	originalLink := link()
	panelWrites := panel.changes.Load()
	panel.mu.Lock()
	panel.users[initial.username()]["used_traffic"] = initial.QuotaBytes
	panel.users[initial.username()]["lifetime_used_traffic"] = initial.QuotaBytes
	panel.users[initial.username()]["status"] = "limited"
	panel.mu.Unlock()

	if readyFile := os.Getenv("BLADE_TEST_RENEWAL_BROWSER_URL_FILE"); readyFile != "" {
		serveRenewalBrowser(t, gateway, buyer, func(ctx context.Context) (bool, error) {
			found, err := dispatch(ctx)
			if found && err == nil {
				vpn.processDueSubscriptions(ctx)
				err = db.WithContext(ctx).Table("blade_commerce_fulfillment_task").
					Where("tenant_id = ? AND buyer_id = ? AND state = ?", "shop", 22, 1).
					Update("next_attempt", time.Now().UTC().Add(-time.Second)).Error
				if err == nil {
					_, err = dispatch(ctx)
				}
			}
			return found, err
		}, readyFile)
		var renewed int64
		checkErr(t, subscriptionRows(operator, db).Where("owner_user_id = ? AND status = ? AND renewal_subscription_id = ?", 22, subscriptionDelivered, initial.ID).Count(&renewed).Error)
		if renewed != 1 || balance() != "30" || panel.changes.Load() != panelWrites+1 {
			t.Fatal("浏览器续期应只扣一次积分、延长原订阅且保留面板配额")
		}
		return
	}

	conflict := quote(otherSKU)
	result := buy(otherSKU, "renewal_http_conflict_01", conflict)
	if conflict["reason"] != "plan_conflict" || result["success"] != false || balance() != "40" {
		t.Fatalf("异套餐冲突未在结算前拦截 %v %v", conflict, result)
	}
	conflict = quote(samePlanOtherSKU)
	if conflict["reason"] != "product_conflict" || buy(samePlanOtherSKU, "renewal_http_other_product", conflict)["success"] != false || balance() != "40" {
		t.Fatalf("同套餐的异商品未在结算前拦截 %v", conflict)
	}
	renew := quote(sku)
	if renew["action"] != "renew" || renew["previous_expires_at"] != float64(initial.ExpiresAt) {
		t.Fatalf("续期未接续现有套餐 %v", renew)
	}
	first := data(buy(sku, "renewal_http_same_01", renew))["order"].(map[string]any)
	second := data(buy(sku, "renewal_http_same_02", renew))["order"].(map[string]any)
	firstID, secondID := first["id"].(string), second["id"].(string)
	replay := data(buy(sku, "renewal_http_same_01", renew))["order"].(map[string]any)
	if replay["id"] != firstID || balance() != "20" || first["renewal_status"] != "PENDING_CONFIRMATION" {
		t.Fatal("确认前进度或扣款幂等不符合预期")
	}
	advanceCommerce()
	advanceCommerce()
	panel.loseChange.Store(true)
	vpn.processDueSubscriptions(t.Context())
	var afterTimeout subscription
	checkErr(t, subscriptionRows(operator, db).Where("id = ?", initial.ID).Take(&afterTimeout).Error)
	if afterTimeout.ServiceExpiresAt != 0 || panel.changes.Load() != panelWrites+1 {
		t.Fatal("面板响应丢失时应等待读回，且已经发生一次面板写入")
	}
	makeSubscriptionsDue(t, db)
	vpn.processDueSubscriptions(t.Context())
	checkErr(t, db.Table("blade_commerce_fulfillment_task").Where("tenant_id = ? AND order_id = ?", "shop", firstID).
		Update("next_attempt", time.Now().UTC().Add(-time.Second)).Error)
	advanceCommerce()
	first, second = order(firstID), order(secondID)
	if first["renewal_status"] != "RENEWED" || first["renewed_expires_at"] != renew["renewed_expires_at"] ||
		second["settlement_status"] != "REFUNDED" || balance() != "30" || panel.changes.Load() != panelWrites+1 {
		t.Fatalf("直接续期或原路补偿结果错误 %v %v", first, second)
	}
	var refunds int64
	checkErr(t, db.Table("blade_commerce_asset_entry").Where("tenant_id = ? AND source_type = ?", "shop", "REVERSAL").Count(&refunds).Error)
	if refunds != 1 {
		t.Fatalf("预期一笔退款流水，实际 %d", refunds)
	}
	mine := data(call(buyer, http.MethodGet, "/blade-vpn/subscriptions/mine?size=1", nil))
	summary := mine["summary"].(map[string]any)
	assertNodes(summary, "Hong Kong")
	if summary["serviceExpiresAt"] != renew["renewed_expires_at"] || summary["nextTrafficResetAt"] != renew["previous_expires_at"] ||
		mine["total"] != float64(1) || summary["currentPeriod"].(map[string]any)["id"] != initial.ID.String() ||
		summary["currentPeriod"].(map[string]any)["usedBytes"] != fmt.Sprint(initial.QuotaBytes) {
		t.Fatalf("预约影响了当前额度，或期限未通过网关返回 %v", summary)
	}
	for _, unauthorized := range []string{token("shop", 23), token("other", 22)} {
		if call(unauthorized, http.MethodGet, "/blade-commerce/me/order?id="+firstID, nil)["success"] != false {
			t.Fatal("其他买家或租户可读取订单")
		}
	}

	newPlan := publishNodes(plan, &v1.PlanTerms{Name: "新版", DurationDays: 10, QuotaBytes: 1700}, nodeID["Hong Kong"], nodeID["United States"])
	newSKUResult := adminPost("product/sku/submit", map[string]any{
		"product_id": settled[0].ProductID, "code": "vpn-renewal-v2", "name": "新版 10 天", "points_price": "10",
		"status": 1, "provider_code": "vpn", "entitlement_version_id": fmt.Sprint(newPlan.GetPublished().GetId()),
	})
	newSKU := newSKUResult["id"].(string)
	secondQuote := quote(newSKU)
	panel.hideVPNNodes.Store(true)
	blocked := quote(newSKU)
	require.Equal(t, "inbound_unavailable", blocked["reason"])
	require.Equal(t, false, buy(newSKU, "renewal_http_missing_nodes", secondQuote)["success"])
	require.Equal(t, "30", balance())
	panel.hideVPNNodes.Store(false)
	otherBuyer := token("shop", 29)
	adminPost("asset/adjust", map[string]any{
		"owner_id": "29", "asset_type": "POINTS", "delta": "20", "reason": "isolated missing inbounds",
		"request_id": "renewal_http_other_fund",
	})
	otherPrevious := data(call(otherBuyer, http.MethodGet, "/blade-commerce/shop/preview?sku_id="+newSKU, nil))
	otherPaid := data(call(otherBuyer, http.MethodPost, "/blade-commerce/shop/redeem", map[string]any{
		"sku_id": newSKU, "quantity": 1, "settlement_method": "POINTS", "request_id": "renewal_http_lost_inbounds",
		"sale_revision": otherPrevious["sale_revision"], "confirmation": otherPrevious["confirmation"],
	}))["order"].(map[string]any)
	panel.hideVPNNodes.Store(true)
	advanceCommerce()
	_, err = vpn.processDueSubscriptions(t.Context())
	checkErr(t, err)
	checkErr(t, db.Table("blade_commerce_fulfillment_task").Where("tenant_id = ? AND order_id = ?", "shop", otherPaid["id"]).
		Update("next_attempt", time.Now().UTC().Add(-time.Second)).Error)
	advanceCommerce()
	otherFinal := data(call(otherBuyer, http.MethodGet, "/blade-commerce/me/order?id="+otherPaid["id"].(string), nil))["order"].(map[string]any)
	require.Equal(t, "REFUNDED", otherFinal["settlement_status"])
	require.Equal(t, "NOT_DELIVERED", otherFinal["fulfillment_status"])
	require.Equal(t, "20", data(call(otherBuyer, http.MethodGet, "/blade-commerce/me/assets", nil))["available"])
	require.EqualValues(t, 1, panel.creates.Load())
	panel.hideVPNNodes.Store(false)
	if secondQuote["previous_expires_at"] != renew["renewed_expires_at"] ||
		secondQuote["renewed_expires_at"] != renew["renewed_expires_at"].(float64)+10*86400 || secondQuote["quota_bytes"] != "1700" {
		t.Fatalf("同商品换 SKU 或发布版本未按本次成交权益续期 %v", secondQuote)
	}
	extended := data(buy(newSKU, "renewal_http_same_product_v2", secondQuote))["order"].(map[string]any)
	// 新成交采用更新的 SKU 绑定，已成交任务继续携带原版本。
	third := publishNodes(newPlan, &v1.PlanTerms{Name: "第三版", DurationDays: 15, QuotaBytes: 1800}, nodeID["United States"])
	adminPost("product/sku/submit", map[string]any{
		"id": newSKU, "product_id": settled[0].ProductID, "code": "vpn-renewal-v2", "name": "第三版 15 天", "points_price": "10",
		"lock_version": newSKUResult["lock_version"],
		"status":       1, "provider_code": "vpn", "entitlement_version_id": fmt.Sprint(third.GetPublished().GetId()),
	})
	advanceCommerce()
	vpn.processDueSubscriptions(t.Context())
	checkErr(t, db.Table("blade_commerce_fulfillment_task").Where("tenant_id = ? AND order_id = ?", "shop", extended["id"]).
		Update("next_attempt", time.Now().UTC().Add(-time.Second)).Error)
	advanceCommerce()
	if extended = order(extended["id"].(string)); extended["renewed_expires_at"] != secondQuote["renewed_expires_at"] ||
		panel.changes.Load() != panelWrites+2 || balance() != "20" {
		t.Fatalf("第二期续期结果错误 %v", extended)
	}
	assertNodes(data(call(buyer, http.MethodGet, "/blade-vpn/subscriptions/mine?size=1", nil))["summary"].(map[string]any), "Hong Kong")

	sales.on.Store(false)
	if renewed := order(firstID); renewed["renewal_status"] != "RENEWED" {
		t.Fatal("暂停销售后续期订单不可查询")
	}
	legacy, err := vpn.GrantSubscription(operator, &v1.GrantSubscriptionRequest{
		RequestId: "legacy-http-cross-plan", OwnerUserId: 22, VersionId: otherPlan.GetPublished().Id, PanelId: boundPanel.Id,
	})
	checkErr(t, err)
	now := time.Now().Unix()
	// 在隔离库推进流量边界，服务到期仍沿用面板已确认的目标。
	checkErr(t, subscriptionRows(operator, db).Where("id = ?", initial.ID).Update("expires_at", now-2).Error)
	checkErr(t, subscriptionRows(operator, db).Where("renewal_subscription_id = ? AND status = ? AND version_id = ?", initial.ID, subscriptionDelivered, initial.VersionID).
		Updates(map[string]any{"starts_at": now - 2, "traffic_next_attempt": time.Unix(now-2, 0).UTC()}).Error)
	vpn.processDueSubscriptions(t.Context())
	if panel.changes.Load() != panelWrites+3 {
		t.Fatal("到期后未在原账户上启用续期配额")
	}
	if result := order(firstID); result["fulfillment_status"] != "DELIVERED" {
		t.Fatalf("停售后原履约未核对到生效 %v", result)
	}
	switched := data(call(buyer, http.MethodGet, "/blade-vpn/subscriptions/mine?size=1", nil))["summary"].(map[string]any)
	assertNodes(switched, "Hong Kong")
	if switched["currentPeriod"].(map[string]any)["usedBytes"] != "0" || switched["serviceExpiresAt"] != secondQuote["renewed_expires_at"] ||
		switched["nextTrafficResetAt"] != secondQuote["previous_expires_at"] {
		t.Fatalf("新周期没有独立流量额度 %v", switched)
	}
	// 模拟面板在发放额度后把 limited 状态恢复为 active。
	panel.mu.Lock()
	panel.users[initial.username()]["status"] = "active"
	panel.mu.Unlock()
	if originalLink == nil || link() != originalLink {
		t.Fatal("续期和流量刷新改变了原订阅链接")
	}
	checkErr(t, subscriptionRows(operator, db).Where("renewal_subscription_id = ? AND status = ? AND version_id = ?", initial.ID, subscriptionDelivered, newPlan.GetPublished().GetId()).
		Updates(map[string]any{"starts_at": now - 1, "traffic_next_attempt": time.Unix(now-1, 0).UTC()}).Error)
	panel.loseChange.Store(true)
	vpn.processDueSubscriptions(t.Context())
	awaiting := data(call(buyer, http.MethodGet, "/blade-vpn/subscriptions/mine?size=1", nil))["summary"].(map[string]any)
	require.Equal(t, "inbound_check_unavailable", awaiting["nodeChangeFailureCode"])
	require.Equal(t, "unavailable", awaiting["currentPeriod"].(map[string]any)["nodeState"])
	checkErr(t, subscriptionRows(operator, db).Where("renewal_subscription_id = ? AND traffic_state = ?", initial.ID, trafficPrepared).
		Update("traffic_next_attempt", time.Now().UTC().Add(-time.Second)).Error)
	vpn.processDueSubscriptions(t.Context())
	current := data(call(buyer, http.MethodGet, "/blade-vpn/subscriptions/mine?size=1", nil))["summary"].(map[string]any)
	assertNodes(current, "Hong Kong", "United States")
	require.EqualValues(t, 1, panel.resets.Load())
	if current["currentPeriod"].(map[string]any)["quotaBytes"] != "1700" || current["serviceExpiresAt"] != secondQuote["renewed_expires_at"] ||
		panel.changes.Load() != panelWrites+4 {
		t.Fatalf("第二期流量刷新影响了已确认有效期或重复发放 %v", current)
	}
	checkErr(t, subscriptionRows(operator, db).Where("id = ?", initial.ID).
		Updates(map[string]any{"expires_at": now - 1, "service_expires_at": now - 1}).Error)
	checkErr(t, subscriptionRows(operator, db).Where("id = ?", legacy.Id).
		Updates(map[string]any{"starts_at": now - 1, "expires_at": now + 1200}).Error)
	makeSubscriptionsDue(t, db)
	vpn.processDueSubscriptions(t.Context())
	var historic subscription
	checkErr(t, subscriptionRows(operator, db).Where("id = ?", legacy.Id).Take(&historic).Error)
	if historic.Status != subscriptionDelivered || historic.StartsAt != now-1 || historic.ExpiresAt != now+1200 ||
		historic.PlanID.Int64() != otherPlan.Id || panel.changes.Load() != panelWrites+5 {
		t.Fatalf("已受理跨套餐预约未按其持久日期兑现 %v", historic)
	}
}

func serveRenewalBrowser(t *testing.T, gateway http.Handler, buyer string, dispatch func(context.Context) (bool, error), readyFile string) {
	t.Helper()
	done := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/blade-commerce/shop/categories", "/blade-commerce/shop/products", "/blade-commerce/shop/product",
			"/blade-commerce/shop/preview", "/blade-commerce/shop/redeem", "/blade-commerce/me/assets",
			"/blade-commerce/me/orders", "/blade-commerce/me/order", "/blade-vpn/subscriptions/mine", "/blade-vpn/subscriptions/mine/link":
			r.Header.Set("Blade-Auth", "bearer "+buyer)
			r.Header.Set("Blade-Tenant-Id", "shop")
			gateway.ServeHTTP(w, r)
		case "/__test/dispatch":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			found, err := dispatch(r.Context())
			if err != nil || !found {
				w.WriteHeader(http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case "/__test/complete":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			select {
			case done <- struct{}{}:
			default:
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	checkErr(t, os.WriteFile(readyFile, []byte(server.URL), 0600))
	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		t.Fatal("浏览器未完成续期联调")
	}
}
