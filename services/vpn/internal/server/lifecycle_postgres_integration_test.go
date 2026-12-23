//go:build integration

// Package server 在隔离 PostgreSQL 18 与模拟 Marzban v0.8.4 HTTPS 面板上验证 VPN 套餐等级与订阅全生命周期。
package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	cv1 "github.com/go-blade/api/proto/commerce/v1"
	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	sv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	ct "github.com/go-blade/services/commerce/testkit"
	gt "github.com/go-blade/services/gateway/testkit"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"gorm.io/gorm"
)

type vpnLifecycleHarness struct {
	t        *testing.T
	db       *gorm.DB
	vpn      *Server
	panel    *routingPanelMock
	gateway  http.Handler
	dispatch func(context.Context) (bool, error)
	operator context.Context
	adminTok string
	buyerTok func(int64) string

	lowPlan   *v1.PlanView
	highPlan  *v1.PlanView
	ultraPlan *v1.PlanView
	lowSKU    string
	highSKU   string
	ultraSKU  string
}

func verifyVPNPostgreSQLRedlinesAnd000034(t *testing.T, db *gorm.DB) {
	t.Helper()

	var migCount int64
	require.NoError(t, db.Raw("SELECT count(*) FROM blade_postgresql_schema_migrations WHERE version = '000034'").Scan(&migCount).Error)
	require.EqualValues(t, 1, migCount, "必须已执行 000034 迁移")

	var quoteTable int64
	require.NoError(t, db.Raw(`
		SELECT count(*)
		FROM pg_catalog.pg_class t
		JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = current_schema() AND t.relname = 'blade_commerce_upgrade_quote' AND t.relkind = 'r'`).Scan(&quoteTable).Error)
	require.EqualValues(t, 1, quoteTable, "000034 新增表 blade_commerce_upgrade_quote 必须存在")

	var bindRoleMenus int64
	require.NoError(t, db.Raw(`
		SELECT count(*)
		FROM blade_role_menu rm
		JOIN blade_menu m ON m.id = rm.menu_id
		WHERE m.id = 1123598815738681304 OR m.code = 'vpn_account_bind'`).Scan(&bindRoleMenus).Error)
	require.Zero(t, bindRoleMenus, "000034 必须已收回 vpn:account:bind 角色授权")

	var counts struct {
		Constraints int64 `gorm:"column:constraints"`
		Triggers    int64 `gorm:"column:triggers"`
		Generated   int64 `gorm:"column:generated"`
	}
	const redlineSQL = `
SELECT
	(SELECT count(*)
	 FROM pg_catalog.pg_constraint k
	 JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND k.contype IN ('f', 'c')) AS constraints,
	(SELECT count(*)
	 FROM pg_catalog.pg_trigger t
	 JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND NOT t.tgisinternal) AS triggers,
	(SELECT count(*)
	 FROM pg_catalog.pg_attribute a
	 JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
	 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	 WHERE n.nspname = current_schema() AND a.attgenerated <> '' AND NOT a.attisdropped) AS generated`
	require.NoError(t, db.Raw(redlineSQL).Scan(&counts).Error)
	require.Zero(t, counts.Constraints, "public schema 不得存在外键或 CHECK 约束")
	require.Zero(t, counts.Triggers, "public schema 不得存在非内部触发器")
	require.Zero(t, counts.Generated, "public schema 不得存在 STORED 生成列")
}

func newVPNLifecycleHarness(t *testing.T) *vpnLifecycleHarness {
	t.Helper()
	db := newVPNPostgreSQLDB(t)
	verifyVPNPostgreSQLRedlinesAnd000034(t, db)

	operator := fixtureIdentity(t, "shop", 7)
	platform := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	panel := newRoutingPanel(t, "lifecycle-panel", "vless")

	dir := t.TempDir()
	ca, keyFile := filepath.Join(dir, "panel.pem"), filepath.Join(dir, "keys.json")
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: panel.Certificate().Raw}), 0600))
	require.NoError(t, os.WriteFile(keyFile, []byte(fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, key)), 0600))

	systemTarget := renewalTestRPC(t, func(server *grpc.Server) {
		sv1.RegisterSystemServiceServer(server, renewalSystem{})
	})
	conn, err := rpc.DialUpstream(rpc.ClientConfig{Target: systemTarget})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	system := sv1.NewSystemServiceClient(conn)

	vpn := New(system, nil, db)
	require.NoError(t, vpn.EnablePanelStore(config.PanelStoreConfig{
		KeyFile:        keyFile,
		CAFile:         ca,
		AllowedOrigins: []string{panel.URL},
		Timeout:        time.Second,
	}, true))
	t.Cleanup(vpn.ClosePanelStore)
	vpn.EnableAccountManagement(nil, "")
	vpn.EnableSubscriptions()
	vpn.SetRuntimeSettings(renewalRuntimeSettings{})

	boundPanel, err := vpn.SavePanel(platform, &v1.SavePanelRequest{
		Key:            "hk",
		Name:           "Lifecycle HK",
		Enabled:        true,
		Origin:         panel.URL,
		CreateProtocol: "vless",
		Username:       "lifecycle-panel",
		Password:       "lifecycle-panel-secret",
	})
	require.NoError(t, err)
	catalog, err := vpn.RefreshPanelInbounds(platform, &v1.PanelIDRequest{Id: boundPanel.Id})
	require.NoError(t, err)
	nodeID := make(map[string]int64)
	for _, node := range catalog.GetRecords() {
		nodeID[node.Tag] = node.Id
	}
	require.NoError(t, panelInbounds(platform, db, snowflake.ID(boundPanel.Id)).Update("status", inboundPublished).Error)

	createPublishedPlan := func(code, name string, tier, days int32, quotaBytes int64) *v1.PlanView {
		terms := &v1.PlanTerms{Name: name, DurationDays: days, QuotaBytes: quotaBytes, Tier: tier}
		created, cErr := vpn.CreatePlan(operator, &v1.CreatePlanRequest{
			Code: code, Terms: terms,
		})
		require.NoError(t, cErr)
		defaultForNew := true
		_, bErr := vpn.SetPanelPlanBinding(platform, &v1.SetPanelPlanBindingRequest{
			PanelId:       boundPanel.Id,
			PlanId:        created.Id,
			TenantId:      "shop",
			Enabled:       true,
			DefaultForNew: &defaultForNew,
		})
		require.NoError(t, bErr)
		nodes := []int64{nodeID["Hong Kong"]}
		if tier > 1 {
			nodes = append(nodes, nodeID["United States"])
		}
		draft, err := vpn.SavePlanDraft(operator, &v1.SavePlanDraftRequest{
			Plan: &v1.PlanRevisionRequest{Id: created.Id, Revision: created.Revision}, Terms: terms,
			InboundSelection: &v1.PlanInboundSelection{PanelId: boundPanel.Id, InboundIds: nodes},
		})
		require.NoError(t, err)
		pub, err := vpn.PublishPlan(operator, &v1.PlanRevisionRequest{Id: draft.Id, Revision: draft.Revision})
		require.NoError(t, err)
		return pub
	}

	lowPlan := createPublishedPlan("tier-basic", "基础版", 1, 30, 10000)
	highPlan := createPublishedPlan("tier-pro", "专业版", 2, 30, 50000)
	ultraPlan := createPublishedPlan("tier-ultra", "旗舰版", 3, 30, 100000)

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
		Name:      "VPN",
		RPC:       rpc.ClientConfig{Target: vpnTarget},
		TenantIDs: []string{"shop"},
	}}
	hash := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("h", 32)))
	commerce, authorize, dispatch, err := ct.NewEmbeddedCommerceWithFulfillment(
		t, db, "shop", system, key, hash, providers, machineIssuer, fulfillmentRules, sales,
	)
	require.NoError(t, err)

	commerceTarget := renewalTestRPC(t, func(server *grpc.Server) {
		cv1.RegisterCommerceServiceServer(server, commerce)
	}, grpc.ChainUnaryInterceptor(authorize))

	gateway, mint := gt.CommerceVPNGateway(t, "shop", systemTarget, commerceTarget, vpnTarget)
	tok := func(id int64) string {
		raw, mErr := mint(t.Context(), jwt.TokenPayload{TenantID: "shop", UserID: id, RoleName: "administrator"})
		require.NoError(t, mErr)
		return raw
	}

	h := &vpnLifecycleHarness{
		t:         t,
		db:        db,
		vpn:       vpn,
		panel:     panel,
		gateway:   gateway,
		dispatch:  dispatch,
		operator:  operator,
		adminTok:  tok(7),
		buyerTok:  tok,
		lowPlan:   lowPlan,
		highPlan:  highPlan,
		ultraPlan: ultraPlan,
	}

	cat := h.mustData(h.callHTTP(h.adminTok, http.MethodPost, "/blade-commerce/category/submit", map[string]any{
		"name":   "VPN Tier 套餐",
		"status": 1,
	}))["id"]
	createSKU := func(code, price string, verID int64) string {
		prod := h.mustData(h.callHTTP(h.adminTok, http.MethodPost, "/blade-commerce/product/submit", map[string]any{
			"category_id":   cat,
			"code":          code,
			"name":          code,
			"delivery_type": "SERVICE",
		}))
		sku := h.mustData(h.callHTTP(h.adminTok, http.MethodPost, "/blade-commerce/product/sku/submit", map[string]any{
			"product_id":             prod["id"],
			"code":                   code,
			"name":                   code,
			"points_price":           price,
			"status":                 1,
			"provider_code":          "vpn",
			"entitlement_version_id": fmt.Sprint(verID),
		}))
		h.mustData(h.callHTTP(h.adminTok, http.MethodPost, "/blade-commerce/product/status", map[string]any{
			"id":           prod["id"],
			"status":       2,
			"lock_version": prod["lock_version"],
		}))
		return sku["id"].(string)
	}
	h.lowSKU = createSKU("sku-tier-basic", "100", lowPlan.GetPublished().GetId())
	h.highSKU = createSKU("sku-tier-pro", "300", highPlan.GetPublished().GetId())
	h.ultraSKU = createSKU("sku-tier-ultra", "600", ultraPlan.GetPublished().GetId())

	return h
}

func (h *vpnLifecycleHarness) callHTTP(auth, method, path string, body map[string]any) map[string]any {
	h.t.Helper()
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		require.NoError(h.t, err)
	}
	req := httptest.NewRequest(method, path, strings.NewReader(string(raw))).WithContext(h.t.Context())
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Blade-Auth", "bearer "+auth)
	out := httptest.NewRecorder()
	h.gateway.ServeHTTP(out, req)
	var envelope map[string]any
	require.NoError(h.t, json.Unmarshal(out.Body.Bytes(), &envelope))
	return envelope
}

func (h *vpnLifecycleHarness) mustData(envelope map[string]any) map[string]any {
	h.t.Helper()
	require.Equal(h.t, true, envelope["success"], "期望 HTTP 成功响应，实际=%v", envelope)
	return envelope["data"].(map[string]any)
}

func (h *vpnLifecycleHarness) wantBizError(envelope map[string]any, code int) {
	h.t.Helper()
	require.Equal(h.t, false, envelope["success"], "期望 HTTP 失败响应，实际=%v", envelope)
	require.EqualValues(h.t, code, envelope["code"], "期望业务错误码 %d，实际=%v", code, envelope)
}

func (h *vpnLifecycleHarness) fundBuyer(uid int64, delta, reqID string) {
	h.t.Helper()
	h.mustData(h.callHTTP(h.adminTok, http.MethodPost, "/blade-commerce/asset/adjust", map[string]any{
		"owner_id":   fmt.Sprint(uid),
		"asset_type": "POINTS",
		"delta":      delta,
		"reason":     "lifecycle test fund",
		"request_id": "lifecycle_fund_req_" + reqID,
	}))
}

func (h *vpnLifecycleHarness) preview(buyerTok, skuID string) map[string]any {
	return h.mustData(h.callHTTP(buyerTok, http.MethodGet, "/blade-commerce/shop/preview?sku_id="+skuID, nil))
}

func (h *vpnLifecycleHarness) redeem(buyerTok, skuID, reqID string, preview map[string]any) map[string]any {
	body := map[string]any{
		"sku_id":            skuID,
		"quantity":          1,
		"settlement_method": "POINTS",
		"request_id":        "lifecycle_rdm_req_" + reqID,
		"sale_revision":     preview["sale_revision"],
	}
	if conf, _ := preview["confirmation"].(string); conf != "" {
		body["confirmation"] = conf
	}
	return h.callHTTP(buyerTok, http.MethodPost, "/blade-commerce/shop/redeem", body)
}

func (h *vpnLifecycleHarness) order(buyerTok, orderID string) map[string]any {
	return h.mustData(h.callHTTP(buyerTok, http.MethodGet, "/blade-commerce/me/order?id="+orderID, nil))["order"].(map[string]any)
}

func (h *vpnLifecycleHarness) balance(buyerTok string) string {
	return h.mustData(h.callHTTP(buyerTok, http.MethodGet, "/blade-commerce/me/assets", nil))["available"].(string)
}

func (h *vpnLifecycleHarness) mine(buyerTok string) map[string]any {
	return h.mustData(h.callHTTP(buyerTok, http.MethodGet, "/blade-vpn/subscriptions/mine?size=10", nil))
}

func (h *vpnLifecycleHarness) cancelVPNOrder(buyerTok, orderID, reqID string) map[string]any {
	return h.callHTTP(buyerTok, http.MethodPost, "/blade-commerce/me/orders/cancel-vpn", map[string]any{
		"order_id":   orderID,
		"request_id": "lifecycle_cnl_req_" + reqID,
	})
}

func (h *vpnLifecycleHarness) makeCommerceOrderDue(orderID string) {
	h.t.Helper()
	require.NoError(h.t, h.db.Table("blade_commerce_fulfillment_task").
		Where("tenant_id = ? AND order_id = ?", "shop", orderID).
		Update("next_attempt", time.Now().UTC().Add(-time.Second)).Error)
}

func (h *vpnLifecycleHarness) dispatchCommerceOne() {
	h.t.Helper()
	found, err := h.dispatch(h.t.Context())
	require.NoError(h.t, err)
	require.True(h.t, found, "期望派发或轮询到待处理商城履约任务")
}

func (h *vpnLifecycleHarness) activateUser(buyerID int64, skuID, reqPrefix string) (string, subscription) {
	h.t.Helper()
	tok := h.buyerTok(buyerID)
	q := h.preview(tok, skuID)
	require.Equal(h.t, "activate", q["action"])
	ord := h.mustData(h.redeem(tok, skuID, reqPrefix+"_act", q))["order"].(map[string]any)
	orderID := ord["id"].(string)
	h.dispatchCommerceOne()
	for range 3 {
		makeSubscriptionsDue(h.t, h.db)
		_, err := h.vpn.processDueSubscriptions(h.t.Context())
		require.NoError(h.t, err)
	}
	h.makeCommerceOrderDue(orderID)
	h.dispatchCommerceOne()
	var root subscription
	require.NoError(h.t, subscriptionRows(h.operator, h.db).
		Where("owner_user_id = ? AND renewal_subscription_id IS NULL AND superseded_by_id IS NULL AND status = ?", buyerID, subscriptionDelivered).
		Take(&root).Error)
	return orderID, root
}

func (h *vpnLifecycleHarness) panelUserSnapshot(username string) (used, lifetime, quota, expire int64, statusStr string) {
	h.panel.mu.Lock()
	defer h.panel.mu.Unlock()
	u, ok := h.panel.users[username]
	require.True(h.t, ok, "Marzban 面板中不存在用户 %s", username)
	statusStr, _ = u["status"].(string)
	return mockInt64(u["used_traffic"]), mockInt64(u["lifetime_used_traffic"]), mockInt64(u["data_limit"]), mockInt64(u["expire"]), statusStr
}

func (h *vpnLifecycleHarness) setPanelTraffic(username string, used, lifetime int64) {
	h.panel.mu.Lock()
	defer h.panel.mu.Unlock()
	u, ok := h.panel.users[username]
	require.True(h.t, ok)
	u["used_traffic"] = used
	u["lifetime_used_traffic"] = lifetime
}

// TestPostgreSQLVPNLifecycleScenarios 在真实 PostgreSQL 18 + 模拟 Marzban v0.8.4 上端到端验证场景 1–5。
func TestPostgreSQLVPNLifecycleScenarios(t *testing.T) {
	t.Run("场景1_续费次月reset重置与干净配额", func(t *testing.T) {
		h := newVPNLifecycleHarness(t)
		const uid int64 = 22
		tok := h.buyerTok(uid)
		h.fundBuyer(uid, "500", "s1_fund")

		_, root := h.activateUser(uid, h.lowSKU, "s1")
		h.setPanelTraffic(root.username(), 4000, 4000)

		renewQ := h.preview(tok, h.lowSKU)
		require.Equal(t, "renew", renewQ["action"])
		renewOrd := h.mustData(h.redeem(tok, h.lowSKU, "s1_renew", renewQ))["order"].(map[string]any)
		renewOrderID := renewOrd["id"].(string)

		h.dispatchCommerceOne()
		_, err := h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(renewOrderID)
		h.dispatchCommerceOne()

		afterConfirm := h.order(tok, renewOrderID)
		require.Equal(t, "RENEWED", afterConfirm["renewal_status"])
		require.EqualValues(t, 0, h.panel.resets.Load(), "续费确认前/当期结束前不得调用 /reset")

		// 推进到次月流量周期执行点
		now := time.Now().Unix()
		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", root.ID).Update("expires_at", now-2).Error)
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("renewal_subscription_id = ? AND status = ?", root.ID, subscriptionDelivered).
			Updates(map[string]any{"starts_at": now - 2, "traffic_next_attempt": time.Unix(now-2, 0).UTC()}).Error)

		_, err = h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)

		require.EqualValues(t, 1, h.panel.resets.Load(), "到期次月必须触发一次 POST /api/user/{u}/reset")
		used, lifetime, quota, _, _ := h.panelUserSnapshot(root.username())
		require.EqualValues(t, 0, used, "Marzban used_traffic 必须清零")
		require.EqualValues(t, 4000, lifetime, "Marzban lifetime_used_traffic 必须保留历史累计")
		require.EqualValues(t, 10000, quota, "Marzban data_limit 必须是干净配额（不得叠加 4000）")

		mine := h.mine(tok)
		summary := mine["summary"].(map[string]any)
		cur := summary["currentPeriod"].(map[string]any)
		require.Equal(t, "0", cur["usedBytes"])
		require.Equal(t, "10000", cur["quotaBytes"])
	})

	t.Run("场景2_reset超时幂等防重复清零", func(t *testing.T) {
		h := newVPNLifecycleHarness(t)
		const uid int64 = 23
		tok := h.buyerTok(uid)
		h.fundBuyer(uid, "500", "s2_fund")

		_, root := h.activateUser(uid, h.lowSKU, "s2")
		// 模拟历史已有累计 12000，本周期已用 6000（preOffset = 12000 - 6000 = 6000）
		h.setPanelTraffic(root.username(), 6000, 12000)

		renewQ := h.preview(tok, h.lowSKU)
		renewOrd := h.mustData(h.redeem(tok, h.lowSKU, "s2_renew", renewQ))["order"].(map[string]any)
		renewOrderID := renewOrd["id"].(string)
		h.dispatchCommerceOne()
		_, err := h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(renewOrderID)
		h.dispatchCommerceOne()

		// 注入 /reset 响应超时（Marzban 已执行清零，但 HTTP 响应丢失）
		h.panel.loseReset.Store(true)
		now := time.Now().Unix()
		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", root.ID).Update("expires_at", now-2).Error)
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("renewal_subscription_id = ? AND status = ?", root.ID, subscriptionDelivered).
			Updates(map[string]any{"starts_at": now - 2, "traffic_next_attempt": time.Unix(now-2, 0).UTC()}).Error)

		_, err = h.vpn.processDueSubscriptions(t.Context())
		require.Error(t, err, "首次 /reset 超时应返回瞬态错误并进入重试队列")
		require.EqualValues(t, 1, h.panel.resets.Load())

		var pendingRow subscription
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("renewal_subscription_id = ? AND status = ?", root.ID, subscriptionDelivered).
			Take(&pendingRow).Error)
		require.Equal(t, resetPending, pendingRow.ResetState)
		require.EqualValues(t, 6000, pendingRow.ResetPreOffset)

		// 模拟新周期用户立即消耗 100MB 流量（lifetime 同步增加 100MB）
		const usage100MB = int64(100 * 1024 * 1024)
		h.setPanelTraffic(root.username(), usage100MB, 12000+usage100MB)

		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("id = ?", pendingRow.ID).
			Update("traffic_next_attempt", time.Now().UTC().Add(-time.Second)).Error)

		_, err = h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)

		require.EqualValues(t, 1, h.panel.resets.Load(), "Worker 重试通过 lifetime-used > preOffset 判定已重置，严禁第二次调用 POST /reset")
		used, lifetime, quota, _, _ := h.panelUserSnapshot(root.username())
		require.EqualValues(t, usage100MB, used, "新周期 100MB 用量绝不能被误清零")
		require.EqualValues(t, 12000+usage100MB, lifetime)
		require.EqualValues(t, 10000, quota)

		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", pendingRow.ID).Take(&pendingRow).Error)
		require.Equal(t, resetDone, pendingRow.ResetState)
		require.Equal(t, trafficApplied, pendingRow.TrafficState)
	})

	t.Run("场景3_升档折抵_报价锁_并发双升档_原单封锁退款与面板切换", func(t *testing.T) {
		h := newVPNLifecycleHarness(t)
		const uid int64 = 24
		tok := h.buyerTok(uid)
		h.fundBuyer(uid, "1000", "s3_fund")

		basicOrderID, root := h.activateUser(uid, h.lowSKU, "s3")
		// 设置消耗 10 天（剩 20 天=2/3）与 4000 流量（剩 6000/10000=60%，min=60% => 折抵 60，实付 240）
		now := time.Now().Unix()
		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", root.ID).
			Updates(map[string]any{"starts_at": now - 10*86400, "expires_at": now + 20*86400}).Error)
		h.setPanelTraffic(root.username(), 4000, 4000)

		q1 := h.preview(tok, h.highSKU)
		q2 := h.preview(tok, h.highSKU)
		require.Equal(t, "upgrade", q1["action"])
		require.Equal(t, "240", q1["payable_points"])
		credit := q1["upgrade_credit"].(map[string]any)
		require.Equal(t, "60", credit["credit_points"])
		require.Equal(t, "TRAFFIC", credit["limiting_factor"])
		require.NotEmpty(t, q1["confirmation"])
		require.NotEqual(t, q1["confirmation"], q2["confirmation"])

		// 并发发起 2 笔升档 Redeem，断言仅 1 笔成功
		var wg sync.WaitGroup
		start := make(chan struct{})
		results := make([]map[string]any, 2)
		for i, q := range []map[string]any{q1, q2} {
			idx := i
			quote := q
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				results[idx] = h.redeem(tok, h.highSKU, fmt.Sprintf("s3_conc_up_%d", idx), quote)
			}()
		}
		close(start)
		wg.Wait()

		var won map[string]any
		var failed map[string]any
		for _, res := range results {
			if res["success"] == true {
				require.Nil(t, won, "并发双升档只能有 1 笔成功")
				won = res
			} else {
				failed = res
			}
		}
		require.NotNil(t, won)
		require.NotNil(t, failed)
		h.wantBizError(failed, xerr.CommerceVPNPlanConflict)

		upOrder := won["data"].(map[string]any)["order"].(map[string]any)
		upOrderID := upOrder["id"].(string)
		require.Equal(t, "300", upOrder["original_points"])
		require.Equal(t, "60", upOrder["credit_points"])
		require.Equal(t, "240", upOrder["total_points"])
		require.Equal(t, "upgrade", upOrder["vpn_change_action"])
		require.Equal(t, "660", h.balance(tok))

		// 原单 upgrade_credit_locked=true 且 CancelMyVPNOrder 被 48240 拦截
		var locked bool
		require.NoError(t, h.db.Table("blade_commerce_order").Select("upgrade_credit_locked").Where("id = ?", basicOrderID).Take(&locked).Error)
		require.True(t, locked)
		h.wantBizError(h.cancelVPNOrder(tok, basicOrderID, "s3_cancel_src"), xerr.CommerceUpgradeCreditRefundBlocked)

		// 推进履约与 VPN 升档执行
		h.dispatchCommerceOne()
		_, err := h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(upOrderID)
		h.dispatchCommerceOne()

		doneUpOrder := h.order(tok, upOrderID)
		require.Equal(t, "DELIVERED", doneUpOrder["fulfillment_status"])

		// Marzban 面板已干净切换至高档配额与新周期并触发过 /reset
		require.EqualValues(t, 1, h.panel.resets.Load())
		used, lifetime, quota, expire, _ := h.panelUserSnapshot(root.username())
		require.EqualValues(t, 0, used)
		require.EqualValues(t, 4000, lifetime)
		require.EqualValues(t, 50000, quota)

		var oldSub, newSub subscription
		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", root.ID).Take(&oldSub).Error)
		require.NotNil(t, oldSub.SupersededByID)
		require.Equal(t, subscriptionSlotFree, oldSub.HoldsSlot)

		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", *oldSub.SupersededByID).Take(&newSub).Error)
		require.Equal(t, subscriptionDelivered, newSub.Status)
		require.Equal(t, subscriptionSlotHeld, newSub.HoldsSlot)
		require.Equal(t, "upgrade", newSub.ChangeType)
		require.EqualValues(t, 2, newSub.PlanTier)
		require.Equal(t, newSub.ExpiresAt, expire)
		require.Equal(t, root.VPNAccountID, newSub.VPNAccountID)
		cur := h.mine(tok)["summary"].(map[string]any)["currentPeriod"].(map[string]any)
		require.Equal(t, "confirmed", cur["nodeState"])
		require.Equal(t, []any{"Hong Kong", "United States"}, cur["nodeNames"])
	})

	t.Run("场景4_先退未生效续期再升档与LIFO回退", func(t *testing.T) {
		h := newVPNLifecycleHarness(t)
		const uid int64 = 25
		tok := h.buyerTok(uid)
		h.fundBuyer(uid, "1000", "s4_fund")

		_, root := h.activateUser(uid, h.lowSKU, "s4")

		// 叠加 2 笔同档直接续期
		buyRenewal := func(suffix string) string {
			q := h.preview(tok, h.lowSKU)
			require.Equal(t, "renew", q["action"])
			ord := h.mustData(h.redeem(tok, h.lowSKU, "s4_"+suffix, q))["order"].(map[string]any)
			oid := ord["id"].(string)
			h.dispatchCommerceOne()
			_, err := h.vpn.processDueSubscriptions(t.Context())
			require.NoError(t, err)
			h.makeCommerceOrderDue(oid)
			h.dispatchCommerceOne()
			return oid
		}
		renew1ID := buyRenewal("ren1")
		renew2ID := buyRenewal("ren2")
		require.Equal(t, "700", h.balance(tok))
		_, _, _, expAfterTwo, _ := h.panelUserSnapshot(root.username())
		require.Equal(t, root.ExpiresAt+2*30*86400, expAfterTwo)

		// 尝试升档被拦截（48241 + pending_renewal_order_ids）
		blockedPreview := h.preview(tok, h.highSKU)
		require.Equal(t, "pending_renewals_must_refund", blockedPreview["reason"])
		pendingIDs := blockedPreview["pending_renewal_order_ids"].([]any)
		require.Len(t, pendingIDs, 2)
		require.Equal(t, renew2ID, pendingIDs[0])
		require.Equal(t, renew1ID, pendingIDs[1])
		h.wantBizError(h.redeem(tok, h.highSKU, "s4_blocked_up", blockedPreview), xerr.CommerceVPNPendingRenewalsRequired)

		// 先退第 1 笔（非尾单）被 LIFO 拦截（48243）
		h.wantBizError(h.cancelVPNOrder(tok, renew1ID, "s4_lifo_fail"), xerr.CommerceVPNLIFORequired)

		// 按尾序先退第 2 笔，检查 Marzban expire 缩回与余额退回
		c2 := h.mustData(h.cancelVPNOrder(tok, renew2ID, "s4_cancel_r2"))
		require.Equal(t, "CANCELLED", c2["cancel_status"])
		require.Equal(t, "REFUNDED", c2["settlement_status"])
		require.Equal(t, "100", c2["refund_points"])
		require.Equal(t, "800", h.balance(tok))
		_, _, _, expAfterCancel2, _ := h.panelUserSnapshot(root.username())
		require.Equal(t, root.ExpiresAt+30*86400, expAfterCancel2)

		// 重复撤销第 2 笔幂等返回，不重复退款
		c2Again := h.mustData(h.cancelVPNOrder(tok, renew2ID, "s4_cancel_r2_dup"))
		require.Equal(t, "CANCELLED", c2Again["cancel_status"])
		require.Equal(t, "REFUNDED", c2Again["settlement_status"])
		require.Equal(t, "800", h.balance(tok))

		// 再退第 1 笔，Marzban expire 缩回至原主订阅到期时间
		c1 := h.mustData(h.cancelVPNOrder(tok, renew1ID, "s4_cancel_r1"))
		require.Equal(t, "CANCELLED", c1["cancel_status"])
		require.Equal(t, "REFUNDED", c1["settlement_status"])
		require.Equal(t, "900", h.balance(tok))
		_, _, _, expAfterCancel1, _ := h.panelUserSnapshot(root.username())
		require.Equal(t, root.ExpiresAt, expAfterCancel1)

		// 所有未生效续期已退清，再次升档成功
		upQ := h.preview(tok, h.highSKU)
		require.Equal(t, "upgrade", upQ["action"])
		require.Empty(t, upQ["reason"])
		upOrd := h.mustData(h.redeem(tok, h.highSKU, "s4_up_ok", upQ))["order"].(map[string]any)
		upOrderID := upOrd["id"].(string)
		h.dispatchCommerceOne()
		_, err := h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(upOrderID)
		h.dispatchCommerceOne()
		require.Equal(t, "DELIVERED", h.order(tok, upOrderID)["fulfillment_status"])
		_, _, quotaAfterUp, _, _ := h.panelUserSnapshot(root.username())
		require.EqualValues(t, 50000, quotaAfterUp)
	})

	t.Run("场景5_降档排期_禁叠变更_取消降档_到期切低档", func(t *testing.T) {
		h := newVPNLifecycleHarness(t)
		const uid int64 = 26
		tok := h.buyerTok(uid)
		h.fundBuyer(uid, "1500", "s5_fund")

		_, root := h.activateUser(uid, h.highSKU, "s5")
		h.setPanelTraffic(root.username(), 1200, 1200)

		// 1. 高档订购低档 -> 排入下周期生效且 Marzban 当期不受影响
		downQ := h.preview(tok, h.lowSKU)
		require.Equal(t, "downgrade", downQ["action"])
		require.EqualValues(t, root.ExpiresAt, downQ["downgrade_effective_at"])
		downOrd := h.mustData(h.redeem(tok, h.lowSKU, "s5_down_1", downQ))["order"].(map[string]any)
		downOrderID := downOrd["id"].(string)
		h.dispatchCommerceOne()
		_, err := h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)

		used, _, quota, expire, _ := h.panelUserSnapshot(root.username())
		require.EqualValues(t, 1200, used)
		require.EqualValues(t, 50000, quota)
		require.EqualValues(t, root.ExpiresAt, expire)
		require.EqualValues(t, 0, h.panel.resets.Load())
		before := h.mine(tok)["summary"].(map[string]any)["currentPeriod"].(map[string]any)
		require.Equal(t, []any{"Hong Kong", "United States"}, before["nodeNames"])

		// 2. 降档排期期间叠加续费 / 升档 / 再降档均被拦截（downgrade_pending）
		for _, sku := range []string{h.highSKU, h.ultraSKU, h.lowSKU} {
			blocked := h.preview(tok, sku)
			require.Equal(t, "downgrade_pending", blocked["reason"])
			require.Equal(t, downOrderID, blocked["pending_downgrade_order_id"])
			h.wantBizError(h.redeem(tok, sku, "s5_blk_"+sku, blocked), xerr.CommerceVPNDowngradePending)
		}

		// 3. 取消待生效降档并原路退回余额
		balBeforeCancel := h.balance(tok)
		require.Equal(t, "1100", balBeforeCancel) // 1500 - 300 - 100
		cancelRes := h.mustData(h.cancelVPNOrder(tok, downOrderID, "s5_cancel_down"))
		require.Equal(t, "CANCELLED", cancelRes["cancel_status"])
		require.Equal(t, "REFUNDED", cancelRes["settlement_status"])
		require.Equal(t, "1200", h.balance(tok))

		// 4. 重新下单降档 -> 推进到生效点触发 /reset + 干净切换低档配额
		downQ2 := h.preview(tok, h.lowSKU)
		require.Equal(t, "downgrade", downQ2["action"])
		downOrd2 := h.mustData(h.redeem(tok, h.lowSKU, "s5_down_2", downQ2))["order"].(map[string]any)
		downOrder2ID := downOrd2["id"].(string)
		h.dispatchCommerceOne()

		now := time.Now().Unix()
		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", root.ID).
			Updates(map[string]any{"expires_at": now - 2, "service_expires_at": now - 2}).Error)
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("owner_user_id = ? AND change_type = 'downgrade' AND status = ? AND cancel_state = 0", uid, subscriptionQueued).
			Updates(map[string]any{
				"starts_at":    now - 2,
				"expires_at":   now - 2 + 30*86400,
				"next_attempt": time.Unix(now-2, 0).UTC(),
			}).Error)

		_, err = h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(downOrder2ID)
		h.dispatchCommerceOne()

		require.Equal(t, "DELIVERED", h.order(tok, downOrder2ID)["fulfillment_status"])
		require.EqualValues(t, 1, h.panel.resets.Load(), "降档生效时必须触发 /reset")
		used, lifetime, quota, expire, _ := h.panelUserSnapshot(root.username())
		require.EqualValues(t, 0, used)
		require.EqualValues(t, 1200, lifetime)
		require.EqualValues(t, 10000, quota, "降档生效后 Marzban data_limit 必须干净切换为低档配额")
		require.Equal(t, now-2+30*86400, expire)

		mine := h.mine(tok)
		cur := mine["summary"].(map[string]any)["currentPeriod"].(map[string]any)
		require.EqualValues(t, 1, cur["planTier"])
		require.Equal(t, "10000", cur["quotaBytes"])
		require.Equal(t, "0", cur["usedBytes"])
		require.Equal(t, "confirmed", cur["nodeState"])
		require.Equal(t, []any{"Hong Kong"}, cur["nodeNames"])
		require.EqualValues(t, 1, h.panel.creates.Load())
	})

	t.Run("场景6_异步续期取消与双Worker退款闭环", func(t *testing.T) {
		h := newVPNLifecycleHarness(t)
		const uid int64 = 27
		tok := h.buyerTok(uid)
		h.fundBuyer(uid, "500", "s6_fund")

		_, root := h.activateUser(uid, h.lowSKU, "s6")

		renewQ := h.preview(tok, h.lowSKU)
		require.Equal(t, "renew", renewQ["action"])
		renewOrd := h.mustData(h.redeem(tok, h.lowSKU, "s6_renew", renewQ))["order"].(map[string]any)
		renewOrderID := renewOrd["id"].(string)
		h.dispatchCommerceOne()
		_, err := h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(renewOrderID)
		h.dispatchCommerceOne()

		require.Equal(t, "300", h.balance(tok))
		_, _, _, expBeforeCancel, _ := h.panelUserSnapshot(root.username())
		require.Equal(t, root.ExpiresAt+30*86400, expBeforeCancel)

		// 注入 Marzban PUT 瞬态 503：同步撤销调用降级为异步 CANCELLING（REFUND_PENDING），不得提前退分
		h.panel.failChange.Store(true)
		asyncRes := h.mustData(h.cancelVPNOrder(tok, renewOrderID, "s6_cancel_async"))
		require.Equal(t, "CANCELLING", asyncRes["cancel_status"])
		require.Equal(t, "REFUND_PENDING", asyncRes["settlement_status"])
		require.Equal(t, "300", h.balance(tok), "CANCELLING 期间不得提前退回余额")
		_, _, _, expStillExtended, _ := h.panelUserSnapshot(root.username())
		require.Equal(t, expBeforeCancel, expStillExtended)

		// 1. VPN 取消补偿 Worker 执行成功：先验证失败写入了未来退避时间再推进重试，缩回 Marzban expire、落 cancel_state=2 与 failure_code='buyer_cancelled'
		var cancellingSub subscription
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("order_id = ? AND renewal_subscription_id = ?", renewOrderID, root.ID).
			Take(&cancellingSub).Error)
		require.NotNil(t, cancellingSub.CancelNextAttempt)
		require.True(t, cancellingSub.CancelNextAttempt.After(time.Now().UTC()))
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("id = ?", cancellingSub.ID).
			Update("cancel_next_attempt", time.Now().UTC().Add(-time.Second)).Error)

		worked, err := h.vpn.processPendingCancellations(t.Context())
		require.NoError(t, err)
		require.True(t, worked)
		_, _, _, expAfterCompensate, _ := h.panelUserSnapshot(root.username())
		require.Equal(t, root.ExpiresAt, expAfterCompensate, "补偿成功后 Marzban expire 必须缩回原主订阅到期时间")

		var renSub subscription
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("order_id = ? AND renewal_subscription_id = ?", renewOrderID, root.ID).
			Take(&renSub).Error)
		require.Equal(t, cancelCancelled, renSub.CancelState)
		require.Equal(t, "buyer_cancelled", renSub.FailureCode)

		// 2. Commerce 履约 Worker 通过真实 gRPC GetFulfillment 轮询到已取消结果并完成原路退款
		h.makeCommerceOrderDue(renewOrderID)
		h.dispatchCommerceOne()

		require.Equal(t, "400", h.balance(tok), "Commerce 轮询确认后必须原路退回 100 余额")
		doneOrder := h.order(tok, renewOrderID)
		require.Equal(t, "REFUNDED", doneOrder["settlement_status"])
		require.Equal(t, "NOT_DELIVERED", doneOrder["fulfillment_status"])

		// 重复调用 CancelMyVPNOrder 幂等返回且不再二次退分
		idempRes := h.mustData(h.cancelVPNOrder(tok, renewOrderID, "s6_cancel_idemp"))
		require.Equal(t, "CANCELLED", idempRes["cancel_status"])
		require.Equal(t, "REFUNDED", idempRes["settlement_status"])
		require.Equal(t, "400", h.balance(tok))
	})

	t.Run("场景7_续期跨期翻滚边界与只读预览及链式升档基数", func(t *testing.T) {
		h := newVPNLifecycleHarness(t)
		const uid int64 = 28
		tok := h.buyerTok(uid)
		h.fundBuyer(uid, "1500", "s7_fund")

		_, root := h.activateUser(uid, h.lowSKU, "s7")

		// 1. 货架只读预览 preview_only=true 不落库 blade_commerce_upgrade_quote 且不返回 confirmation
		var beforeQuotes int64
		require.NoError(t, h.db.Table("blade_commerce_upgrade_quote").Where("tenant_id = ?", "shop").Count(&beforeQuotes).Error)
		roEnvelope := h.callHTTP(tok, http.MethodGet, "/blade-commerce/shop/preview?sku_id="+h.highSKU+"&preview_only=true", nil)
		roData := h.mustData(roEnvelope)
		require.Equal(t, "upgrade", roData["action"])
		require.NotNil(t, roData["upgrade_credit"])
		require.Empty(t, roData["confirmation"])
		var afterROQuotes int64
		require.NoError(t, h.db.Table("blade_commerce_upgrade_quote").Where("tenant_id = ?", "shop").Count(&afterROQuotes).Error)
		require.Equal(t, beforeQuotes, afterROQuotes)

		// 2. 购买直接续期并进入「刚跨期尚未翻滚流量」临界窗口：starts_at <= now < expires_at 且 traffic_state = 0
		renewQ := h.preview(tok, h.lowSKU)
		renewOrd := h.mustData(h.redeem(tok, h.lowSKU, "s7_renew", renewQ))["order"].(map[string]any)
		renewOrderID := renewOrd["id"].(string)
		h.dispatchCommerceOne()
		_, err := h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(renewOrderID)
		h.dispatchCommerceOne()

		now := time.Now().Unix()
		require.NoError(t, subscriptionRows(h.operator, h.db).Where("id = ?", root.ID).Update("expires_at", now-10).Error)
		require.NoError(t, subscriptionRows(h.operator, h.db).
			Where("renewal_subscription_id = ? AND status = ?", root.ID, subscriptionDelivered).
			Updates(map[string]any{
				"starts_at":            now - 10,
				"expires_at":           now + 29*86400,
				"traffic_next_attempt": time.Unix(now-10, 0).UTC(),
			}).Error)

		// 此时升档预览必须被拦为 account_pending，避免误用过期 root 或丢弃新续期权益
		pendingUpQ := h.preview(tok, h.highSKU)
		require.Equal(t, "account_pending", pendingUpQ["reason"])

		// 驱动 VPN 流量周期翻滚完毕后，再升档应准确指向续期订单为源周期
		_, err = h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		upBPreview := h.preview(tok, h.highSKU)
		require.Equal(t, "upgrade", upBPreview["action"])
		require.Empty(t, upBPreview["reason"])
		upBCredit := upBPreview["upgrade_credit"].(map[string]any)
		require.Equal(t, renewOrderID, upBCredit["source_order_id"])

		// 3. 链式升档：A(续期 100) -> B(高档原价 300) -> C(旗舰 600)，C 的 source_paid_points 必须是 B 的原价 300
		upBOrd := h.mustData(h.redeem(tok, h.highSKU, "s7_up_b", upBPreview))["order"].(map[string]any)
		upBOrderID := upBOrd["id"].(string)
		h.dispatchCommerceOne()
		_, err = h.vpn.processDueSubscriptions(t.Context())
		require.NoError(t, err)
		h.makeCommerceOrderDue(upBOrderID)
		h.dispatchCommerceOne()
		require.Equal(t, "DELIVERED", h.order(tok, upBOrderID)["fulfillment_status"])

		upCPreview := h.preview(tok, h.ultraSKU)
		require.Equal(t, "upgrade", upCPreview["action"])
		upCCredit := upCPreview["upgrade_credit"].(map[string]any)
		require.Equal(t, upBOrderID, upCCredit["source_order_id"])
		require.Equal(t, "300", upCCredit["source_paid_points"], "链式升档必须使用上笔升档原价作为折抵基数")
	})
}
