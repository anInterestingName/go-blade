//go:build integration

// Package server 验证真实 PostgreSQL 上的面板入站目录。
package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"gorm.io/gorm"
)

func testPanelInboundCatalog(t *testing.T, db *gorm.DB) {
	t.Helper()
	const original = `{"vless":[{"tag":"香港","protocol":"vless","network":"tcp","tls":"reality"},{"tag":"美国","protocol":"vless","network":"ws","tls":"tls"}],"vmess":[{"tag":"香港","protocol":"vmess","network":"ws","tls":"none"}]}`
	const renamed = `{"vless":[{"tag":"香港新","protocol":"vless","network":"tcp","tls":"reality"},{"tag":"美国","protocol":"vless","network":"ws","tls":"tls"}],"vmess":[{"tag":"香港","protocol":"vmess","network":"ws","tls":"none"}]}`
	var body atomic.Value
	body.Store(original)
	var offline atomic.Bool
	var upstreamReads atomic.Int32
	panel := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/admin/token":
			if r.FormValue("username") != "panel-user" || r.FormValue("password") != "panel-password" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"panel-user","access":"admin"}`))
			_, _ = io.WriteString(w, `{"access_token":"header.`+payload+`.signature","token_type":"bearer"}`)
		case "/api/inbounds":
			upstreamReads.Add(1)
			if r.Header.Get("Authorization") == "" || offline.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, body.Load().(string))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(panel.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: panel.Certificate().Raw}), 0600))
	access := inventoryAccess(func(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error) {
		userID := jwt.FromClaims(ctx).UserID
		return &systemv1.ResolveBusinessAccessResponse{Allowed: userID == 7 || req.Permission == v1.PermissionPanelView, AllData: true, UserId: userID, DeptId: 9}, nil
	})
	cfg := config.PanelStoreConfig{
		KeyringJSON: `{"active":1,"keys":{"1":"` + base64.StdEncoding.EncodeToString(make([]byte, 32)) + `"}}`,
		CAFile:      ca, AllowedOrigins: []string{panel.URL}, Timeout: time.Second,
	}
	first, second := New(access, nil, db), New(access, nil, db)
	for _, s := range []*Server{first, second} {
		require.NoError(t, s.EnablePanelStore(cfg, true))
		t.Cleanup(s.ClosePanelStore)
	}
	ctx := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	makePanel := func(key string) *v1.PanelIDRequest {
		row, err := first.SavePanel(ctx, &v1.SavePanelRequest{
			Key: key, Name: key, Origin: panel.URL, Username: "panel-user", Password: "panel-password", Enabled: true, CreateProtocol: "vless",
		})
		require.NoError(t, err)
		return &v1.PanelIDRequest{Id: row.Id}
	}
	id, otherID := makePanel("catalog-a"), makePanel("catalog-b")
	_, err := first.GetPanelInbounds(fixtureIdentity(t, "shop", 7), id)
	expectStatus(t, err, codes.PermissionDenied)
	reader := fixtureIdentity(t, tenant.DefaultTenantID, 8)
	_, err = first.RefreshPanelInbounds(reader, id)
	expectStatus(t, err, codes.PermissionDenied)
	_, err = first.GetPanelInbounds(reader, &v1.PanelIDRequest{Id: 1})
	expectStatus(t, err, codes.NotFound)
	before, err := first.GetPanelInbounds(reader, id)
	require.NoError(t, err)
	require.Equal(t, v1.PanelInboundCatalog_NEVER_SYNCED, before.SyncState)
	require.Zero(t, upstreamReads.Load())

	synced, err := first.RefreshPanelInbounds(ctx, id)
	require.NoError(t, err)
	require.Equal(t, v1.PanelInboundCatalog_SYNCED, synced.SyncState)
	require.Equal(t, "vless", synced.CreateProtocol)
	require.Len(t, synced.Records, 3)
	hk := synced.Records[1]
	require.Equal(t, "香港", hk.Tag)
	require.Equal(t, "香港", synced.Records[2].Tag)
	require.NotEqual(t, hk.Id, synced.Records[2].Id)
	other, err := first.RefreshPanelInbounds(ctx, otherID)
	require.NoError(t, err)
	require.NotEqual(t, hk.Id, other.Records[1].Id)
	require.NoError(t, panelInbounds(ctx, db, snowflake.ID(id.Id)).Where("id = ?", hk.Id).Update("status", inboundPublished).Error)
	stored, err := second.GetPanelInbounds(reader, id)
	require.NoError(t, err)
	require.True(t, stored.Records[1].Published)
	require.EqualValues(t, 2, upstreamReads.Load())

	offline.Store(true)
	failed, err := second.RefreshPanelInbounds(ctx, id)
	require.NoError(t, err)
	require.Equal(t, v1.PanelInboundCatalog_STALE, failed.SyncState)
	require.Equal(t, stored.SyncedAt, failed.SyncedAt)
	require.Len(t, failed.Records, 3)
	require.True(t, failed.Records[1].Published)

	offline.Store(false)
	body.Store(renamed)
	recovered, err := first.RefreshPanelInbounds(ctx, id)
	require.NoError(t, err)
	require.Equal(t, v1.PanelInboundCatalog_SYNCED, recovered.SyncState)
	require.Len(t, recovered.Records, 4)
	missing := recovered.Records[3]
	require.Equal(t, hk.Id, missing.Id)
	require.True(t, missing.Missing)
	require.False(t, missing.Published)
	require.Equal(t, "香港新", recovered.Records[1].Tag)
	require.NotEqual(t, hk.Id, recovered.Records[1].Id)

	body.Store(`{}`)
	empty, err := first.RefreshPanelInbounds(ctx, otherID)
	require.NoError(t, err)
	require.Equal(t, v1.PanelInboundCatalog_SYNCED, empty.SyncState)
	require.NotEmpty(t, empty.SyncedAt)
	for _, item := range empty.Records {
		require.True(t, item.Missing)
	}
	emptyID := makePanel("catalog-empty")
	empty, err = first.RefreshPanelInbounds(ctx, emptyID)
	require.NoError(t, err)
	require.Equal(t, v1.PanelInboundCatalog_SYNCED, empty.SyncState)
	require.Empty(t, empty.Records)
}

// TestMarzban084PanelInboundCatalog 核对隔离 Marzban v0.8.4 的三个 VLESS 测试标签。
func TestMarzban084PanelInboundCatalog(t *testing.T) {
	origin := os.Getenv("BLADE_TEST_MARZBAN_HTTP_ORIGIN")
	if origin == "" {
		t.Skip("需要隔离 Marzban v0.8.4 的 BLADE_TEST_MARZBAN_HTTP_ORIGIN")
	}
	target, err := url.Parse(origin)
	require.NoError(t, err)
	require.Equal(t, "http", target.Scheme)
	require.Equal(t, "127.0.0.1", target.Hostname())
	password := os.Getenv("BLADE_TEST_MARZBAN_PASSWORD")
	if password == "" {
		t.Fatal("需要隔离 Marzban 测试凭据")
	}
	var dropCreation atomic.Bool
	var hideUS atomic.Bool
	var creations atomic.Int32
	router := httputil.NewSingleHostReverseProxy(target)
	router.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Method == http.MethodPost && resp.Request.URL.Path == "/api/user" && resp.StatusCode < 300 {
			creations.Add(1)
			if dropCreation.Swap(false) {
				resp.StatusCode = http.StatusBadGateway
			}
		}
		if resp.Request.URL.Path == "/api/inbounds" && hideUS.Load() {
			const body = `{"vless":[{"tag":"Hong Kong","protocol":"vless","network":"tcp","tls":"none"}]}`
			_ = resp.Body.Close()
			resp.Body = io.NopCloser(strings.NewReader(body))
			resp.ContentLength = int64(len(body))
			resp.Header.Del("Content-Length")
		}
		return nil
	}
	proxy := httptest.NewTLSServer(router)
	t.Cleanup(proxy.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: proxy.Certificate().Raw}), 0600))
	db := newVPNPostgreSQLDB(t)
	s := New(inventoryAccess(subscriptionFixtureAccess), nil, db)
	require.NoError(t, s.EnablePanelStore(config.PanelStoreConfig{
		KeyringJSON: `{"active":1,"keys":{"1":"` + base64.StdEncoding.EncodeToString(make([]byte, 32)) + `"}}`,
		CAFile:      ca, AllowedOrigins: []string{proxy.URL},
	}, true))
	t.Cleanup(s.ClosePanelStore)
	s.EnableAccountManagement(nil, "")
	s.EnableSubscriptions()
	s.SetRuntimeSettings(defaultOperatorGrantReader{})
	ctx := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	panel, err := s.SavePanel(ctx, &v1.SavePanelRequest{
		Key: "isolated-marzban", Name: "Isolated Marzban", Origin: proxy.URL, Username: "inbound-test",
		Password: password, Enabled: true, CreateProtocol: "vless",
	})
	require.NoError(t, err)
	panelID := &v1.PanelIDRequest{Id: panel.Id}
	probed, err := s.ProbePanel(ctx, panelID)
	require.NoError(t, err)
	require.Equal(t, v1.GetPanelStatusResponse_PANEL_STATUS_CONNECTED, probed.GetProbe().GetStatus())
	require.Equal(t, "0.8.4", probed.GetProbe().GetVersion())
	catalog, err := s.RefreshPanelInbounds(ctx, panelID)
	require.NoError(t, err)
	require.Equal(t, v1.PanelInboundCatalog_SYNCED, catalog.SyncState)
	var tags []string
	for _, record := range catalog.Records {
		require.Equal(t, "vless", record.Protocol)
		require.Equal(t, "tcp", record.Transport)
		require.Equal(t, "none", record.Security)
		require.False(t, record.Published)
		tags = append(tags, record.Tag)
	}
	require.ElementsMatch(t, []string{"Hong Kong", "United States", "United States AI"}, tags)

	// 隔离面板的节点已经过测试夹具核对，可以作为已上架目录数据使用。
	require.NoError(t, panelInbounds(ctx, db, snowflake.ID(panel.Id)).Update("status", inboundPublished).Error)
	nodeByTag := make(map[string]int64)
	for _, record := range catalog.Records {
		nodeByTag[record.Tag] = record.Id
	}
	operator := fixtureIdentity(t, "shop", 7)
	bind := func(planID int64, enabled bool) {
		_, err := s.SetPanelPlanBinding(ctx, &v1.SetPanelPlanBindingRequest{PanelId: panel.Id, TenantId: "shop", PlanId: planID, Enabled: enabled})
		require.NoError(t, err)
	}
	publish := func(plan *v1.PlanView, nodes []int64) *v1.PlanView {
		tier := int32(1)
		if plan.Code == "test-pro" {
			tier = 2
		}
		draft, err := s.SavePlanDraft(operator, &v1.SavePlanDraftRequest{
			Plan:             &v1.PlanRevisionRequest{Id: plan.Id, Revision: plan.Revision},
			Terms:            &v1.PlanTerms{Name: plan.Code, DurationDays: 30, QuotaBytes: 1000, Tier: tier},
			InboundSelection: &v1.PlanInboundSelection{PanelId: panel.Id, InboundIds: nodes},
		})
		require.NoError(t, err)
		version, err := s.PublishPlan(operator, &v1.PlanRevisionRequest{Id: draft.Id, Revision: draft.Revision})
		require.NoError(t, err)
		return version
	}
	makePlan := func(code string, nodes []int64) *v1.PlanView {
		draft, err := s.CreatePlan(operator, &v1.CreatePlanRequest{Code: code, Terms: &v1.PlanTerms{Name: code, DurationDays: 30, QuotaBytes: 1000}})
		require.NoError(t, err)
		bind(draft.Id, true)
		return publish(draft, nodes)
	}
	basic := makePlan("test-basic", []int64{nodeByTag["Hong Kong"]})
	pro := makePlan("test-pro", []int64{nodeByTag["Hong Kong"], nodeByTag["United States"], nodeByTag["United States AI"]})
	grantRequest := func(plan *v1.PlanView, owner int64, requestID string) *v1.GrantSubscriptionRequest {
		return &v1.GrantSubscriptionRequest{PanelId: panel.Id, VersionId: plan.Published.Id, OwnerUserId: owner, RequestId: requestID}
	}
	basicRequest := grantRequest(basic, 22, "inbound-first-basic")
	_, err = s.GrantSubscription(operator, basicRequest)
	require.NoError(t, err)
	updated := publish(basic, []int64{nodeByTag["United States"]})
	bind(basic.Id, false)
	require.Equal(t, "United States", updated.Published.InboundScope.Nodes[0].Tag)
	makeDue := func(wantErr error) {
		makeSubscriptionsDue(t, db)
		_, err := s.processDueSubscriptions(t.Context())
		require.ErrorIs(t, err, wantErr)
	}
	dropCreation.Store(true)
	makeDue(marzban.ErrUnavailable)
	awaiting, err := s.GrantSubscription(operator, basicRequest)
	require.NoError(t, err)
	require.Equal(t, "uncertain", awaiting.State)
	makeDue(nil)
	makeDue(nil)
	assertNativeGrant(t, s, db, proxy, operator, basicRequest, []string{"Hong Kong"}, []string{"11080"})
	require.EqualValues(t, 1, creations.Load())

	proRequest := grantRequest(pro, 23, "inbound-first-pro")
	_, err = s.GrantSubscription(operator, proRequest)
	require.NoError(t, err)
	makeDue(nil)
	makeDue(nil)
	assertNativeGrant(t, s, db, proxy, operator, proRequest, tags, []string{"11080", "11081", "11082"})

	missingRequest := grantRequest(pro, 24, "inbound-missing-pro")
	_, err = s.GrantSubscription(operator, missingRequest)
	require.NoError(t, err)
	hideUS.Store(true)
	makeDue(nil)
	missing, err := s.GrantSubscription(operator, missingRequest)
	require.NoError(t, err)
	require.Equal(t, "not_delivered", missing.State)
	require.Equal(t, "inbound_unavailable", missing.FailureCode)
	require.EqualValues(t, 2, creations.Load())

	hideUS.Store(false)
	bind(basic.Id, true)
	commerce := &fulfillmentBackend{vpn: s, buyers: subscriptionBuyerLookup{}}
	buy := func(plan *v1.PlanView, buyer, product, id int64, action string) *fv1.FulfillmentResult {
		t.Helper()
		preview := &fv1.PreviewPurchaseRequest{
			BuyerId: strconv.FormatInt(buyer, 10), ProductId: strconv.FormatInt(product, 10),
			VersionId: strconv.FormatInt(plan.GetPublished().Id, 10), Quantity: 1,
		}
		terms, err := commerce.PreviewPurchase(operator, preview)
		require.NoError(t, err)
		require.Empty(t, terms.Reason)
		require.Equal(t, action, terms.GetTerms().GetAction())
		request := &fv1.SubmitFulfillmentRequest{
			BuyerId: preview.BuyerId, ProductId: preview.ProductId, VersionId: preview.VersionId, Quantity: 1,
			FulfillmentId: strconv.FormatInt(id, 10), OrderId: strconv.FormatInt(id+1000, 10), PurchaseTerms: terms.Terms,
		}
		out, err := commerce.SubmitFulfillment(operator, request)
		require.NoError(t, err)
		require.Equal(t, fulfillment.Processing, out.Status)
		return out
	}
	assertPurchase := func(owner int64, wantTags, wantPorts []string) *v1.SubscriptionView {
		t.Helper()
		buyer := fixtureIdentity(t, "shop", owner)
		mine, err := s.ListMySubscriptions(buyer, &v1.ListMySubscriptionsRequest{})
		require.NoError(t, err)
		current := mine.GetSummary().GetCurrentPeriod()
		require.Equal(t, "confirmed", current.GetNodeState())
		require.ElementsMatch(t, wantTags, current.GetNodeNames())
		assertNativePorts(t, s, proxy, buyer, current.Id, wantPorts)
		return current
	}
	buy(basic, 25, 501, 51, "activate")
	buy(pro, 26, 502, 52, "activate")
	makeDue(nil)
	makeDue(nil)
	assertPurchase(25, []string{"Hong Kong"}, []string{"11080"})
	high := assertPurchase(26, tags, []string{"11080", "11081", "11082"})
	buyer := fixtureIdentity(t, "shop", 26)
	linkBefore, err := s.GetMySubscriptionLink(buyer, &v1.SubscriptionIDRequest{Id: high.Id})
	require.NoError(t, err)
	reachablePort, removedPort, checkTraffic := strings.Cut(os.Getenv("BLADE_TEST_MARZBAN_VLESS_PORTS"), ",")
	var oldNodes map[string]*url.URL
	if checkTraffic {
		oldNodes = assertNativePorts(t, s, proxy, buyer, high.Id, []string{"11080", "11081", "11082"})
		require.True(t, fixtureVLESSConnects(t.Context(), oldNodes["11080"], reachablePort))
		require.True(t, fixtureVLESSConnects(t.Context(), oldNodes["11081"], removedPort))
	}
	buy(basic, 26, 501, 53, "downgrade")
	assertPurchase(26, tags, []string{"11080", "11081", "11082"})
	now := time.Now().Unix()
	require.NoError(t, subscriptionRows(operator, db).Where("id = ?", high.Id).
		Updates(map[string]any{"expires_at": now - 1, "service_expires_at": now - 1}).Error)
	require.NoError(t, subscriptionRows(operator, db).Where("owner_user_id = ? AND request_id = ? AND change_type = ?", 26, "53", "downgrade").
		Updates(map[string]any{"starts_at": now - 1, "expires_at": now + 86400, "next_attempt": time.Unix(now-1, 0).UTC()}).Error)
	makeDue(nil)
	low := assertPurchase(26, []string{"Hong Kong"}, []string{"11080"})
	linkAfter, err := s.GetMySubscriptionLink(buyer, &v1.SubscriptionIDRequest{Id: low.Id})
	require.NoError(t, err)
	require.True(t, linkBefore.Url == linkAfter.Url, "降档必须复用原订阅链接")
	require.EqualValues(t, 4, creations.Load(), "降档必须复用面板账户")
	if checkTraffic {
		require.Eventually(t, func() bool {
			return fixtureVLESSConnects(t.Context(), oldNodes["11080"], reachablePort) &&
				!fixtureVLESSConnects(t.Context(), oldNodes["11081"], removedPort)
		}, 8*time.Second, 200*time.Millisecond, "降档应撤销已保存节点的新连接，保留目标节点的连通性")
	}
	stagedPort := os.Getenv("BLADE_TEST_MARZBAN_STAGED_PORT")
	if checkTraffic && stagedPort != "" {
		const stagedTag = "Controlled Rollout"
		basePeriod := assertPurchase(25, []string{"Hong Kong"}, []string{"11080"})
		admin := fixtureMarzbanAdmin(t, target, password)
		var core struct {
			Inbounds []json.RawMessage `json:"inbounds"`
		}
		var fullCore map[string]json.RawMessage
		admin(http.MethodGet, "/api/core/config", nil, &fullCore)
		require.NoError(t, json.Unmarshal(fullCore["inbounds"], &core.Inbounds))
		changeCore := func(listen string) {
			t.Helper()
			staged, err := json.Marshal(map[string]any{"tag": stagedTag, "port": 11083, "listen": listen, "protocol": "vless",
				"settings": map[string]any{"clients": []any{}, "decryption": "none"}, "streamSettings": map[string]string{"network": "tcp", "security": "none"}})
			require.NoError(t, err)
			fullCore["inbounds"], err = json.Marshal(append(append([]json.RawMessage(nil), core.Inbounds...), staged))
			require.NoError(t, err)
			admin(http.MethodPut, "/api/core/config", fullCore, nil)
		}
		setHost := func(hidden bool) {
			t.Helper()
			admin(http.MethodPut, "/api/hosts", map[string]any{stagedTag: []map[string]any{{"remark": stagedTag, "address": "127.0.0.1", "is_disabled": hidden}}}, nil)
		}
		managed, err := s.readPanel(ctx, panel.Key)
		require.NoError(t, err)
		writer := managed.(AccountWriter)
		keepHK := marzban.AccountChange{Inbounds: map[string][]string{"vless": {"Hong Kong"}}}
		external, err := writer.CreateAccount(ctx, "outside-project", "fixture-external", "vless", keepHK)
		require.NoError(t, err)
		changeCore("127.0.0.1")
		setHost(true)
		catalog, err := s.RefreshPanelInbounds(ctx, panelID)
		require.NoError(t, err)
		var stagedID int64
		for _, node := range catalog.Records {
			if node.Tag == stagedTag {
				stagedID = node.Id
				require.False(t, node.Published)
			}
		}
		require.Positive(t, stagedID)
		basicBuyer := fixtureIdentity(t, "shop", 25)
		baseNodes := assertNativePorts(t, s, proxy, basicBuyer, basePeriod.Id, []string{"11080"})
		require.False(t, fixtureVLESSConnects(t.Context(), baseNodes["11080"], stagedPort), "隔离入口在授权核对前不可达")
		req := &v1.InboundRolloutRequest{PanelId: panel.Id, InboundId: stagedID, Revision: catalog.Revision,
			Action: "isolate", IngressIsolated: true, SubscriptionHostHidden: true}
		_, err = s.SetInboundRollout(ctx, req)
		require.NoError(t, err)
		req.Action, req.ExternalAccountsChecked, req.ConnectivityChecked = "publish", true, true
		_, err = s.SetInboundRollout(ctx, req)
		expectStatus(t, err, codes.FailedPrecondition)
		page, err := s.ListInboundReview(ctx, &v1.InboundReviewListRequest{PanelId: panel.Id, View: "accounts"})
		require.NoError(t, err)
		require.Len(t, page.Records, 4)
		for _, account := range page.Records {
			require.Equal(t, "drift", account.State)
			require.Contains(t, account.ObservedTags, stagedTag)
			checked, err := s.ApplyInboundReview(ctx, &v1.InboundReviewRequest{PanelId: panel.Id, Revision: catalog.Revision,
				AccountId: account.AccountId, RequestId: "staged-inbound-" + strconv.FormatInt(account.AccountId, 10)})
			require.NoError(t, err)
			require.Equal(t, "verified", checked.State)
		}
		snapshot, err := managed.Account(ctx, external.Username)
		require.NoError(t, err)
		require.Contains(t, snapshot.Inbounds["vless"], stagedTag)
		_, err = writer.ChangeAccount(ctx, external.Username, external.CreatedAt, keepHK)
		require.NoError(t, err)
		snapshot, err = managed.Account(ctx, external.Username)
		require.NoError(t, err)
		require.True(t, keepHK.Matches(snapshot))
		_, err = s.SetInboundRollout(ctx, req)
		require.NoError(t, err)
		pro = publish(pro, []int64{nodeByTag["Hong Kong"], nodeByTag["United States"], nodeByTag["United States AI"], stagedID})
		buy(pro, 26, 502, 54, "upgrade")
		makeDue(nil)
		changeCore("0.0.0.0")
		setHost(false)
		upgraded := assertPurchase(26, append(tags, stagedTag), []string{"11080", "11081", "11082", "11083"})
		advancedNodes := assertNativePorts(t, s, proxy, buyer, upgraded.Id, []string{"11080", "11081", "11082", "11083"})
		assertNativePorts(t, s, proxy, basicBuyer, basePeriod.Id, []string{"11080"})
		require.Eventually(t, func() bool {
			return fixtureVLESSConnects(t.Context(), advancedNodes["11083"], stagedPort) &&
				fixtureVLESSConnects(t.Context(), baseNodes["11080"], reachablePort) &&
				!fixtureVLESSConnects(t.Context(), baseNodes["11080"], stagedPort)
		}, 10*time.Second, 200*time.Millisecond, "基础账户手工导入新节点应失败，已生效的新高级权益应可连接")
	}
}

func fixtureMarzbanAdmin(t *testing.T, target *url.URL, password string) func(string, string, any, any) {
	t.Helper()
	client := &http.Client{Timeout: 12 * time.Second}
	resp, err := client.PostForm(target.String()+"/api/admin/token", url.Values{"username": {"inbound-test"}, "password": {password}})
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var token struct {
		AccessToken string `json:"access_token"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&token))
	require.NotEmpty(t, token.AccessToken)
	return func(method, path string, input, output any) {
		t.Helper()
		body, err := json.Marshal(input)
		require.NoError(t, err)
		r, err := http.NewRequestWithContext(t.Context(), method, target.String()+path, bytes.NewReader(body))
		require.NoError(t, err)
		r.Header.Set("Authorization", "Bearer "+token.AccessToken)
		r.Header.Set("Content-Type", "application/json")
		response, err := client.Do(r)
		require.NoError(t, err)
		defer response.Body.Close()
		require.Equal(t, http.StatusOK, response.StatusCode, "%s %s", method, path)
		if output != nil {
			require.NoError(t, json.NewDecoder(response.Body).Decode(output))
		}
	}
}

func assertNativeGrant(t *testing.T, s *Server, db *gorm.DB, proxy *httptest.Server, operator context.Context,
	grant *v1.GrantSubscriptionRequest, wantTags, wantPorts []string) {
	t.Helper()
	view, err := s.GrantSubscription(operator, grant)
	require.NoError(t, err)
	require.Equal(t, "active", view.State)
	var row subscription
	require.NoError(t, subscriptionRows(operator, db).Where("id = ?", view.Id).Take(&row).Error)
	require.ElementsMatch(t, wantTags, row.InboundTags)
	managedPanel, err := s.readPanel(operator, row.PanelKey)
	require.NoError(t, err)
	snapshot, err := managedPanel.Account(operator, row.username())
	require.NoError(t, err)
	require.Len(t, snapshot.Inbounds, 1)
	require.ElementsMatch(t, wantTags, snapshot.Inbounds["vless"])

	owner := fixtureIdentity(t, "shop", grant.OwnerUserId)
	assertNativePorts(t, s, proxy, owner, row.ID.Int64(), wantPorts)
}

func assertNativePorts(t *testing.T, s *Server, proxy *httptest.Server, owner context.Context, id int64, wantPorts []string) map[string]*url.URL {
	t.Helper()
	link, err := s.GetMySubscriptionLink(owner, &v1.SubscriptionIDRequest{Id: id})
	require.NoError(t, err)
	subURL, err := url.Parse(link.Url)
	if err != nil || !strings.HasPrefix(subURL.Path, "/sub/") {
		t.Fatal("原生订阅地址无效")
	}
	resp, err := proxy.Client().Get(proxy.URL + strings.TrimSuffix(subURL.EscapedPath(), "/") + "/v2ray")
	if err != nil {
		t.Fatal("原生订阅请求失败")
	}
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	encoded, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	require.NoError(t, err)
	payload, err := base64.StdEncoding.DecodeString(string(encoded))
	require.NoError(t, err)
	var ports []string
	configs := make(map[string]*url.URL)
	for _, entry := range strings.Fields(string(payload)) {
		parsed, err := url.Parse(entry)
		if err != nil || parsed.Scheme != "vless" {
			t.Fatal("原生订阅包含无效配置")
		}
		ports = append(ports, parsed.Port())
		configs[parsed.Port()] = parsed
	}
	require.ElementsMatch(t, wantPorts, ports)
	return configs
}

// fixtureVLESSConnects 用已保存节点的 UUID 走隔离的 TCP 入站，访问容器内的本地 HTTP 服务。
func fixtureVLESSConnects(ctx context.Context, node *url.URL, port string) bool {
	if node == nil || node.User == nil {
		return false
	}
	id, err := hex.DecodeString(strings.ReplaceAll(node.User.Username(), "-", ""))
	if err != nil || len(id) != 16 {
		return false
	}
	dialer := net.Dialer{Timeout: time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		return false
	}
	defer conn.Close()
	if conn.SetDeadline(time.Now().Add(time.Second)) != nil {
		return false
	}
	// VLESS v0，空附加字段，TCP 到 127.0.0.1:8000。
	request := append([]byte{0}, id...)
	request = append(request, 0, 1, 0x1f, 0x40, 1, 127, 0, 0, 1)
	request = append(request, "GET / HTTP/1.0\r\nHost: localhost\r\n\r\n"...)
	if _, err := conn.Write(request); err != nil {
		return false
	}
	var response [7]byte
	_, err = io.ReadFull(conn, response[:])
	return err == nil && response[0] == 0 && response[1] == 0 && string(response[2:]) == "HTTP/"
}
