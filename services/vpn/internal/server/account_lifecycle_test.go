package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type lifecycleTestSettings struct {
	manualWrite atomic.Bool
	allowLink   atomic.Bool
	grantAllow  atomic.Bool
}

func (s *lifecycleTestSettings) GetBool(_ context.Context, def settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	val := def.DefaultBool
	switch def.Key {
	case v1.KeyAccountManualWriteEnabled:
		val = s.manualWrite.Load()
	case v1.KeySelfLinkEnabled:
		val = s.allowLink.Load()
	case v1.KeyOperatorGrantEnabled:
		val = s.grantAllow.Load()
	case v1.KeyCommerceFulfillmentEnabled:
		val = true
	}
	return settings.BoolResult{Key: def.Key, Value: val, Source: settings.SourceDefault}, nil
}

func (s *lifecycleTestSettings) GetServiceBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.GetBool(ctx, def, mode)
}

type lifecycleAccessStub struct {
	deny map[string]bool
}

func (a lifecycleAccessStub) ResolveBusinessAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	if a.deny != nil && a.deny[req.GetPermission()] {
		return nil, status.Error(codes.PermissionDenied, "denied")
	}
	uid := int64(22)
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		uid = claims.UserID
	}
	return &systemv1.ResolveBusinessAccessResponse{
		Allowed:         true,
		AllData:         true,
		IncludeSelf:     true,
		UserId:          uid,
		DeptId:          12,
		TargetUserValid: true,
		TargetDeptId:    12,
		DeptIds:         []int64{12},
	}, nil
}

type mockMarzbanUser struct {
	Username            string                     `json:"username"`
	CreatedAt           string                     `json:"created_at"`
	Status              string                     `json:"status"`
	UsedTraffic         int64                      `json:"used_traffic"`
	LifetimeUsedTraffic int64                      `json:"lifetime_used_traffic"`
	DataLimit           *int64                     `json:"data_limit"`
	Expire              *int64                     `json:"expire"`
	ResetStrategy       string                     `json:"data_limit_reset_strategy,omitempty"`
	Note                string                     `json:"note,omitempty"`
	Proxies             map[string]json.RawMessage `json:"proxies,omitempty"`
	NextPlan            json.RawMessage            `json:"next_plan"`
	SubscriptionURL     string                     `json:"subscription_url"`
	NotFound            bool                       `json:"-"`
	SubVersion          int                        `json:"-"`
}

type lifecycleMockPanel struct {
	mu               sync.Mutex
	users            map[string]*mockMarzbanUser
	putBodies        []map[string]any
	revokeHits       atomic.Int32
	deleteHits       atomic.Int32
	failRevokeStatus atomic.Int32
	beforeMutation   func(*http.Request)
	server           *httptest.Server
	caPath           string
}

func newLifecycleMockPanel(t *testing.T) *lifecycleMockPanel {
	t.Helper()
	p := &lifecycleMockPanel{
		users: make(map[string]*mockMarzbanUser),
	}
	p.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/admin/token":
			payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"panel-admin","access":"admin"}`))
			_, _ = fmt.Fprintf(w, `{"access_token":"header.%s.sig","token_type":"bearer"}`, payload)
			return
		case r.Method == http.MethodGet && r.URL.Path == "/api/system":
			_, _ = w.Write([]byte(`{"version":"0.8.4"}`))
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/api/user/") {
			http.NotFound(w, r)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, "/api/user/")
		p.mu.Lock()
		beforeMutation := p.beforeMutation
		p.mu.Unlock()
		if beforeMutation != nil && (r.Method == http.MethodDelete || r.Method == http.MethodPost && strings.HasSuffix(rest, "/reset")) {
			beforeMutation(r)
		}
		if strings.HasSuffix(rest, "/reset") && r.Method == http.MethodPost {
			uname := strings.TrimSuffix(rest, "/reset")
			p.mu.Lock()
			u, ok := p.users[uname]
			if !ok || u.NotFound {
				p.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"detail":"User not found"}`))
				return
			}
			u.UsedTraffic = 0
			resp := *u
			p.mu.Unlock()
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		if strings.HasSuffix(rest, "/revoke_sub") && r.Method == http.MethodPost {
			if failCode := int(p.failRevokeStatus.Load()); failCode > 0 {
				w.WriteHeader(failCode)
				_, _ = w.Write([]byte(`{"detail":"panel unavailable"}`))
				return
			}
			uname := strings.TrimSuffix(rest, "/revoke_sub")
			p.mu.Lock()
			u, ok := p.users[uname]
			if !ok || u.NotFound {
				p.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"detail":"User not found"}`))
				return
			}
			p.revokeHits.Add(1)
			u.SubVersion++
			u.SubscriptionURL = fmt.Sprintf("https://panel.example.invalid/sub/%s-v%d", uname, u.SubVersion)
			resp := *u
			p.mu.Unlock()
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		uname := rest
		p.mu.Lock()
		defer p.mu.Unlock()
		u, ok := p.users[uname]
		if !ok || u.NotFound {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"User not found"}`))
			return
		}
		switch r.Method {
		case http.MethodGet:
			if failCode := int(p.failRevokeStatus.Load()); failCode > 0 {
				w.WriteHeader(failCode)
				_, _ = w.Write([]byte(`{"detail":"panel unavailable"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(u)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			var patch map[string]any
			_ = json.Unmarshal(body, &patch)
			p.putBodies = append(p.putBodies, patch)
			if st, ok := patch["status"].(string); ok {
				u.Status = st
			}
			if dl, ok := patch["data_limit"].(float64); ok {
				val := int64(dl)
				u.DataLimit = &val
			}
			if exp, ok := patch["expire"].(float64); ok {
				val := int64(exp)
				u.Expire = &val
			}
			if rs, ok := patch["data_limit_reset_strategy"].(string); ok {
				u.ResetStrategy = rs
			}
			_ = json.NewEncoder(w).Encode(u)
		case http.MethodDelete:
			p.deleteHits.Add(1)
			u.NotFound = true
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"detail":"deleted"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(p.server.Close)
	p.caPath = filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(p.caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.server.Certificate().Raw}), 0600))
	return p
}

func (p *lifecycleMockPanel) setUser(u *mockMarzbanUser) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(u.NextPlan) == 0 {
		u.NextPlan = json.RawMessage("null")
	}
	if u.LifetimeUsedTraffic == 0 {
		u.LifetimeUsedTraffic = u.UsedTraffic
	}
	p.users[u.Username] = u
}

func (p *lifecycleMockPanel) clearPuts() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := append([]map[string]any(nil), p.putBodies...)
	p.putBodies = nil
	return out
}

func newLifecycleTestServer(t *testing.T, panel *lifecycleMockPanel, denyPerms map[string]bool) (*Server, *gorm.DB, *lifecycleTestSettings, int64) {
	t.Helper()
	_, rds := newTestMiniRedis(t)
	db := openSQLiteCollateCompatDB(t, "vpn_lifecycle.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, db)
	require.NoError(t, db.AutoMigrate(&catalogPlan{}, &catalogVersion{}))

	keyBytes := bytes.Repeat([]byte{9}, 32)
	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(keyBytes))
	storeCfg := config.PanelStoreConfig{
		KeyringJSON:    keyJSON,
		CAFile:         panel.caPath,
		AllowedOrigins: []string{panel.server.URL},
		Timeout:        2 * time.Second,
	}
	st := &lifecycleTestSettings{}
	st.allowLink.Store(true)
	st.grantAllow.Store(true)

	srv := NewServer(lifecycleAccessStub{deny: denyPerms}, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(st)

	adminCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 1)
	savedPanel, err := srv.SavePanel(adminCtx, &v1.SavePanelRequest{
		Key:            "sg",
		Name:           "SG Panel",
		Origin:         panel.server.URL,
		Username:       "panel-admin",
		Password:       "panel-secret",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)
	return srv, db, st, savedPanel.GetId()
}

func assertBizCode(t *testing.T, err error, wantCode int) {
	t.Helper()
	require.Error(t, err)
	code, _, ok := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.True(t, ok, "expected biz error, got %v", err)
	require.Equal(t, wantCode, code)
}

type lifecycleBuyerStub struct {
	tenantID string
}

func (b lifecycleBuyerStub) GetUser(_ context.Context, req *systemv1.GetUserRequest, _ ...grpc.CallOption) (*systemv1.GetUserResponse, error) {
	return &systemv1.GetUserResponse{
		User: &systemv1.UserInfo{
			Id:       req.GetUserId(),
			TenantId: b.tenantID,
			DeptId:   12,
			Status:   1,
		},
	}, nil
}

func TestVPNAccountFreezeUnfreezeAndListFilter(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, st, panelID := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(72 * time.Hour).Unix()
	limit10G := int64(10 << 30)

	acct1 := accountBinding{
		ID: 1001, PanelKey: "sg", Username: "bladevpn_1001", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	acct2 := accountBinding{
		ID: 1002, PanelKey: "sg", Username: "bladevpn_1002", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 23, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct1).Error)
	require.NoError(t, db.WithContext(ctx).Create(&acct2).Error)

	// 在途确认中订阅不应阻断冻结。
	subID := snowflake.ID(2001)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: subID, Source: subscriptionOperator, RequestID: "sub-2001", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct1.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit10G, DurationDays: 30, StartsAt: now.Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionConfirming, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1001", CreatedAt: acct1.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &limit10G, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/bladevpn_1001-v1",
	})
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1002", CreatedAt: acct2.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &limit10G, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/bladevpn_1002-v1",
	})

	// 1. manual_write_enabled=false 拦截 quota，但不拦截冻结。
	st.manualWrite.Store(false)
	_, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-quota-blocked-0001", Action: "quota", AccountId: acct1.ID.Int64(), QuotaBytes: &limit10G,
	})
	assertBizCode(t, err, xerr.VPNAccountManualWriteDisabled)

	// 2. 超过 200 字符原因被拒。
	tooLong := strings.Repeat("风", 201)
	_, err = srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-too-long-001", Action: "state", AccountId: acct1.ID.Int64(),
		Enabled: new(false), Reason: tooLong,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 先预热缓存再冻结，验证冻结后缓存失效。
	_, err = srv.cachedSubscriptionLink(ctx, tid, acct1, subID)
	require.NoError(t, err)
	panel.clearPuts()

	// 3. 冻结成功（bypass manual_write_enabled & 在途订阅），不改动 expire、不改动 status=1。
	opFreeze, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-check-0001", Action: "state", AccountId: acct1.ID.Int64(),
		Enabled: new(false), Reason: "  风控核查中  ",
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opFreeze.GetState())

	puts := panel.clearPuts()
	require.Len(t, puts, 1)
	require.Equal(t, "disabled", puts[0]["status"])
	_, hasExpire := puts[0]["expire"]
	require.False(t, hasExpire, "冻结不得写入 expire")

	var reloaded accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acct1.ID).Take(&reloaded).Error)
	require.Equal(t, int16(1), reloaded.Status, "冻结不得改变 blade_vpn_account.status")
	require.Equal(t, int16(1), reloaded.Frozen)
	require.Equal(t, "风控核查中", reloaded.FreezeReason)

	// 4. ListAccounts status="frozen" 精确过滤。
	listed, err := srv.ListAccounts(ctx, &v1.ListAccountsRequest{
		Current: 1, Size: 20, Status: "frozen", IncludeSummary: true,
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, listed.GetTotal())
	require.Len(t, listed.GetRecords(), 1)
	require.Equal(t, acct1.ID.Int64(), listed.GetRecords()[0].GetId())
	require.True(t, listed.GetRecords()[0].GetFrozen())
	require.Equal(t, "风控核查中", listed.GetRecords()[0].GetFreezeReason())
	require.NotNil(t, listed.GetStatusCounts())
	require.EqualValues(t, 2, listed.GetStatusCounts().GetAll())

	// 5. 正常解冻：需先清理在途确认中订阅；解冻仅发 status=active 且清 frozen/freeze_reason。
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", subID).Update("status", subscriptionDelivered).Error)
	opUnfreeze, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-unfreeze-check-0001", Action: "state", AccountId: acct1.ID.Int64(), Enabled: new(true),
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opUnfreeze.GetState())
	require.Empty(t, opUnfreeze.GetReason())
	puts = panel.clearPuts()
	require.Len(t, puts, 1)
	require.Equal(t, "active", puts[0]["status"])
	_, hasExpire = puts[0]["expire"]
	require.False(t, hasExpire)

	require.NoError(t, db.WithContext(ctx).Where("id = ?", acct1.ID).Take(&reloaded).Error)
	require.Equal(t, int16(0), reloaded.Frozen)
	require.Empty(t, reloaded.FreezeReason)

	// 6. 已到期 / 超流量 / on_hold 解冻：跳过 PUT active，清空冻结并返回 expired_or_limited。
	past := now.Add(-time.Hour).Unix()
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1001", CreatedAt: acct1.RemoteCreatedAt, Status: "expired",
		UsedTraffic: 100, DataLimit: &limit10G, Expire: &past,
	})
	_, err = srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-check-0002", Action: "state", AccountId: acct1.ID.Int64(), Enabled: new(false), Reason: "再次冻结",
	})
	require.NoError(t, err)
	panel.clearPuts()

	opUnfreezeExpired, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-unfreeze-expired-001", Action: "state", AccountId: acct1.ID.Int64(), Enabled: new(true),
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opUnfreezeExpired.GetState())
	require.Equal(t, "expired_or_limited", opUnfreezeExpired.GetReason())
	require.Empty(t, panel.clearPuts(), "到期账户解冻不得调用 Marzban PUT active")

	require.NoError(t, db.WithContext(ctx).Where("id = ?", acct1.ID).Take(&reloaded).Error)
	require.Equal(t, int16(0), reloaded.Frozen)
	require.Empty(t, reloaded.FreezeReason)

	// 7. on_hold 解冻同样返回 expired_or_limited 并跳过 PUT active。
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1001", CreatedAt: acct1.RemoteCreatedAt, Status: "on_hold",
		UsedTraffic: 0, DataLimit: &limit10G, Expire: &future,
	})
	_, err = srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-check-0003", Action: "state", AccountId: acct1.ID.Int64(), Enabled: new(false), Reason: "on_hold",
	})
	require.NoError(t, err)
	panel.clearPuts()

	opUnfreezeOnHold, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-unfreeze-onhold-001", Action: "state", AccountId: acct1.ID.Int64(), Enabled: new(true),
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opUnfreezeOnHold.GetState())
	require.Equal(t, "expired_or_limited", opUnfreezeOnHold.GetReason())
	require.Empty(t, panel.clearPuts())
}

func TestVPNFreezeInterceptsSubscriptionsPreviewAndWorkers(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, _, panelID := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	limit := int64(10 << 30)

	acct := accountBinding{
		ID: 1101, PanelKey: "sg", Username: "bladevpn_1101", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, Frozen: 1, FreezeReason: "欠费风控",
		CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1101", CreatedAt: acct.RemoteCreatedAt, Status: "disabled",
		UsedTraffic: 2048, DataLimit: &limit, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/bladevpn_1101-v1",
	})

	planID := snowflake.ID(3101)
	verID := snowflake.ID(3201)
	require.NoError(t, db.WithContext(ctx).Create(&catalogPlan{
		ID: planID, Code: "test-plan", Tier: 1, PublishedVersionID: &verID, TenantID: tid, Status: planPublished, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&catalogVersion{
		ID: verID, PlanID: planID, VersionNo: 1, Name: "30D", DurationDays: 30, QuotaBytes: limit,
		PublishedAt: &now, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&panelPlanBinding{
		PanelID: snowflake.ID(panelID), TenantID: tid, PlanID: planID, Status: bindingEnabled,
		CreateTime: now, UpdateTime: now,
	}).Error)

	// 1. GrantSubscription 被冻结拦截为 48601。
	_, err := srv.GrantSubscription(ctx, &v1.GrantSubscriptionRequest{
		RequestId: "grant-frozen-req-0001", OwnerUserId: 22, VersionId: verID.Int64(), PanelId: panelID,
	})
	assertBizCode(t, err, xerr.VPNAccountFrozen)

	// 2. PreviewPurchaseBatch 返回 account_frozen。
	fb := &fulfillmentBackend{
		vpn:    srv,
		buyers: lifecycleBuyerStub{tenantID: tid},
	}
	preview, err := fb.PreviewPurchaseBatch(ctx, &fv1.PreviewPurchaseBatchRequest{
		BuyerId: "22",
		Items:   []*fv1.PreviewPurchaseBatchItem{{VersionId: fmt.Sprintf("%d", verID), Quantity: 1}},
	})
	require.NoError(t, err)
	require.Len(t, preview.GetResults(), 1)
	require.False(t, preview.GetResults()[0].GetEligible())
	require.Equal(t, "account_frozen", preview.GetResults()[0].GetReason())

	// 3. 插入一条已交付订阅：GetMySubscriptionLink 报 48601，ListMySubscriptions 投影 disabled + FreezeReason。
	deliveredSub := subscription{
		ID: 4101, Source: subscriptionOperator, RequestID: "sub-4101", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		PlanID: planID, VersionID: verID, PlanName: "Test Plan", DurationDays: 30, QuotaBytes: limit,
		StartsAt: now.Add(-time.Hour).Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&deliveredSub).Error)

	_, err = srv.GetMySubscriptionLink(ctx, &v1.SubscriptionIDRequest{Id: deliveredSub.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountFrozen)

	mySubs, err := srv.ListMySubscriptions(ctx, &v1.ListMySubscriptionsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Len(t, mySubs.GetRecords(), 1)
	require.Equal(t, "disabled", mySubs.GetRecords()[0].GetState())
	require.Equal(t, "欠费风控", mySubs.GetRecords()[0].GetFreezeReason())
	require.NotNil(t, mySubs.GetSummary().GetCurrentPeriod())
	require.Equal(t, "disabled", mySubs.GetSummary().GetCurrentPeriod().GetState())
	require.Equal(t, "欠费风控", mySubs.GetSummary().GetCurrentPeriod().GetFreezeReason())

	// 4. 四条 Worker 路径全部拦截且不调用 Marzban PUT。
	opPanel, opWriter, err := srv.operationPanel(ctx, "sg")
	require.NoError(t, err)
	// 4a. dispatchSubscriptionToAccount
	queuedSub := subscription{
		ID: 4102, Source: subscriptionOperator, RequestID: "sub-4102", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		PlanID: planID, VersionID: verID, DurationDays: 30, QuotaBytes: limit, Status: subscriptionQueued,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&queuedSub).Error)
	srv.dispatchSubscriptionToAccount(ctx, queuedSub, opPanel, opWriter)
	var savedQueued subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", queuedSub.ID).Take(&savedQueued).Error)
	require.Equal(t, subscriptionRejected, savedQueued.Status)
	require.Equal(t, "account_frozen", savedQueued.FailureCode)

	// 4b. processDirectRenewal (含 RenewalConversion=true 也必须直接终态拒绝，不得回退 queued)
	renewSub := subscription{
		ID: 4103, Source: subscriptionCommerce, RequestID: "sub-4103", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		PlanID: planID, VersionID: verID, DurationDays: 30, QuotaBytes: limit, StartsAt: future, ExpiresAt: future + 30*86400,
		RenewalSubscriptionID: &deliveredSub.ID, RenewalConversion: true, Status: subscriptionQueued,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&renewSub).Error)
	srv.processDirectRenewal(ctx, renewSub, panelID, opPanel, opWriter)
	var savedRenew subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", renewSub.ID).Take(&savedRenew).Error)
	require.Equal(t, subscriptionRejected, savedRenew.Status)
	require.Equal(t, "account_frozen", savedRenew.FailureCode)

	// 4c. dispatchUpgradeSubscription
	upgradeSub := subscription{
		ID: 4104, Source: subscriptionCommerce, RequestID: "sub-4104", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		PlanID: planID, VersionID: verID, DurationDays: 30, QuotaBytes: limit * 2, StartsAt: now.Unix(), ExpiresAt: future,
		SourceSubscriptionID: &deliveredSub.ID, ChangeType: "upgrade", Status: subscriptionQueued,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&upgradeSub).Error)
	srv.dispatchUpgradeSubscription(ctx, upgradeSub, opPanel, opWriter)
	var savedUpgrade subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", upgradeSub.ID).Take(&savedUpgrade).Error)
	require.Equal(t, subscriptionRejected, savedUpgrade.Status)
	require.Equal(t, "account_frozen", savedUpgrade.FailureCode)

	// 4d. processClaimedTrafficPeriod
	nextAttempt := now
	trafficSub := subscription{
		ID: 4105, Source: subscriptionCommerce, RequestID: "sub-4105", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		PlanID: planID, VersionID: verID, DurationDays: 30, QuotaBytes: limit, StartsAt: now.Add(-time.Minute).Unix(), ExpiresAt: future,
		RenewalSubscriptionID: &deliveredSub.ID, Status: subscriptionDelivered, TrafficState: trafficPending,
		TrafficNextAttempt: &nextAttempt, LeaseToken: 777, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&trafficSub).Error)
	require.NoError(t, srv.processClaimedTrafficPeriod(ctx, trafficSub.ID, trafficSub.LeaseToken, now))
	var savedTraffic subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", trafficSub.ID).Take(&savedTraffic).Error)
	require.Equal(t, trafficElapsed, savedTraffic.TrafficState)
	require.Equal(t, "account_frozen", savedTraffic.FailureCode)
	require.Nil(t, savedTraffic.TrafficNextAttempt)
	require.Zero(t, savedTraffic.LeaseToken)
	require.Empty(t, panel.clearPuts(), "所有 Worker 冻结拦截都不得触发 Marzban PUT")
}

func TestVPNRevokeAccountSubscriptionAndSelfLinkRateLimit(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, st, panelID := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	limit := int64(10 << 30)

	acct := accountBinding{
		ID: 1201, PanelKey: "sg", Username: "bladevpn_1201", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	sub := subscription{
		ID: 4201, Source: subscriptionOperator, RequestID: "sub-4201", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		VersionID: 1, DurationDays: 30, QuotaBytes: limit, StartsAt: now.Add(-time.Hour).Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&sub).Error)
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1201", CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &limit, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/bladevpn_1201-v0",
	})

	logs := captureVPNLogs(t)
	st.manualWrite.Store(false)

	// 1. 管理员吊销订阅不受 manual_write_enabled 限制，且刷新缓存。
	oldLink, err := srv.cachedSubscriptionLink(ctx, tid, acct, sub.ID)
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/bladevpn_1201-v0", oldLink)

	view, err := srv.RevokeAccountSubscription(ctx, &v1.RevokeAccountSubscriptionRequest{AccountId: acct.ID.Int64()})
	require.NoError(t, err)
	require.Equal(t, acct.ID.Int64(), view.GetId())
	require.Equal(t, panelID, view.GetPanelId())
	require.EqualValues(t, 1, panel.revokeHits.Load())

	newCachedLink, err := srv.cachedSubscriptionLink(ctx, tid, acct, sub.ID)
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/bladevpn_1201-v1", newCachedLink)

	// 2. 自助重置开关关闭时拒绝。
	st.allowLink.Store(false)
	_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
	assertBizCode(t, err, xerr.VPNSubscriptionLinkDisabled)
	st.allowLink.Store(true)

	// 3. 冻结态拒绝为 48601 且不消耗限流配额。
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&accountBinding{}).Where("id = ?", acct.ID).Update("frozen", 1).Error)
	_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
	assertBizCode(t, err, xerr.VPNAccountFrozen)
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&accountBinding{}).Where("id = ?", acct.ID).Update("frozen", 0).Error)

	// 4. 自助重置连续 3 次成功，第 4 次触发 48603 限流。
	for i := 2; i <= 4; i++ {
		linkResp, err := srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("https://panel.example.invalid/sub/bladevpn_1201-v%d", i), linkResp.GetUrl())
	}
	_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
	assertBizCode(t, err, xerr.VPNLinkRevokeRateLimited)

	// 5. 日志绝不能出现明文 subscription_url。
	require.NotContains(t, logs.Raw(), "https://panel.example.invalid/sub/")
}

func TestVPNDeleteAccountGuardsGhostCleanupAndPanelUnblock(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, _, panelID := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)
	adminCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 1)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	past := now.Add(-48 * time.Hour).Unix()
	limit := int64(10 << 30)

	// Helper to insert a base deletable account with only an expired subscription.
	insertAcct := func(id int64, uname, remoteCreatedAt string) accountBinding {
		acct := accountBinding{
			ID: snowflake.ID(id), PanelKey: "sg", Username: uname, RemoteCreatedAt: remoteCreatedAt,
			OwnerUserID: snowflake.ID(id), OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
		}
		require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
		return acct
	}

	// 1. 测试 4 项阻断前置校验返回 48602。
	acctBlocked := insertAcct(1301, "bladevpn_1301", "2026-12-01T00:00:00Z")
	panel.setUser(&mockMarzbanUser{Username: "bladevpn_1301", CreatedAt: acctBlocked.RemoteCreatedAt, Status: "active"})

	// Guard 1: 有效未到期订阅在 force=false 时要求强确认 (48604)
	subActive := subscription{
		ID: 5301, Source: subscriptionOperator, RequestID: "sub-5301", OwnerUserID: acctBlocked.OwnerUserID, OwnerDeptID: 12,
		VPNAccountID: &acctBlocked.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit, DurationDays: 30, StartsAt: past, ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&subActive).Error)
	_, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctBlocked.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteConfirmationRequired)

	// Guard 2: 排队中订阅任务
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", subActive.ID).
		Updates(map[string]any{"expires_at": past, "service_expires_at": past}).Error)
	subQueued := subscription{
		ID: 5302, Source: subscriptionOperator, RequestID: "sub-5302", OwnerUserID: acctBlocked.OwnerUserID, OwnerDeptID: 12,
		VPNAccountID: &acctBlocked.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit, DurationDays: 30, Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&subQueued).Error)
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctBlocked.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteBlocked)

	// Guard 4: 未完成商城订单 (source=commerce, status=queued)
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", subQueued.ID).Update("source", subscriptionCommerce).Error)
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctBlocked.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteBlocked)

	// Guard 3: 在途管理操作
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", subQueued.ID).Update("status", subscriptionRejected).Error)

	// Guard 2 & 4 补测：subscriptionConfirming (4) 同样阻断删除（包含商城订单与普通订阅）。
	subConfirming := subscription{
		ID: 5304, Source: subscriptionCommerce, RequestID: "sub-5304", OwnerUserID: acctBlocked.OwnerUserID, OwnerDeptID: 12,
		VPNAccountID: &acctBlocked.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit, DurationDays: 30, Status: subscriptionConfirming, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&subConfirming).Error)
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctBlocked.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteBlocked)

	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", subConfirming.ID).Update("source", subscriptionOperator).Error)
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctBlocked.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteBlocked)

	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", subConfirming.ID).Update("status", subscriptionRejected).Error)
	opInFlight := accountOperation{
		ID: 5303, RequestID: "op-5303", Action: "quota", AccountID: acctBlocked.ID, PanelKey: "sg",
		Username: acctBlocked.Username, OwnerUserID: acctBlocked.OwnerUserID, OwnerDeptID: 12,
		Status: operationUnverified, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&opInFlight).Error)
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctBlocked.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteBlocked)
	require.Zero(t, panel.deleteHits.Load())

	// 清理在途操作后正常删除，并顺带验证过期订阅占位释放与 DeletePanel 解锁。
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&accountOperation{}).Where("id = ?", opInFlight.ID).Update("status", operationConfigured).Error)

	delResp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctBlocked.ID.Int64()})
	require.NoError(t, err)
	require.True(t, delResp.GetDeleted())
	require.Equal(t, "deleted", delResp.GetRemoteStatus())
	require.False(t, delResp.GetGhostCleaned())
	require.EqualValues(t, 1, panel.deleteHits.Load())

	var deletedRow accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acctBlocked.ID).Take(&deletedRow).Error)
	require.Equal(t, int16(1), deletedRow.IsDeleted)
	var releasedSub subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", subActive.ID).Take(&releasedSub).Error)
	require.Equal(t, subscriptionSlotFree, releasedSub.HoldsSlot)

	// 2. 404 幽灵记录幂等清理。
	acct404 := insertAcct(1302, "bladevpn_404", "2026-12-01T00:00:00Z")
	resp404, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct404.ID.Int64()})
	require.NoError(t, err)
	require.True(t, resp404.GetDeleted())
	require.Equal(t, "not_found", resp404.GetRemoteStatus())
	require.True(t, resp404.GetGhostCleaned())

	// 3. 远端 created_at 不一致：不发送 DELETE，记结构化警告，清理本地幽灵绑定。
	logs := captureVPNLogs(t)
	acctMismatch := insertAcct(1303, "bladevpn_mismatch", "2026-12-01T00:00:00Z")
	panel.setUser(&mockMarzbanUser{Username: "bladevpn_mismatch", CreatedAt: "2026-12-09T12:00:00Z", Status: "active"})
	beforeDeleteHits := panel.deleteHits.Load()

	respMismatch, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctMismatch.ID.Int64()})
	require.NoError(t, err)
	require.True(t, respMismatch.GetDeleted())
	require.Equal(t, "identity_mismatch_skipped", respMismatch.GetRemoteStatus())
	require.True(t, respMismatch.GetGhostCleaned())
	require.Equal(t, beforeDeleteHits, panel.deleteHits.Load(), "created_at 不一致时严禁向 Marzban 发送 DELETE")
	require.Contains(t, logs.Raw(), "vpn.account.delete_identity_mismatch_skipped")

	// 4. 全部绑定账户均已逻辑删除后，DeletePanel 不再被引用阻断。
	panelView, err := srv.GetPanel(adminCtx, &v1.PanelIDRequest{Id: panelID})
	require.NoError(t, err)
	_, err = srv.DeletePanel(adminCtx, &v1.PanelRevisionRequest{Id: panelID, Revision: panelView.GetRevision()})
	require.NoError(t, err)
}

func TestVPNExpiredOrLimitedUnfreezeThenRegrantReactivatesRemote(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, _, panelID := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	past := now.Add(-2 * time.Hour).Unix()
	future := now.Add(30 * 24 * time.Hour).Unix()
	oldLimit := int64(5 << 30)
	newLimit := int64(20 << 30)

	acct := accountBinding{
		ID: 1401, PanelKey: "sg", Username: "bladevpn_1401", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	// 账户过期前先被冻结（远端状态为 disabled，且 expire 已在过去且有已用流量）。
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1401", CreatedAt: acct.RemoteCreatedAt, Status: "disabled",
		UsedTraffic: 2048, LifetimeUsedTraffic: 2048, DataLimit: &oldLimit, Expire: &past,
	})
	opFreeze, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-exp-freeze-0001", Action: "state", AccountId: acct.ID.Int64(),
		Enabled: new(false), Reason: "到期前冻结",
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opFreeze.GetState())
	panel.clearPuts()

	// 解冻过期账户：跳过 PUT active，本地解冻，远端保持 disabled。
	opUnfreeze, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-exp-unfreeze-001", Action: "state", AccountId: acct.ID.Int64(), Enabled: new(true),
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opUnfreeze.GetState())
	require.Equal(t, "expired_or_limited", opUnfreeze.GetReason())
	require.Empty(t, panel.clearPuts())

	// 1. 复购/代发（dispatchSubscriptionToAccount）应放行并写入新配额/到期时间且携带 status="active" 重新激活远端。
	opPanel, opWriter, err := srv.operationPanel(ctx, "sg")
	require.NoError(t, err)
	regrant := subscription{
		ID: 6401, Source: subscriptionOperator, RequestID: "sub-6401", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		DurationDays: 30, QuotaBytes: newLimit, StartsAt: now.Unix(), ExpiresAt: future,
		Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&regrant).Error)
	srv.dispatchSubscriptionToAccount(ctx, regrant, opPanel, opWriter)

	var savedRegrant subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", regrant.ID).Take(&savedRegrant).Error)
	require.Equal(t, subscriptionDelivered, savedRegrant.Status)
	puts := panel.clearPuts()
	require.Len(t, puts, 1)
	require.Equal(t, "active", puts[0]["status"])
	remoteSnap, err := opPanel.Account(ctx, acct.Username)
	require.NoError(t, err)
	require.Equal(t, "active", remoteSnap.Status)

	// 2. !fresh 重试路径（snapOpt == nil）：若远端仍处于 disabled，applySubscriptionToAccount 也应先回读并原子激活为 active。
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_1401", CreatedAt: acct.RemoteCreatedAt, Status: "disabled",
		UsedTraffic: 0, LifetimeUsedTraffic: 2048, DataLimit: &oldLimit, Expire: &past,
	})
	retrySub := subscription{
		ID: 6402, Source: subscriptionCommerce, RequestID: "sub-6402", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		DurationDays: 30, QuotaBytes: newLimit, StartsAt: now.Unix(), ExpiresAt: future + 86400,
		Status: subscriptionUncertain, HoldsSlot: subscriptionSlotHeld, ResetState: resetDone,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&retrySub).Error)
	srv.applySubscriptionToAccount(ctx, retrySub, opPanel, opWriter, false, nil)

	var savedRetry subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", retrySub.ID).Take(&savedRetry).Error)
	require.Equal(t, subscriptionDelivered, savedRetry.Status)
	puts = panel.clearPuts()
	require.Len(t, puts, 1)
	require.Equal(t, "active", puts[0]["status"])
}

func TestVPNConcurrentFreezeWithInFlightRenewalGrantAndUpgrade(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, _, panelID := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	extended := future + 30*86400
	limit := int64(10 << 30)
	upLimit := int64(20 << 30)

	acct := accountBinding{
		ID: 1501, PanelKey: "sg", Username: "bladevpn_1501", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, Frozen: 1, FreezeReason: "并发冻结",
		CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	opPanel, opWriter, err := srv.operationPanel(ctx, "sg")
	require.NoError(t, err)

	// 1. 直接续期：远端已写入新过期时间，随后被并发冻结置 disabled，!fresh 重试必须提交 Delivered 并更新 root.service_expires_at。
	root := subscription{
		ID: 7501, Source: subscriptionCommerce, RequestID: "sub-7501", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		ProductID: 1, PlanID: 1, VersionID: 1, DurationDays: 30, QuotaBytes: limit,
		StartsAt: now.Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&root).Error)
	renewApplied := subscription{
		ID: 7502, Source: subscriptionCommerce, RequestID: "sub-7502", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		ProductID: 1, PlanID: 1, VersionID: 1, DurationDays: 30, QuotaBytes: limit,
		StartsAt: future, ExpiresAt: extended, RenewalSubscriptionID: &root.ID,
		Status: subscriptionUncertain, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&renewApplied).Error)

	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "disabled",
		UsedTraffic: 100, DataLimit: &limit, Expire: &extended, ResetStrategy: "no_reset",
	})
	srv.processDirectRenewal(ctx, renewApplied, panelID, opPanel, opWriter)

	var savedRenew subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", renewApplied.ID).Take(&savedRenew).Error)
	require.Equal(t, subscriptionDelivered, savedRenew.Status)
	var savedRoot subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", root.ID).Take(&savedRoot).Error)
	require.Equal(t, extended, savedRoot.ServiceExpiresAt)

	// 1b. 若 !fresh 回读确认远端并未延期，仍应拒绝为 account_frozen。
	renewNotApplied := subscription{
		ID: 7503, Source: subscriptionCommerce, RequestID: "sub-7503", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		ProductID: 1, PlanID: 1, VersionID: 1, DurationDays: 30, QuotaBytes: limit,
		StartsAt: future, ExpiresAt: extended + 86400, RenewalSubscriptionID: &root.ID,
		Status: subscriptionUncertain, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&renewNotApplied).Error)
	srv.processDirectRenewal(ctx, renewNotApplied, panelID, opPanel, opWriter)
	var savedRenewNotApplied subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", renewNotApplied.ID).Take(&savedRenewNotApplied).Error)
	require.Equal(t, subscriptionRejected, savedRenewNotApplied.Status)
	require.Equal(t, "account_frozen", savedRenewNotApplied.FailureCode)

	// 2. applySubscriptionToAccount (!fresh)：远端已完成配额、到期与重置且并发冻结置 disabled -> 应如实提交 Delivered。
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "disabled",
		UsedTraffic: 0, LifetimeUsedTraffic: 500, DataLimit: &upLimit, Expire: &extended, ResetStrategy: "no_reset",
	})
	applyMatched := subscription{
		ID: 7504, Source: subscriptionOperator, RequestID: "sub-7504", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		VersionID: 2, DurationDays: 30, QuotaBytes: upLimit, StartsAt: now.Unix(), ExpiresAt: extended,
		Status: subscriptionUncertain, ResetState: resetPending, ResetPreOffset: 100,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&applyMatched).Error)
	srv.applySubscriptionToAccount(ctx, applyMatched, opPanel, opWriter, false, nil)
	var savedApplyMatched subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", applyMatched.ID).Take(&savedApplyMatched).Error)
	require.Equal(t, subscriptionDelivered, savedApplyMatched.Status)
	require.Equal(t, resetDone, savedApplyMatched.ResetState)

	// 2b. applySubscriptionToAccount (!fresh) 未生效 -> 拒单 account_frozen。
	applyUnmatched := subscription{
		ID: 7505, Source: subscriptionOperator, RequestID: "sub-7505", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		VersionID: 2, DurationDays: 30, QuotaBytes: upLimit * 2, StartsAt: now.Unix(), ExpiresAt: extended,
		Status: subscriptionUncertain, ResetState: resetDone,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&applyUnmatched).Error)
	srv.applySubscriptionToAccount(ctx, applyUnmatched, opPanel, opWriter, false, nil)
	var savedApplyUnmatched subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", applyUnmatched.ID).Take(&savedApplyUnmatched).Error)
	require.Equal(t, subscriptionRejected, savedApplyUnmatched.Status)
	require.Equal(t, "account_frozen", savedApplyUnmatched.FailureCode)

	// 3. applyUpgradeSubscription (!fresh)：远端已生效且并发冻结置 disabled -> 释放旧槽位并提交新升档 Delivered。
	upgradeMatched := subscription{
		ID: 7506, Source: subscriptionCommerce, RequestID: "sub-7506", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		PlanID: 2, VersionID: 2, DurationDays: 30, QuotaBytes: upLimit, StartsAt: now.Unix(), ExpiresAt: extended,
		SourceSubscriptionID: &root.ID, ChangeType: "upgrade",
		Status: subscriptionUncertain, ResetState: resetDone,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&upgradeMatched).Error)
	srv.applyUpgradeSubscription(ctx, upgradeMatched, opPanel, opWriter, false, nil)

	var savedUpgrade, reloadedRoot subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", upgradeMatched.ID).Take(&savedUpgrade).Error)
	require.Equal(t, subscriptionDelivered, savedUpgrade.Status)
	require.Equal(t, subscriptionSlotHeld, savedUpgrade.HoldsSlot)
	require.NoError(t, db.WithContext(ctx).Where("id = ?", root.ID).Take(&reloadedRoot).Error)
	require.Equal(t, subscriptionSlotFree, reloadedRoot.HoldsSlot)
	require.NotNil(t, reloadedRoot.SupersededByID)
	require.Equal(t, upgradeMatched.ID, *reloadedRoot.SupersededByID)

	// 验证账户保持 frozen = 1。
	var reloadedAcct accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acct.ID).Take(&reloadedAcct).Error)
	require.Equal(t, int16(1), reloadedAcct.Frozen)
	require.Empty(t, panel.clearPuts())
}

func TestVPNRevokeErrorMappingAndSelfLinkRefund(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, _, _ := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	limit := int64(10 << 30)

	acct := accountBinding{
		ID: 1601, PanelKey: "sg", Username: "bladevpn_1601", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	sub := subscription{
		ID: 6601, Source: subscriptionOperator, RequestID: "sub-6601", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: 1, PanelKey: "sg",
		VersionID: 1, DurationDays: 30, QuotaBytes: limit, StartsAt: now.Add(-time.Hour).Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&sub).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 0, DataLimit: &limit, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/bladevpn_1601-v0",
	})

	// 1. 面板 503 时 RevokeAccountSubscription 映射为 codes.Unavailable（而非 FailedPrecondition）。
	panel.failRevokeStatus.Store(http.StatusServiceUnavailable)
	_, err := srv.RevokeAccountSubscription(ctx, &v1.RevokeAccountSubscriptionRequest{AccountId: acct.ID.Int64()})
	require.Equal(t, codes.Unavailable, status.Code(err))

	// 2. Redis 模式：面板 503 失败退还限流额度，连续 3 次失败后仍可成功 3 次，第 4 次才触发 48603。
	for range 3 {
		_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
		require.Equal(t, codes.Unavailable, status.Code(err))
	}
	panel.failRevokeStatus.Store(0)
	for i := 1; i <= 3; i++ {
		resp, err := srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("https://panel.example.invalid/sub/bladevpn_1601-v%d", i), resp.GetUrl())
	}
	_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
	assertBizCode(t, err, xerr.VPNLinkRevokeRateLimited)

	// 3. 内存兜底模式（NewServer(..., nil) 无 Redis）：同样支持面板 503 退还及 24h 3 次限流。
	srvMem := NewServer(lifecycleAccessStub{}, nil, db, nil)
	srvMem.panels = srv.panels
	srvMem.EnableAccountManagement(nil, "")
	srvMem.EnableSubscriptions()
	srvMem.SetRuntimeSettings(srv.settings)

	panel.failRevokeStatus.Store(http.StatusServiceUnavailable)
	for range 4 {
		_, err = srvMem.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
		require.Equal(t, codes.Unavailable, status.Code(err))
	}
	panel.failRevokeStatus.Store(0)
	for i := 4; i <= 6; i++ {
		resp, err := srvMem.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("https://panel.example.invalid/sub/bladevpn_1601-v%d", i), resp.GetUrl())
	}
	_, err = srvMem.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
	assertBizCode(t, err, xerr.VPNLinkRevokeRateLimited)
}

type nonOutcomeLifecyclePanel struct {
	Panel
	deleteErr error
}

func (p nonOutcomeLifecyclePanel) RevokeSubscription(context.Context, string, string) (marzban.AccountSnapshot, error) {
	return marzban.AccountSnapshot{}, nil
}

func (p nonOutcomeLifecyclePanel) DeleteAccount(context.Context, string, string) error {
	return p.deleteErr
}

func TestVPNFreezeOnHoldRollbackAndDataScopeBoundaries(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, _, _ := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)
	restrictedCtx := database.WithDataScope(ctx, database.DataScope{
		Type: database.DataScopeUnion, UserID: 22, DeptColumn: "owner_dept_id", UserColumn: "owner_user_id",
	})

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	limit := int64(10 << 30)

	// 1. on_hold 账户冻结：跳过 PUT disabled，op.GetState() == "configured" 且 frozen=1。
	acctOnHold := accountBinding{
		ID: 1701, PanelKey: "sg", Username: "bladevpn_1701", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acctOnHold).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acctOnHold.Username, CreatedAt: acctOnHold.RemoteCreatedAt, Status: "on_hold",
		UsedTraffic: 0, DataLimit: &limit, Expire: &future,
	})
	panel.clearPuts()

	opOnHold, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-onhold-001", Action: "state", AccountId: acctOnHold.ID.Int64(),
		Enabled: new(false), Reason: "on_hold冻结",
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opOnHold.GetState())
	require.Empty(t, panel.clearPuts(), "on_hold 冻结不得发送 PUT disabled")

	var savedOnHold accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acctOnHold.ID).Take(&savedOnHold).Error)
	require.Equal(t, int16(1), savedOnHold.Frozen)
	require.Equal(t, "on_hold冻结", savedOnHold.FreezeReason)

	// 2. 被拒冻结（created_at 不一致 -> rejected/unsafe）在受限 DataScope ctx 下也必须同事务回滚本地 frozen 与 freeze_reason。
	acctReject := accountBinding{
		ID: 1702, PanelKey: "sg", Username: "bladevpn_1702", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acctReject).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acctReject.Username, CreatedAt: "2026-12-09T00:00:00Z", Status: "active",
		UsedTraffic: 0, DataLimit: &limit, Expire: &future,
	})

	opRejected, err := srv.SubmitAccountChange(restrictedCtx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-reject-001", Action: "state", AccountId: acctReject.ID.Int64(),
		Enabled: new(false), Reason: "将被回滚",
	})
	require.NoError(t, err)
	require.Equal(t, "rejected", opRejected.GetState())
	require.Equal(t, "unsafe", opRejected.GetReason())

	var savedReject accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acctReject.ID).Take(&savedReject).Error)
	require.Equal(t, int16(0), savedReject.Frozen)
	require.Empty(t, savedReject.FreezeReason)

	// 2b. 若账户原本已冻结且带有历史原因，重复冻结被面板拒绝（如远端 404 -> rejected）应恢复原 frozen=1 与原 freeze_reason。
	acctPrevFrozen := accountBinding{
		ID: 1703, PanelKey: "sg", Username: "bladevpn_1703", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, Frozen: 1, FreezeReason: "历史冻结原因",
		CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acctPrevFrozen).Error)

	opPrevRejected, err := srv.SubmitAccountChange(restrictedCtx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-reject-002", Action: "state", AccountId: acctPrevFrozen.ID.Int64(),
		Enabled: new(false), Reason: "新冻结原因",
	})
	require.NoError(t, err)
	require.Equal(t, "rejected", opPrevRejected.GetState())
	require.Equal(t, "rejected", opPrevRejected.GetReason())

	var savedPrevFrozen accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acctPrevFrozen.ID).Take(&savedPrevFrozen).Error)
	require.Equal(t, int16(1), savedPrevFrozen.Frozen)
	require.Equal(t, "历史冻结原因", savedPrevFrozen.FreezeReason)

	// 重试从数据库恢复预冻结状态，面板拒绝时仍应恢复第一次请求前的冻结原因。
	require.NoError(t, db.WithContext(ctx).Model(&acctPrevFrozen).Update("freeze_reason", "请求期间的冻结原因").Error)
	require.NoError(t, db.WithContext(ctx).Create(&accountOperation{
		ID: 1705, RequestID: "op-freeze-reload-001", Action: "state", AccountID: acctPrevFrozen.ID,
		PanelKey: acctPrevFrozen.PanelKey, Username: acctPrevFrozen.Username, RemoteCreatedAt: acctPrevFrozen.RemoteCreatedAt,
		OwnerUserID: acctPrevFrozen.OwnerUserID, OwnerDeptID: acctPrevFrozen.OwnerDeptID, TenantID: tid,
		DesiredEnabled: new(false), Status: operationQueued, CreateUser: 22, UpdateUser: 22, CreateTime: now, UpdateTime: now,
		PrevFrozen: new(int16(1)), PrevFreezeReason: "历史冻结原因",
	}).Error)
	resumed, err := srv.SubmitAccountChange(restrictedCtx, &v1.AccountChangeRequest{
		RequestId: "op-freeze-reload-001", Action: "state", AccountId: acctPrevFrozen.ID.Int64(), Enabled: new(false),
	})
	require.NoError(t, err)
	require.Equal(t, "rejected", resumed.GetState())
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acctPrevFrozen.ID).Take(&savedPrevFrozen).Error)
	require.Equal(t, int16(1), savedPrevFrozen.Frozen)
	require.Equal(t, "历史冻结原因", savedPrevFrozen.FreezeReason)

	// 3. 非 accountDeleteOutcomeWriter 回退分支：ErrUnsafeChange 不得视为幽灵清理，仅 ErrRemoteIdentityMismatch 允许幽灵清理。
	fallbackDB := openSQLiteCollateCompatDB(t, "vpn_delete_fallback.db")
	require.NoError(t, fallbackDB.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, fallbackDB)
	acctFallback := accountBinding{
		ID: 1704, PanelKey: panelKey, Username: "bladevpn_1704", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, fallbackDB.WithContext(ctx).Create(&acctFallback).Error)

	unsafeStub := nonOutcomeLifecyclePanel{deleteErr: marzban.ErrUnsafeChange}
	srvUnsafe := NewServer(lifecycleAccessStub{}, unsafeStub, fallbackDB, nil)
	srvUnsafe.EnableAccountManagement(stubWorkerWriter{}, "vless")
	_, err = srvUnsafe.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctFallback.ID.Int64()})
	require.Equal(t, codes.Unavailable, status.Code(err))
	var stillThere accountBinding
	require.NoError(t, fallbackDB.WithContext(ctx).Where("id = ?", acctFallback.ID).Take(&stillThere).Error)
	require.Equal(t, int16(0), stillThere.IsDeleted)

	mismatchStub := nonOutcomeLifecyclePanel{deleteErr: marzban.ErrRemoteIdentityMismatch}
	srvMismatch := NewServer(lifecycleAccessStub{}, mismatchStub, fallbackDB, nil)
	srvMismatch.EnableAccountManagement(stubWorkerWriter{}, "vless")
	mismatchResp, err := srvMismatch.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acctFallback.ID.Int64()})
	require.NoError(t, err)
	require.True(t, mismatchResp.GetDeleted())
	require.True(t, mismatchResp.GetGhostCleaned())
	require.Equal(t, "identity_mismatch_skipped", mismatchResp.GetRemoteStatus())
}

func TestVPNDeleteAccount_ExpiredHistoricalRenewalPreserved(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, _, panelID := newLifecycleTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	pastStart := now.Add(-60 * 24 * time.Hour).Unix()
	pastMid := now.Add(-30 * 24 * time.Hour).Unix()
	pastEnd := now.Add(-24 * time.Hour).Unix()
	pastAttempt := now.Add(-2 * time.Hour)
	limit := int64(10 << 30)

	acct := accountBinding{
		ID: 1801, PanelKey: "sg", Username: "staratlas-1801", RemoteCreatedAt: "2026-10-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "expired",
		UsedTraffic: 100, DataLimit: &limit, Expire: &pastEnd,
	})

	rootID := snowflake.ID(6801)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-exp-root-6801", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit, DurationDays: 30, StartsAt: pastStart, ExpiresAt: pastMid, ServiceExpiresAt: pastEnd,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	histRenewalID := snowflake.ID(6802)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: histRenewalID, Source: subscriptionCommerce, RequestID: "sub-exp-ren-6802", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit, DurationDays: 30, StartsAt: pastMid, ExpiresAt: pastEnd, RenewalSubscriptionID: &rootID,
		TrafficState: trafficApplied, TrafficNextAttempt: &pastAttempt, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	resp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64(), Force: false})
	require.NoError(t, err)
	require.True(t, resp.GetDeleted())
	require.Equal(t, "deleted", resp.GetRemoteStatus())
	require.EqualValues(t, 0, resp.GetTerminatedSubscriptions())

	var gotRenewal subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", histRenewalID).Take(&gotRenewal).Error)
	require.Equal(t, cancelNone, gotRenewal.CancelState)
	require.Equal(t, "", gotRenewal.CancelReason)
	require.Nil(t, gotRenewal.TrafficNextAttempt)
}

func TestVPNDueUnclaimedRenewalBlocksUpdateResetAndDelete(t *testing.T) {
	panel := newLifecycleMockPanel(t)
	srv, db, st, panelID := newLifecycleTestServer(t, panel, nil)
	st.manualWrite.Store(true)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	past := now.Add(-10 * 24 * time.Hour).Unix()
	dueSwitch := now.Add(-5 * time.Minute).Unix()
	future := now.Add(30 * 24 * time.Hour).Unix()
	newFuture := now.Add(45 * 24 * time.Hour).Unix()
	limit := int64(10 << 30)
	newLimit := int64(20 << 30)

	acct := accountBinding{
		ID: 1901, PanelKey: "sg", Username: "staratlas-1901", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &limit, Expire: &future,
	})

	rootID := snowflake.ID(6901)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-due-root-6901", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit, DurationDays: 30, StartsAt: past, ExpiresAt: dueSwitch, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	dueAttempt := time.Unix(dueSwitch, 0).UTC()
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6902, Source: subscriptionCommerce, RequestID: "sub-due-ren-6902", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: limit, DurationDays: 30, StartsAt: dueSwitch, ExpiresAt: future, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, TrafficNextAttempt: &dueAttempt, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	detail, err := srv.GetAccount(ctx, &v1.AccountIDRequest{Id: acct.ID.Int64()})
	require.NoError(t, err)
	require.True(t, detail.GetLifecycle().GetHasInFlightBlock())
	require.Equal(t, "subscription_pending", detail.GetLifecycle().GetInFlightBlockCode())

	_, err = srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-due-ren-upd-0001", Action: "update", AccountId: acct.ID.Int64(),
		QuotaBytes: &newLimit, ExpiresAt: &newFuture,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	_, err = srv.ResetAccountUsage(ctx, &v1.ResetAccountUsageRequest{AccountId: acct.ID.Int64()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64(), Force: true})
	assertBizCode(t, err, xerr.VPNAccountDeleteBlocked)
	require.Empty(t, panel.clearPuts())
	require.Zero(t, panel.deleteHits.Load())
}

func TestVPNImmediateAccountMutationBlocksConcurrentUnfreeze(t *testing.T) {
	for _, action := range []string{"delete", "reset"} {
		t.Run(action, func(t *testing.T) {
			panel := newLifecycleMockPanel(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			panel.mu.Lock()
			panel.beforeMutation = func(r *http.Request) {
				close(entered)
				select {
				case <-release:
				case <-r.Context().Done():
				}
			}
			panel.mu.Unlock()
			srv, db, st, panelID := newLifecycleTestServer(t, panel, nil)
			st.manualWrite.Store(true)
			ctx := testAuthCtx(t.Context(), "shop", 22)
			now := time.Now().UTC()
			acct := accountBinding{
				ID: 1931, PanelKey: "sg", Username: "staratlas-1931", RemoteCreatedAt: "2026-12-01T00:00:00Z",
				OwnerUserID: 22, OwnerDeptID: 12, TenantID: "shop", Status: 1, Frozen: 1,
				CreateTime: now, UpdateTime: now,
			}
			require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
			limit, expiry := int64(10<<30), now.Add(time.Hour).Unix()
			panel.setUser(&mockMarzbanUser{
				Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "disabled",
				UsedTraffic: 100, DataLimit: &limit, Expire: &expiry,
			})
			if action == "reset" {
				root := subscription{
					ID: 6931, Source: subscriptionCommerce, RequestID: "sub-reset-root-6931", OwnerUserID: acct.OwnerUserID,
					VPNAccountID: &acct.ID, PanelKey: acct.PanelKey, PanelID: snowflake.ID(panelID), VersionID: 1,
					QuotaBytes: limit, DurationDays: 30, StartsAt: now.Add(-time.Hour).Unix(), ExpiresAt: now.Add(time.Minute).Unix(),
					ServiceExpiresAt: expiry, UsageBaseline: 100, TenantID: acct.TenantID,
					Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, CreateTime: now, UpdateTime: now,
				}
				later := root
				later.ID, later.RequestID, later.RenewalSubscriptionID = 6932, "sub-reset-later-6932", &root.ID
				later.StartsAt, later.ExpiresAt, later.UsageBaseline = root.ExpiresAt, expiry, 222
				later.HoldsSlot, later.TrafficState = subscriptionSlotFree, trafficPending
				require.NoError(t, db.WithContext(ctx).Create(&root).Error)
				require.NoError(t, db.WithContext(ctx).Create(&later).Error)
			}
			done := make(chan error, 1)
			go func() {
				if action == "delete" {
					_, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64(), Force: true})
					done <- err
					return
				}
				_, err := srv.ResetAccountUsage(ctx, &v1.ResetAccountUsageRequest{AccountId: acct.ID.Int64()})
				done <- err
			}()
			select {
			case <-entered:
			case err := <-done:
				t.Fatalf("panel mutation was not attempted: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for panel mutation")
			}
			enabled := true
			_, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
				RequestId: "op-while-mutating-1931", Action: "state", AccountId: acct.ID.Int64(), Enabled: &enabled,
			})
			if action == "reset" {
				// 模拟面板返回前周期已变，收尾仍只能清零预检选中的周期。
				require.NoError(t, subscriptionRows(ctx, db).Where("id = ?", 6932).Update("traffic_state", trafficApplied).Error)
			}
			releaseOnce.Do(func() { close(release) })
			require.NoError(t, <-done)
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			require.Empty(t, panel.clearPuts())
			if action == "reset" {
				var cycles []subscription
				require.NoError(t, subscriptionRows(ctx, db).Where("vpn_account_id = ?", acct.ID).Order("id").Find(&cycles).Error)
				require.Len(t, cycles, 2)
				require.Zero(t, cycles[0].UsageBaseline)
				require.EqualValues(t, 222, cycles[1].UsageBaseline)
			}
		})
	}
}
