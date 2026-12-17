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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
)

type unifiedEditPanel struct {
	mu                sync.Mutex
	users             map[string]*mockMarzbanUser
	putBodies         []map[string]any
	putCount          atomic.Int32
	resetCount        atomic.Int32
	deleteCount       atomic.Int32
	failNextPutAndGet atomic.Bool
	server            *httptest.Server
	caPath            string
}

func newUnifiedEditPanel(t *testing.T) *unifiedEditPanel {
	t.Helper()
	p := &unifiedEditPanel{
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
		case r.Method == http.MethodPost && r.URL.Path == "/api/user":
			var req struct {
				Username  string                     `json:"username"`
				Note      string                     `json:"note"`
				Proxies   map[string]json.RawMessage `json:"proxies"`
				DataLimit *int64                     `json:"data_limit"`
				Expire    *int64                     `json:"expire"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Username == "" || len(req.Proxies) == 0 {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"detail":"Invalid user"}`))
				return
			}
			p.mu.Lock()
			if existing, exists := p.users[req.Username]; exists && !existing.NotFound {
				p.mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"detail":"User already exists"}`))
				return
			}
			u := &mockMarzbanUser{
				Username:        req.Username,
				CreatedAt:       time.Now().UTC().Format(time.RFC3339Nano),
				Status:          "active",
				DataLimit:       req.DataLimit,
				Expire:          req.Expire,
				Note:            req.Note,
				Proxies:         req.Proxies,
				NextPlan:        json.RawMessage("null"),
				SubscriptionURL: "https://panel.example.invalid/sub/" + req.Username,
			}
			p.users[req.Username] = u
			resp := *u
			p.mu.Unlock()
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		if len(r.URL.Path) <= len("/api/user/") {
			http.NotFound(w, r)
			return
		}
		rest := r.URL.Path[len("/api/user/"):]
		if len(rest) > len("/reset") && rest[len(rest)-len("/reset"):] == "/reset" && r.Method == http.MethodPost {
			uname := rest[:len(rest)-len("/reset")]
			p.mu.Lock()
			u, ok := p.users[uname]
			if !ok || u.NotFound {
				p.mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"detail":"User not found"}`))
				return
			}
			p.resetCount.Add(1)
			u.UsedTraffic = 0
			resp := *u
			p.mu.Unlock()
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		p.mu.Lock()
		u, ok := p.users[rest]
		if !ok || u.NotFound {
			p.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"User not found"}`))
			return
		}
		switch r.Method {
		case http.MethodGet:
			if p.failNextPutAndGet.Load() && p.putCount.Load() > 0 {
				p.mu.Unlock()
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"detail":"temporary readback failure"}`))
				return
			}
			resp := *u
			p.mu.Unlock()
			_ = json.NewEncoder(w).Encode(resp)
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			var patch map[string]any
			_ = json.Unmarshal(body, &patch)
			p.putBodies = append(p.putBodies, patch)
			p.putCount.Add(1)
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
			if p.failNextPutAndGet.Load() {
				p.mu.Unlock()
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"detail":"timeout after remote apply"}`))
				return
			}
			resp := *u
			p.mu.Unlock()
			_ = json.NewEncoder(w).Encode(resp)
		case http.MethodDelete:
			p.deleteCount.Add(1)
			u.NotFound = true
			p.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"detail":"deleted"}`))
		default:
			p.mu.Unlock()
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(p.server.Close)
	p.caPath = filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(p.caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.server.Certificate().Raw}), 0600))
	return p
}

func (p *unifiedEditPanel) setUser(u *mockMarzbanUser) {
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

func (p *unifiedEditPanel) clearPuts() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := append([]map[string]any(nil), p.putBodies...)
	p.putBodies = nil
	return out
}

func newUnifiedEditTestServer(t *testing.T, panel *unifiedEditPanel, denyPerms map[string]bool) (*Server, *gorm.DB, *lifecycleTestSettings, int64) {
	t.Helper()
	_, rds := newTestMiniRedis(t)
	db := openSQLiteCollateCompatDB(t, "vpn_unified_edit.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, db)
	require.NoError(t, db.AutoMigrate(&catalogPlan{}, &catalogVersion{}))

	keyBytes := bytes.Repeat([]byte{7}, 32)
	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(keyBytes))
	storeCfg := config.PanelStoreConfig{
		KeyringJSON:    keyJSON,
		CAFile:         panel.caPath,
		AllowedOrigins: []string{panel.server.URL},
		Timeout:        2 * time.Second,
	}
	st := &lifecycleTestSettings{}
	st.manualWrite.Store(true)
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

func TestVPNUnifiedUpdate_ManualAndSubscriptionDualWrite(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, st, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	past := now.Add(-48 * time.Hour).Unix()
	future := now.Add(7 * 24 * time.Hour).Unix()
	newFuture := now.Add(30 * 24 * time.Hour).Unix()
	quota10G := int64(10 << 30)
	quota20G := int64(20 << 30)
	zero := int64(0)

	// 1. 仅含历史已过期订阅的账户，应放行按普通手动账户编辑（允许 0 配额/0 到期且不强改 no_reset）。
	histAcct := accountBinding{
		ID: 5001, PanelKey: "sg", Username: "bladevpn_5001", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 101, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&histAcct).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6001, Source: subscriptionOperator, RequestID: "sub-hist-6001", OwnerUserID: 101, OwnerDeptID: 12,
		VPNAccountID: &histAcct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: now.Add(-40 * 24 * time.Hour).Unix(), ExpiresAt: past, ServiceExpiresAt: past,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	panel.setUser(&mockMarzbanUser{
		Username: histAcct.Username, CreatedAt: histAcct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &quota10G, Expire: &future,
	})

	opHist, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-hist-manual-0001", Action: "update", AccountId: histAcct.ID.Int64(),
		QuotaBytes: &zero, ExpiresAt: &zero,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opHist.GetState())
	puts := panel.clearPuts()
	require.Len(t, puts, 1)
	_, hasResetStrategy := puts[0]["data_limit_reset_strategy"]
	require.False(t, hasResetStrategy, "历史过期订阅账户按手动账户编辑时不得强改 data_limit_reset_strategy")

	// 2. 存在未到期有效主订阅 + 冻结状态 + 面板 expired：联合一次性解冻 + 扩容 + 延期，原子恢复 active 并双写订阅。
	subAcct := accountBinding{
		ID: 5002, PanelKey: "sg", Username: "bladevpn_5002", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 102, OwnerDeptID: 12, TenantID: tid, Status: 1, Frozen: 1, FreezeReason: "欠费停用",
		CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&subAcct).Error)
	rootID := snowflake.ID(6002)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionOperator, RequestID: "sub-active-6002", OwnerUserID: 102, OwnerDeptID: 12,
		VPNAccountID: &subAcct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: now.Add(-5 * 24 * time.Hour).Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	panel.setUser(&mockMarzbanUser{
		Username: subAcct.Username, CreatedAt: subAcct.RemoteCreatedAt, Status: "expired",
		UsedTraffic: 500, DataLimit: &quota10G, Expire: &past,
	})

	// 2a. 订阅账户禁止设为 0 配额或 0 到期。
	_, err = srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-sub-zero-quota-01", Action: "update", AccountId: subAcct.ID.Int64(), QuotaBytes: &zero,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-sub-zero-exp-0001", Action: "update", AccountId: subAcct.ID.Int64(), ExpiresAt: &zero,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 2b. manual_write_enabled=false 时：仅改状态通过，携带配额/到期拦截 48306。
	st.manualWrite.Store(false)
	_, err = srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-sub-blocked-write", Action: "update", AccountId: subAcct.ID.Int64(),
		Enabled: new(true), QuotaBytes: &quota20G,
	})
	assertBizCode(t, err, xerr.VPNAccountManualWriteDisabled)

	// 仅冻结/状态切换应跳过 manual_write_enabled。
	opFreezeOnly, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-sub-freeze-only-1", Action: "update", AccountId: subAcct.ID.Int64(),
		Enabled: new(false), Reason: "临时核查",
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opFreezeOnly.GetState())
	panel.clearPuts()

	// 2c. 开启 manual_write_enabled，一次性提交 解冻(true) + 扩容(20G) + 延期(newFuture)。
	st.manualWrite.Store(true)
	opCombo, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-sub-combo-active1", Action: "update", AccountId: subAcct.ID.Int64(),
		Enabled: new(true), QuotaBytes: &quota20G, ExpiresAt: &newFuture,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opCombo.GetState())

	puts = panel.clearPuts()
	require.Len(t, puts, 1)
	require.Equal(t, "active", puts[0]["status"])
	require.Equal(t, float64(quota20G), puts[0]["data_limit"])
	require.Equal(t, float64(newFuture), puts[0]["expire"])
	require.Equal(t, "no_reset", puts[0]["data_limit_reset_strategy"])

	var refreshedAcct accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", subAcct.ID).Take(&refreshedAcct).Error)
	require.Equal(t, int16(0), refreshedAcct.Frozen)
	require.Equal(t, "", refreshedAcct.FreezeReason)

	var refreshedRoot subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", rootID).Take(&refreshedRoot).Error)
	require.Equal(t, quota20G, refreshedRoot.QuotaBytes)
	require.Equal(t, newFuture, refreshedRoot.ServiceExpiresAt)
	require.Equal(t, newFuture, refreshedRoot.ExpiresAt)

	// 3. 仅有 quota 权限的用户通过 update 传 Enabled 或 ExpiresAt 应被逐项权限拒绝。
	quotaOnlySrv, _, _, _ := newUnifiedEditTestServer(t, panel, map[string]bool{
		v1.PermissionAccountState:  true,
		v1.PermissionAccountExpiry: true,
	})
	_, err = quotaOnlySrv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-perm-denied-00001", Action: "update", AccountId: subAcct.ID.Int64(),
		QuotaBytes: &quota20G, ExpiresAt: &newFuture,
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestVPNUnifiedUpdate_TimelineShiftAndDriftFix(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, _, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	t0 := now.Add(-10 * 24 * time.Hour).Unix()
	t1 := now.Add(10 * 24 * time.Hour).Unix()
	t2 := now.Add(40 * 24 * time.Hour).Unix()
	t3 := now.Add(70 * 24 * time.Hour).Unix()
	t4 := now.Add(100 * 24 * time.Hour).Unix()
	t5 := now.Add(130 * 24 * time.Hour).Unix()
	quota10G := int64(10 << 30)

	acct := accountBinding{
		ID: 5101, PanelKey: "sg", Username: "bladevpn_5101", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 201, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)

	rootID := snowflake.ID(6101)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-root-6101", OwnerUserID: 201, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: t0, ExpiresAt: t1, ServiceExpiresAt: t4,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	// 3 段待生效续费 + 1 段未来预约降档。
	r1Next := time.Unix(t1, 0).UTC()
	r2Next := time.Unix(t2, 0).UTC()
	r3Next := time.Unix(t3, 0).UTC()
	dNext := time.Unix(t4, 0).UTC()
	renewals := []subscription{
		{
			ID: 6102, Source: subscriptionCommerce, RequestID: "sub-ren-6102", OwnerUserID: 201, OwnerDeptID: 12,
			VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
			QuotaBytes: quota10G, DurationDays: 30, StartsAt: t1, ExpiresAt: t2, RenewalSubscriptionID: &rootID,
			TrafficState: trafficPending, TrafficNextAttempt: &r1Next, Status: subscriptionDelivered,
			TenantID: tid, CreateTime: now, UpdateTime: now,
		},
		{
			ID: 6103, Source: subscriptionCommerce, RequestID: "sub-ren-6103", OwnerUserID: 201, OwnerDeptID: 12,
			VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
			QuotaBytes: quota10G, DurationDays: 30, StartsAt: t2, ExpiresAt: t3, RenewalSubscriptionID: &rootID,
			TrafficState: trafficPending, TrafficNextAttempt: &r2Next, Status: subscriptionDelivered,
			TenantID: tid, CreateTime: now, UpdateTime: now,
		},
		{
			ID: 6104, Source: subscriptionCommerce, RequestID: "sub-ren-6104", OwnerUserID: 201, OwnerDeptID: 12,
			VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
			QuotaBytes: quota10G, DurationDays: 30, StartsAt: t3, ExpiresAt: t4, RenewalSubscriptionID: &rootID,
			TrafficState: trafficPending, TrafficNextAttempt: &r3Next, Status: subscriptionDelivered,
			TenantID: tid, CreateTime: now, UpdateTime: now,
		},
	}
	for _, r := range renewals {
		require.NoError(t, db.WithContext(ctx).Create(&r).Error)
	}
	downgradeID := snowflake.ID(6105)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: downgradeID, Source: subscriptionCommerce, RequestID: "sub-down-6105", OwnerUserID: 201, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 2,
		QuotaBytes: quota10G / 2, DurationDays: 30, StartsAt: t4, ExpiresAt: t5, ChangeType: "downgrade",
		NextAttempt: &dNext, Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	// 制造远端到期漂移（panel.Expire = t4 - 3600）。
	driftedExpire := t4 - 3600
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 200, DataLimit: &quota10G, Expire: &driftedExpire, ResetStrategy: "no_reset",
	})

	// 1. 缩短过多导致当前周期到期 <= now，预检必须拦截且不打面板。
	invalidShift := t4 - 15*24*3600
	_, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-shift-oob-0000001", Action: "update", AccountId: acct.ID.Int64(), ExpiresAt: &invalidShift,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Empty(t, panel.clearPuts())

	// 2. delta == 0（传入本地总到期 t4）仅修复远端漂移，本地时间轴纹丝不动。
	opDriftFix, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-drift-fix-0000001", Action: "update", AccountId: acct.ID.Int64(), ExpiresAt: &t4,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opDriftFix.GetState())
	puts := panel.clearPuts()
	require.Len(t, puts, 1)
	require.Equal(t, float64(t4), puts[0]["expire"])

	var gotR1 subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", 6102).Take(&gotR1).Error)
	require.Equal(t, t1, gotR1.StartsAt)
	require.Equal(t, t2, gotR1.ExpiresAt)

	// 3. 整体顺移 delta = +5 天，验证 root + 3 段续费 + 1 段未来降档全部精确顺移 delta。
	delta := int64(5 * 24 * 3600)
	targetExpiry := t4 + delta
	opShift, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-shift-plus5d-0001", Action: "update", AccountId: acct.ID.Int64(), ExpiresAt: &targetExpiry,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opShift.GetState())

	var gotRoot subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", rootID).Take(&gotRoot).Error)
	require.Equal(t, t4+delta, gotRoot.ServiceExpiresAt)
	require.Equal(t, t1+delta, gotRoot.ExpiresAt)

	expectedRenewals := []struct {
		id    int64
		start int64
		end   int64
	}{
		{6102, t1 + delta, t2 + delta},
		{6103, t2 + delta, t3 + delta},
		{6104, t3 + delta, t4 + delta},
	}
	for _, want := range expectedRenewals {
		var r subscription
		require.NoError(t, db.WithContext(ctx).Where("id = ?", want.id).Take(&r).Error)
		require.Equal(t, want.start, r.StartsAt)
		require.Equal(t, want.end, r.ExpiresAt)
		require.NotNil(t, r.TrafficNextAttempt)
		require.Equal(t, want.start, r.TrafficNextAttempt.Unix())
	}

	var gotDown subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", downgradeID).Take(&gotDown).Error)
	require.Equal(t, t4+delta, gotDown.StartsAt)
	require.Equal(t, t5+delta, gotDown.ExpiresAt)
	require.NotNil(t, gotDown.NextAttempt)
	require.Equal(t, t4+delta, gotDown.NextAttempt.Unix())
}

func TestVPNUnifiedUpdate_ReconcileIdempotent(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, _, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	t0 := now.Add(-5 * 24 * time.Hour).Unix()
	t1 := now.Add(15 * 24 * time.Hour).Unix()
	t2 := now.Add(45 * 24 * time.Hour).Unix()
	quota10G := int64(10 << 30)

	acct := accountBinding{
		ID: 5201, PanelKey: "sg", Username: "bladevpn_5201", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 301, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	rootID := snowflake.ID(6201)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-root-6201", OwnerUserID: 301, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: t0, ExpiresAt: t1, ServiceExpiresAt: t2,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	r1Next := time.Unix(t1, 0).UTC()
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6202, Source: subscriptionCommerce, RequestID: "sub-ren-6202", OwnerUserID: 301, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: t1, ExpiresAt: t2, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, TrafficNextAttempt: &r1Next, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 0, DataLimit: &quota10G, Expire: &t2, ResetStrategy: "no_reset",
	})

	// 模拟远端 PUT 已修改但响应 503，且回读也超时 -> 进入 unverified。
	panel.failNextPutAndGet.Store(true)
	delta := int64(3 * 24 * 3600)
	targetExpiry := t2 + delta
	op, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-reconcile-idemp-1", Action: "update", AccountId: acct.ID.Int64(), ExpiresAt: &targetExpiry,
	})
	require.NoError(t, err)
	require.Equal(t, "unverified", op.GetState())

	// 恢复网络后首次 ReconcileAccountOperation：回读成功并精确平移 1 次 delta。
	panel.failNextPutAndGet.Store(false)
	reconciled1, err := srv.ReconcileAccountOperation(ctx, &v1.AccountOperationRequest{Id: op.GetId()})
	require.NoError(t, err)
	require.Equal(t, "configured", reconciled1.GetState())

	// 再次 ReconcileAccountOperation 应幂等返回且绝不二次叠加 delta。
	reconciled2, err := srv.ReconcileAccountOperation(ctx, &v1.AccountOperationRequest{Id: op.GetId()})
	require.NoError(t, err)
	require.Equal(t, "configured", reconciled2.GetState())

	var gotRoot, gotRenewal subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", rootID).Take(&gotRoot).Error)
	require.NoError(t, db.WithContext(ctx).Where("id = ?", 6202).Take(&gotRenewal).Error)
	require.Equal(t, t2+delta, gotRoot.ServiceExpiresAt)
	require.Equal(t, t1+delta, gotRoot.ExpiresAt)
	require.Equal(t, t1+delta, gotRenewal.StartsAt)
	require.Equal(t, t2+delta, gotRenewal.ExpiresAt)
	require.Equal(t, t1+delta, gotRenewal.TrafficNextAttempt.Unix())
}

func TestVPNResetAccountUsage_BaselineCleared(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, st, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	past := now.Add(-15 * 24 * time.Hour).Unix()
	mid := now.Add(-5 * 24 * time.Hour).Unix()
	future := now.Add(25 * 24 * time.Hour).Unix()
	farFuture := now.Add(55 * 24 * time.Hour).Unix()
	quota10G := int64(10 << 30)

	acct := accountBinding{
		ID: 5301, PanelKey: "sg", Username: "bladevpn_5301", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 401, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)

	// 主订阅 + 已生效续费周期（activeCycleID 为 6302，usage_baseline = 5000）+ 未来预约降档（不得阻断重置）。
	rootID := snowflake.ID(6301)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-root-6301", OwnerUserID: 401, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, UsageBaseline: 1234, DurationDays: 30, StartsAt: past, ExpiresAt: mid, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	activeCycleID := snowflake.ID(6302)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: activeCycleID, Source: subscriptionCommerce, RequestID: "sub-cycle-6302", OwnerUserID: 401, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, UsageBaseline: 5000, DurationDays: 30, StartsAt: mid, ExpiresAt: future, RenewalSubscriptionID: &rootID,
		TrafficState: trafficApplied, Status: subscriptionDelivered, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6303, Source: subscriptionCommerce, RequestID: "sub-down-6303", OwnerUserID: 401, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 2,
		QuotaBytes: quota10G / 2, DurationDays: 30, StartsAt: future, ExpiresAt: farFuture, ChangeType: "downgrade",
		Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 8000, LifetimeUsedTraffic: 8000, DataLimit: &quota10G, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/bladevpn_5301-v1",
	})

	// 1. 存在在途并发写任务（operation_pending）时必须拦截重置。
	pendingOpID := snowflake.ID(7301)
	require.NoError(t, db.WithContext(ctx).Create(&accountOperation{
		ID: pendingOpID, RequestID: "op-inflight-7301", Action: "quota", AccountID: acct.ID,
		PanelKey: "sg", Username: acct.Username, RemoteCreatedAt: acct.RemoteCreatedAt,
		OwnerUserID: acct.OwnerUserID, OwnerDeptID: acct.OwnerDeptID, TenantID: tid,
		Status: operationUnverified, CreateTime: now, UpdateTime: now,
	}).Error)
	_, err := srv.ResetAccountUsage(ctx, &v1.ResetAccountUsageRequest{AccountId: acct.ID.Int64()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, int32(0), panel.resetCount.Load())

	// 清理在途操作；验证 manual_write_enabled=false 时拦截 48306。
	require.NoError(t, db.WithContext(ctx).Model(&accountOperation{}).Where("id = ?", pendingOpID).Update("status", operationConfigured).Error)
	st.manualWrite.Store(false)
	_, err = srv.ResetAccountUsage(ctx, &v1.ResetAccountUsageRequest{AccountId: acct.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountManualWriteDisabled)

	// 2. 开启开关并预热缓存，执行重置流量：远端清零、活跃周期 usage_baseline=0、缓存失效且返回最新 lifecycle。
	st.manualWrite.Store(true)
	firstLink, err := srv.cachedSubscriptionLink(ctx, tid, acct, rootID)
	require.NoError(t, err)
	require.Contains(t, firstLink, "-v1")

	// 更新远端链接，若重置后成功失效 sub_link 缓存，再次读取应拿到新值。
	panel.mu.Lock()
	panel.users[acct.Username].SubscriptionURL = "https://panel.example.invalid/sub/bladevpn_5301-v2"
	panel.mu.Unlock()

	view, err := srv.ResetAccountUsage(ctx, &v1.ResetAccountUsageRequest{AccountId: acct.ID.Int64()})
	require.NoError(t, err)
	require.Equal(t, int32(1), panel.resetCount.Load())
	require.Equal(t, "available", view.GetRemoteState())
	require.NotNil(t, view.GetSnapshot())
	require.Equal(t, int64(0), view.GetSnapshot().GetUsedBytes())
	require.NotNil(t, view.GetSubscription())
	require.NotNil(t, view.GetLifecycle())
	require.True(t, view.GetLifecycle().GetHasActiveSubscription())
	require.True(t, view.GetLifecycle().GetHasScheduledDowngrade())

	var gotCycle subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", activeCycleID).Take(&gotCycle).Error)
	require.Equal(t, int64(0), gotCycle.UsageBaseline)

	secondLink, err := srv.cachedSubscriptionLink(ctx, tid, acct, rootID)
	require.NoError(t, err)
	require.Contains(t, secondLink, "-v2")
}

func TestVPNAccountLifecycleSummary_DriftDetection(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, _, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	t0 := now.Add(-3 * 24 * time.Hour).Unix()
	t1 := now.Add(27 * 24 * time.Hour).Unix()
	t2 := now.Add(57 * 24 * time.Hour).Unix()
	t3 := now.Add(87 * 24 * time.Hour).Unix()
	quota10G := int64(10 << 30)

	acct := accountBinding{
		ID: 5401, PanelKey: "sg", Username: "bladevpn_5401", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 501, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	rootID := snowflake.ID(6401)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-root-6401", OwnerUserID: 501, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: t0, ExpiresAt: t1, ServiceExpiresAt: t2,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6402, Source: subscriptionCommerce, RequestID: "sub-ren-6402", OwnerUserID: 501, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: t1, ExpiresAt: t2, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, Status: subscriptionDelivered, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6403, Source: subscriptionCommerce, RequestID: "sub-down-6403", OwnerUserID: 501, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 2,
		QuotaBytes: quota10G / 2, DurationDays: 30, StartsAt: t2, ExpiresAt: t3, ChangeType: "downgrade",
		Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	// 远端 expire 与本地 service_expires_at 不一致 -> expiry_drifted=true；未来降档不计入在途阻断。
	driftedRemote := t1
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &quota10G, Expire: &driftedRemote,
	})

	view, err := srv.GetAccount(ctx, &v1.AccountIDRequest{Id: acct.ID.Int64()})
	require.NoError(t, err)
	lc := view.GetLifecycle()
	require.NotNil(t, lc)
	require.True(t, lc.GetHasActiveSubscription())
	require.Equal(t, int32(1), lc.GetActiveSubscriptionCount())
	require.Equal(t, int32(1), lc.GetPendingRenewalCount())
	require.True(t, lc.GetHasScheduledDowngrade())
	require.Equal(t, t2, lc.GetLocalServiceExpiresAt())
	require.Equal(t, t1, lc.GetCurrentCycleExpiresAt())
	require.True(t, lc.GetExpiryDrifted())
	require.False(t, lc.GetHasInFlightBlock())
	require.Equal(t, "", lc.GetInFlightBlockCode())

	// 验证 SubscriptionView.CancelReason 投影。
	cancelledSub := subscription{
		ID:           6499,
		CancelState:  cancelCancelled,
		CancelReason: "admin_account_deleted",
	}
	require.Equal(t, "admin_account_deleted", cancelledSub.view(now).GetCancelReason())
}

func TestVPNForceDelete_ActiveSubRenewalsDowngradeAndCancelGuard(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, _, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)
	adminCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 1)

	now := time.Now().UTC().Truncate(time.Second)
	t0 := now.Add(-2 * 24 * time.Hour).Unix()
	t1 := now.Add(28 * 24 * time.Hour).Unix()
	t2 := now.Add(58 * 24 * time.Hour).Unix()
	t3 := now.Add(88 * 24 * time.Hour).Unix()
	quota10G := int64(10 << 30)

	acct := accountBinding{
		ID: 5501, PanelKey: "sg", Username: "staratlas-5501", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 601, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &quota10G, Expire: &t2,
	})

	rootID := snowflake.ID(6501)
	rNext := time.Unix(t1, 0).UTC()
	dNext := time.Unix(t2, 0).UTC()
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "unit-root-6501", OrderID: 8501,
		OwnerUserID: 601, OwnerDeptID: 12, VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		VersionID: 1, QuotaBytes: quota10G, DurationDays: 30, StartsAt: t0, ExpiresAt: t1, ServiceExpiresAt: t2,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6502, Source: subscriptionCommerce, RequestID: "unit-ren-6502", OrderID: 8502,
		OwnerUserID: 601, OwnerDeptID: 12, VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		VersionID: 1, QuotaBytes: quota10G, DurationDays: 30, StartsAt: t1, ExpiresAt: t2, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, TrafficNextAttempt: &rNext, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6503, Source: subscriptionOperator, RequestID: "unit-down-6503",
		OwnerUserID: 601, OwnerDeptID: 12, VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg",
		VersionID: 2, QuotaBytes: quota10G / 2, DurationDays: 30, StartsAt: t2, ExpiresAt: t3, ChangeType: "downgrade",
		NextAttempt: &dNext, Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	// 1. force=false 返回 48604（未来降档不得误拦成 48602）。
	_, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteConfirmationRequired)
	require.Zero(t, panel.deleteCount.Load())

	// 2. force=true 完成删除并终止 3 条关联订阅/续费/降档，解锁 DeletePanel。
	resp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64(), Force: true})
	require.NoError(t, err)
	require.True(t, resp.GetDeleted())
	require.Equal(t, "deleted", resp.GetRemoteStatus())
	require.EqualValues(t, 3, resp.GetTerminatedSubscriptions())
	require.EqualValues(t, 1, panel.deleteCount.Load())

	// 3. CancelFulfillment 对 admin_account_deleted 返回 Rejected(account_deleted)。
	backend := &fulfillmentBackend{
		vpn:    srv,
		buyers: lifecycleBuyerStub{tenantID: tid},
	}
	cancelRes, err := backend.CancelFulfillment(tenant.WithTenant(t.Context(), tid), &fv1.CancelFulfillmentRequest{
		FulfillmentId: "unit-ren-6502",
		OrderId:       "8502",
		BuyerId:       "601",
		Reason:        "buyer_cancelled",
	})
	require.NoError(t, err)
	require.Equal(t, fulfillment.CancelStatusRejected, cancelRes.GetStatus())
	require.Equal(t, "account_deleted", cancelRes.GetFailureCode())

	// 4. CancelMyPendingDowngrade 拒绝已终止的降档预约。
	buyerCtx := testAuthCtx(t.Context(), tid, 601)
	_, err = srv.CancelMyPendingDowngrade(buyerCtx, &v1.CancelMyDowngradeRequest{Id: 6503})
	require.Error(t, err)

	// 5. DeletePanel 彻底解锁。
	panelView, err := srv.GetPanel(adminCtx, &v1.PanelIDRequest{Id: panelID})
	require.NoError(t, err)
	_, err = srv.DeletePanel(adminCtx, &v1.PanelRevisionRequest{Id: panelID, Revision: panelView.GetRevision()})
	require.NoError(t, err)
}

type multiPermScopeAccessStub struct {
	policies map[string]*systemv1.ResolveBusinessAccessResponse
}

func (a multiPermScopeAccessStub) ResolveBusinessAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	uid := int64(22)
	if claims := jwt.FromClaims(ctx); claims != nil && claims.UserID > 0 {
		uid = claims.UserID
	}
	if resp, ok := a.policies[req.GetPermission()]; ok {
		cloned := proto.Clone(resp).(*systemv1.ResolveBusinessAccessResponse)
		cloned.UserId = uid
		return cloned, nil
	}
	return nil, status.Error(codes.PermissionDenied, "denied")
}

func TestVPNUnifiedUpdate_MultiPermissionDataScopeIntersection(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	_, db, _, _ := newUnifiedEditTestServer(t, panel, nil)
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	_, rds := newTestMiniRedis(t)
	keyBytes := bytes.Repeat([]byte{7}, 32)
	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(keyBytes))
	storeCfg := config.PanelStoreConfig{
		KeyringJSON:    keyJSON,
		CAFile:         panel.caPath,
		AllowedOrigins: []string{panel.server.URL},
		Timeout:        2 * time.Second,
	}
	st := &lifecycleTestSettings{}
	st.manualWrite.Store(true)

	access := multiPermScopeAccessStub{
		policies: map[string]*systemv1.ResolveBusinessAccessResponse{
			v1.PermissionAccountState: {
				Allowed: true, AllData: false, IncludeSelf: false, DeptId: 10, DeptIds: []int64{10},
				TargetUserValid: true, TargetDeptId: 20,
			},
			v1.PermissionAccountQuota: {
				Allowed: true, AllData: true, IncludeSelf: true, DeptId: 10, DeptIds: []int64{10},
				TargetUserValid: true, TargetDeptId: 20,
			},
			v1.PermissionAccountCreate: {
				Allowed: true, AllData: false, IncludeSelf: false, DeptId: 10, DeptIds: []int64{10},
				TargetUserValid: true, TargetDeptId: 20,
			},
			v1.PermissionAccountOperations: {
				Allowed: true, AllData: true, IncludeSelf: true, DeptId: 10, DeptIds: []int64{10},
			},
		},
	}

	srv := NewServer(access, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(st)

	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)
	now := time.Now().UTC().Truncate(time.Second)
	quota10G := int64(10 << 30)
	quota20G := int64(20 << 30)
	future := now.Add(30 * 24 * time.Hour).Unix()

	acctDept10 := accountBinding{
		ID: 5601, PanelKey: "sg", Username: "staratlas-5601", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 701, OwnerDeptID: 10, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	acctDept20 := accountBinding{
		ID: 5602, PanelKey: "sg", Username: "staratlas-5602", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 702, OwnerDeptID: 20, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acctDept10).Error)
	require.NoError(t, db.WithContext(ctx).Create(&acctDept20).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acctDept10.Username, CreatedAt: acctDept10.RemoteCreatedAt, Status: "active",
		UsedTraffic: 0, DataLimit: &quota10G, Expire: &future,
	})
	panel.setUser(&mockMarzbanUser{
		Username: acctDept20.Username, CreatedAt: acctDept20.RemoteCreatedAt, Status: "active",
		UsedTraffic: 0, DataLimit: &quota20G, Expire: &future,
	})

	// 预先存在一条操作员本人发起的 dept 20 账户 update 未核实操作；当前 state 权限已缩窄至 dept 10，quota 为 AllData。
	unverifiedOp := accountOperation{
		ID: 7601, RequestID: "op-scope-inter-7601", Action: "update", AccountID: acctDept20.ID,
		PanelKey: "sg", Username: acctDept20.Username, RemoteCreatedAt: acctDept20.RemoteCreatedAt,
		OwnerUserID: acctDept20.OwnerUserID, OwnerDeptID: acctDept20.OwnerDeptID,
		DesiredEnabled: new(true), QuotaBytes: &quota20G,
		TenantID: tid, CreateUser: 22, CreateDept: 10, UpdateUser: 22,
		CreateTime: now, UpdateTime: now, Status: operationUnverified,
	}
	require.NoError(t, db.WithContext(ctx).Create(&unverifiedOp).Error)

	// 1. SubmitAccountChange(update) 对 dept 20 账户必须被拒绝，且不得向 Marzban 发送请求。
	_, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-scope-deny-dept20", Action: "update", AccountId: acctDept20.ID.Int64(),
		Enabled: new(true), QuotaBytes: &quota20G,
	})
	require.Equal(t, codes.NotFound, status.Code(err))
	require.Empty(t, panel.clearPuts())

	// 2. ReconcileAccountOperation 对 dept 20 账户同样必须逐项校验并拒绝，保持 unverified。
	_, err = srv.ReconcileAccountOperation(ctx, &v1.AccountOperationRequest{Id: unverifiedOp.ID.Int64()})
	require.Equal(t, codes.NotFound, status.Code(err))
	var reloadedOp accountOperation
	require.NoError(t, db.WithContext(ctx).Where("id = ?", unverifiedOp.ID).Take(&reloadedOp).Error)
	require.Equal(t, operationUnverified, reloadedOp.Status)

	// 3. ReconcileAccountOperation(create) 对 dept 20 目标用户同样按 perms 逐个拒绝。
	createOp := accountOperation{
		ID: 7602, RequestID: "op-scope-create-7602", Action: "create", AccountID: 7602,
		PanelKey: "sg", Username: managedUsername(7602), OwnerUserID: 702, OwnerDeptID: 20,
		QuotaBytes: &quota10G, ExpiresAt: &future, CreationMarker: "blade-op:scope",
		TenantID: tid, CreateUser: 22, CreateDept: 10, UpdateUser: 22,
		CreateTime: now, UpdateTime: now, Status: operationUnverified,
	}
	require.NoError(t, db.WithContext(ctx).Create(&createOp).Error)
	_, err = srv.ReconcileAccountOperation(ctx, &v1.AccountOperationRequest{Id: createOp.ID.Int64()})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 清理未核实操作后，仅含 AllData 权限的 quota 修改 dept 20 账户正常放行；同时满足交集的 dept 10 账户 update 正常放行。
	require.NoError(t, db.WithContext(ctx).Model(&accountOperation{}).Where("id = ?", unverifiedOp.ID).Update("status", operationConfigured).Error)
	opQuotaDept20, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-scope-allow-q-20", Action: "quota", AccountId: acctDept20.ID.Int64(),
		QuotaBytes: &quota20G,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opQuotaDept20.GetState())

	opUpdDept10, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-scope-allow-u-10", Action: "update", AccountId: acctDept10.ID.Int64(),
		Enabled: new(true), QuotaBytes: &quota20G,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opUpdDept10.GetState())
}

func TestVPNUnifiedUpdate_ReconcileAfterExpiryCrossesNowDoesNotDeadlock(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, _, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	tCreate := now.Add(-3 * time.Hour)
	rootStart := tCreate.Add(-24 * time.Hour).Unix()
	cycleEnd := tCreate.Add(2 * time.Hour).Unix()         // now - 1h
	serviceEnd := tCreate.Add(4 * time.Hour).Unix()       // now + 1h
	targetExpiry := tCreate.Add(150 * time.Minute).Unix() // now - 30m (创建时在未来，回读时已跨过 now)
	delta := targetExpiry - serviceEnd                    // -5400s
	quota10G := int64(10 << 30)

	acct := accountBinding{
		ID: 5701, PanelKey: "sg", Username: "staratlas-5701", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 711, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: tCreate, UpdateTime: tCreate,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	rootID := snowflake.ID(6701)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-cross-root-6701", OwnerUserID: 711, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: rootStart, ExpiresAt: cycleEnd, ServiceExpiresAt: serviceEnd,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: tCreate, UpdateTime: tCreate,
	}).Error)
	r1Next := time.Unix(cycleEnd, 0).UTC()
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6702, Source: subscriptionCommerce, RequestID: "sub-cross-ren-6702", OwnerUserID: 711, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: cycleEnd, ExpiresAt: serviceEnd, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, TrafficNextAttempt: &r1Next, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: tCreate, UpdateTime: tCreate,
	}).Error)

	// 远端 Marzban 已完成写入，但本地操作仍停留在 unverified。
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 0, DataLimit: &quota10G, Expire: &targetExpiry, ResetStrategy: "no_reset",
	})
	op := accountOperation{
		ID: 7701, RequestID: "op-cross-now-7701", Action: "update", AccountID: acct.ID,
		PanelKey: "sg", Username: acct.Username, RemoteCreatedAt: acct.RemoteCreatedAt,
		OwnerUserID: acct.OwnerUserID, OwnerDeptID: acct.OwnerDeptID, ExpiresAt: &targetExpiry,
		TenantID: tid, CreateUser: 22, CreateDept: 12, UpdateUser: 22,
		CreateTime: tCreate, UpdateTime: tCreate, Status: operationUnverified,
	}
	require.NoError(t, db.WithContext(ctx).Create(&op).Error)

	reconciled, err := srv.ReconcileAccountOperation(ctx, &v1.AccountOperationRequest{Id: op.ID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "configured", reconciled.GetState())

	var gotRoot, gotRenewal subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", rootID).Take(&gotRoot).Error)
	require.NoError(t, db.WithContext(ctx).Where("id = ?", 6702).Take(&gotRenewal).Error)
	require.Equal(t, targetExpiry, gotRoot.ServiceExpiresAt)
	require.Equal(t, cycleEnd+delta, gotRoot.ExpiresAt)
	require.Equal(t, cycleEnd+delta, gotRenewal.StartsAt)
	require.Equal(t, serviceEnd+delta, gotRenewal.ExpiresAt)
	require.NotNil(t, gotRenewal.TrafficNextAttempt)
	require.Equal(t, cycleEnd+delta, gotRenewal.TrafficNextAttempt.Unix())
}

func TestVPNUnifiedUpdate_RejectsCycleExpiryBeforeStartsAt(t *testing.T) {
	panel := newUnifiedEditPanel(t)
	srv, db, _, panelID := newUnifiedEditTestServer(t, panel, nil)
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)

	now := time.Now().UTC().Truncate(time.Second)
	tStart := now.Add(5 * 24 * time.Hour).Unix()
	tCycleEnd := now.Add(10 * 24 * time.Hour).Unix()
	tServiceEnd := now.Add(40 * 24 * time.Hour).Unix()
	quota10G := int64(10 << 30)

	acct := accountBinding{
		ID: 5801, PanelKey: "sg", Username: "staratlas-5801", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 721, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	rootID := snowflake.ID(6801)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "sub-starts-root-6801", OwnerUserID: 721, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 5, StartsAt: tStart, ExpiresAt: tCycleEnd, ServiceExpiresAt: tServiceEnd,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 6802, Source: subscriptionCommerce, RequestID: "sub-starts-ren-6802", OwnerUserID: 721, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, PanelID: snowflake.ID(panelID), PanelKey: "sg", VersionID: 1,
		QuotaBytes: quota10G, DurationDays: 30, StartsAt: tCycleEnd, ExpiresAt: tServiceEnd, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, Status: subscriptionDelivered, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 0, DataLimit: &quota10G, Expire: &tServiceEnd, ResetStrategy: "no_reset",
	})

	// delta = -6 天：newCycleExpiry = now+4d > now，但 <= activeCycle.StartsAt (now+5d)，必须被拦截。
	badTarget := tServiceEnd - 6*24*3600
	_, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "op-cycle-before-start", Action: "update", AccountId: acct.ID.Int64(),
		ExpiresAt: &badTarget,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Empty(t, panel.clearPuts())
}
