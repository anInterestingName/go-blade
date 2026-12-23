//go:build integration

// Package server 验证真实 PostgreSQL 上的入站核对与存量升级。
package server

import (
	"encoding/base64"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// TestPostgreSQLInboundReviewUpgrade 覆盖旧周期显式映射、面板漂移、失败重试和受控上架。
func TestPostgreSQLInboundReviewUpgrade(t *testing.T) {
	const upgrade = "000042_vpn_inbound_review.up.sql"
	source := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	staged := t.TempDir()
	names, err := filepath.Glob(filepath.Join(source, "*.up.sql"))
	require.NoError(t, err)
	copyMigration := func(name string) {
		body, err := os.ReadFile(filepath.Join(source, name))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staged, name), body, 0600))
	}
	for _, path := range names {
		if name := filepath.Base(path); name < upgrade {
			copyMigration(name)
		}
	}
	db := testkit.PostgreSQLDatabase(t, staged)
	const panelKey = "review-test"
	shop := fixtureIdentity(t, "shop", 7)
	platform := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	now := time.Now().UTC().Truncate(time.Millisecond)
	legacy := []struct {
		account, version, cycle snowflake.ID
		name                    string
		observed                []string
		status                  string
		frozen                  int
	}{
		{101, 201, 301, "legacy-basic", []string{"Hong Kong", "United States"}, "active", 0},
		{102, 202, 302, "legacy-pro", []string{"Hong Kong", "United States"}, "disabled", 1},
		{103, 201, 303, "legacy-empty", []string{}, "expired", 0},
		{104, 202, 304, "legacy-rebuilt", []string{"United States"}, "active", 0},
	}
	mock := newRoutingPanel(t, panelKey, "vless")
	for _, entry := range legacy {
		expires := now.Add(24 * time.Hour).Unix()
		if entry.status == "expired" {
			expires = now.Add(-time.Hour).Unix()
		}
		createdAt := testPanelAccountVersion
		if entry.name == "legacy-rebuilt" {
			createdAt = "2026-12-02T00:00:00Z"
		}
		mock.mu.Lock()
		mock.users[entry.name] = map[string]any{"username": entry.name, "status": entry.status, "expire": expires,
			"created_at": createdAt, "used_traffic": 9, "data_limit": 1000, "next_plan": nil,
			"proxies": map[string]any{"vless": map[string]any{}}, "inbounds": map[string][]string{"vless": entry.observed}}
		mock.mu.Unlock()
		account := accountBinding{ID: entry.account, PanelKey: panelKey, Username: entry.name, TenantID: "shop",
			RemoteCreatedAt: testPanelAccountVersion, OwnerUserID: entry.account, Frozen: int16(entry.frozen), Status: 1, CreateTime: now, UpdateTime: now}
		require.NoError(t, db.WithContext(shop).Create(&account).Error)
		cycle := subscription{ID: entry.cycle, VersionID: entry.version, PlanID: entry.version, VPNAccountID: &entry.account,
			OwnerUserID: entry.account, PanelKey: panelKey, Protocol: "vless", RemoteCreatedAt: testPanelAccountVersion,
			StartsAt: now.Add(-48 * time.Hour).Unix(), ExpiresAt: expires, QuotaBytes: 1000, OrderID: entry.account + 1000,
			RequestID: entry.name, Source: subscriptionCommerce, TenantID: "shop", Status: subscriptionDelivered, CreateTime: now, UpdateTime: now}
		require.NoError(t, db.WithContext(shop).Omit("InboundAdopted", "InboundOrderMapping").Create(&cycle).Error)
	}
	for _, id := range []snowflake.ID{201, 202} {
		v := catalogVersion{ID: id, PlanID: id, Name: id.String(), VersionNo: 1, DurationDays: 30, QuotaBytes: 1000,
			TenantID: "shop", PublishedAt: &now, CreateTime: now, UpdateTime: now}
		require.NoError(t, db.WithContext(shop).Create(&v).Error)
	}
	pending := subscription{ID: 305, VersionID: 202, PlanID: 202, OwnerUserID: 105, OrderID: 1105, RequestID: "legacy-paid-retry",
		PanelKey: panelKey, Protocol: "vless", StartsAt: now.Add(48 * time.Hour).Unix(), ExpiresAt: now.Add(96 * time.Hour).Unix(),
		QuotaBytes: 1000, Source: subscriptionCommerce, TenantID: "shop", Status: subscriptionQueued, CreateTime: now, UpdateTime: now}
	require.NoError(t, db.WithContext(shop).Omit("InboundAdopted", "InboundOrderMapping").Create(&pending).Error)
	copyMigration(upgrade)
	_, err = migration.NewRunner(db, os.DirFS(staged)).Up(t.Context())
	require.NoError(t, err)
	ca := filepath.Join(t.TempDir(), "panel.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: mock.Certificate().Raw}), 0600))
	s := New(inventoryAccess(subscriptionFixtureAccess), nil, db)
	require.NoError(t, s.EnablePanelStore(config.PanelStoreConfig{
		KeyringJSON: `{"active":1,"keys":{"1":"` + base64.StdEncoding.EncodeToString(make([]byte, 32)) + `"}}`,
		CAFile:      ca, AllowedOrigins: []string{mock.URL}, Timeout: time.Second,
	}, true))
	t.Cleanup(s.ClosePanelStore)
	s.EnableAccountManagement(nil, "")
	s.EnableSubscriptions()
	panel, err := s.SavePanel(platform, &v1.SavePanelRequest{Key: panelKey, Name: panelKey, Origin: mock.URL,
		Username: panelKey, Password: panelKey + "-secret", Enabled: true, CreateProtocol: "vless"})
	require.NoError(t, err)
	require.NoError(t, subscriptionRows(shop, db).Where("id IN ?", []int{301, 302, 303, 304, 305}).Update("panel_id", panel.Id).Error)
	panelReq := &v1.PanelIDRequest{Id: panel.Id}
	catalog, err := s.RefreshPanelInbounds(platform, panelReq)
	require.NoError(t, err)
	node := catalog.Records[1]
	require.Equal(t, "United States", node.Tag)
	rollout := &v1.InboundRolloutRequest{PanelId: panel.Id, InboundId: node.Id, Revision: catalog.Revision, Action: "isolate",
		IngressIsolated: true, SubscriptionHostHidden: true}
	_, err = s.SetInboundRollout(platform, rollout)
	require.NoError(t, err)
	rollout.Action, rollout.ExternalAccountsChecked, rollout.ConnectivityChecked = "publish", true, true
	_, err = s.SetInboundRollout(platform, rollout)
	expectStatus(t, err, codes.FailedPrecondition)
	list := &v1.InboundReviewListRequest{PanelId: panel.Id, View: "accounts"}
	_, err = s.ListInboundReview(shop, list)
	expectStatus(t, err, codes.PermissionDenied)
	preview, err := s.ListInboundReview(platform, list)
	require.NoError(t, err)
	require.Len(t, preview.Records, 4)
	require.Equal(t, "adoptable", preview.Records[0].State)
	require.True(t, preview.Records[1].Frozen)
	require.Equal(t, "empty_inbounds", preview.Records[2].Reason)
	require.Equal(t, "expired", preview.Records[2].RemoteStatus)
	require.Equal(t, "remote_identity_mismatch", preview.Records[3].Reason)
	idempotent := func(index int, expected []string) *v1.InboundReviewRequest {
		row := preview.Records[index]
		return &v1.InboundReviewRequest{PanelId: panel.Id, Revision: catalog.Revision, AccountId: row.AccountId, VersionId: row.VersionId,
			CycleId: row.CycleId, TargetTags: expected, ObservedTags: row.ObservedTags, RequestId: row.Username + "-adoption"}
	}
	request := idempotent(0, []string{"Hong Kong"})
	mock.hideCreated.Store(true)
	first, err := s.ApplyInboundReview(platform, request)
	require.NoError(t, err)
	require.Equal(t, "pending", first.State)
	mock.hideCreated.Store(false)
	adopted, err := s.ApplyInboundReview(platform, request)
	require.NoError(t, err)
	require.Equal(t, first.Id, adopted.Id)
	require.Equal(t, "verified", adopted.State)
	replay, err := s.ApplyInboundReview(platform, request)
	require.NoError(t, err)
	require.Equal(t, adopted.Id, replay.Id)
	require.EqualValues(t, 1, mock.changes.Load())
	pro, err := s.ApplyInboundReview(platform, idempotent(1, []string{"Hong Kong", "United States"}))
	require.NoError(t, err)
	require.Equal(t, "verified", pro.State)
	var saved subscription
	require.NoError(t, subscriptionRows(shop, db).Where("id = 301").Take(&saved).Error)
	require.Equal(t, []string{"Hong Kong"}, saved.InboundTags)
	require.EqualValues(t, 201, saved.VersionID)
	require.EqualValues(t, 1101, saved.OrderID)
	require.EqualValues(t, 1000, saved.QuotaBytes)
	require.Equal(t, now.Add(24*time.Hour).Unix(), saved.ExpiresAt)
	// 未纳管的异常账户会阻止发布。测试将它们作为另行管理的记录移出本面板范围。
	_, err = s.SetInboundRollout(platform, rollout)
	expectStatus(t, err, codes.FailedPrecondition)
	require.NoError(t, db.WithContext(shop).Model(&accountBinding{}).Where("tenant_id = ? AND id IN ?", "shop", []int{103, 104}).Update("is_deleted", 1).Error)
	result, err := s.SetInboundRollout(platform, rollout)
	require.NoError(t, err)
	require.True(t, result.Records[1].Published)
	list.View = "orders"
	orders, err := s.ListInboundReview(platform, list)
	require.NoError(t, err)
	require.Len(t, orders.Records, 1)
	require.True(t, orders.Records[0].LegacyOrderMappingAllowed)
	orderRequest := &v1.InboundReviewRequest{PanelId: panel.Id, Revision: catalog.Revision, CycleId: 305, VersionId: 202,
		RequestId: "legacy-paid-mapping", TargetTags: []string{"United States"}}
	mapping, err := s.ApplyInboundReview(platform, orderRequest)
	require.NoError(t, err)
	require.Equal(t, "legacy_order_mapped", mapping.Reason)
	orderReplay, err := s.ApplyInboundReview(platform, orderRequest)
	require.NoError(t, err)
	require.Equal(t, mapping.RequestId, orderReplay.RequestId)
	var savedOrder subscription
	require.NoError(t, subscriptionRows(shop, db).Where("id = 305").Take(&savedOrder).Error)
	require.Equal(t, pending.RequestID, savedOrder.RequestID)
	require.Equal(t, pending.OrderID, savedOrder.OrderID)
	require.Equal(t, pending.ExpiresAt, savedOrder.ExpiresAt)
	require.Equal(t, pending.Status, savedOrder.Status)
	require.Equal(t, []string{"United States"}, savedOrder.InboundTags)
	currentVersion := catalogVersion{ID: 203, PlanID: 202, Name: "Published pro", VersionNo: 2, DurationDays: 30, QuotaBytes: 1000,
		TenantID: "shop", PublishedAt: &now, CreateTime: now, UpdateTime: now,
		InboundScope: &planInboundScope{PanelID: snowflake.ID(panel.Id), Protocol: "vless", Nodes: []planInboundNode{{ID: snowflake.ID(node.Id), Tag: node.Tag}}}}
	require.NoError(t, db.WithContext(shop).Create(&currentVersion).Error)
	mock.hideVPNNodes.Store(true)
	_, err = s.RefreshPanelInbounds(platform, panelReq)
	require.NoError(t, err)
	mock.hideVPNNodes.Store(false)
	returned, err := s.RefreshPanelInbounds(platform, panelReq)
	require.NoError(t, err)
	require.True(t, returned.Records[1].Reappeared)
	require.False(t, returned.Records[1].Published)
	require.NotEqual(t, catalog.Revision, returned.Revision)
	list.View = "versions"
	versions, err := s.ListInboundReview(platform, list)
	require.NoError(t, err)
	require.Len(t, versions.Records, 1)
	require.EqualValues(t, 203, versions.Records[0].VersionId)
	require.Equal(t, "target_unavailable", versions.Records[0].Reason)
	list.View = "history"
	history, err := s.ListInboundReview(platform, list)
	require.NoError(t, err)
	require.Len(t, history.Records, 2)
}
