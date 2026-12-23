//go:build integration

// Package server 验证 PostgreSQL 基线上的 VPN 业务和履约。
package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/migration"
	"github.com/go-blade/pkg/migration/testkit"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"gorm.io/gorm"
)

// TestPostgreSQLVPN 覆盖版本化数据库中的面板、订阅、跨租户授权和履约恢复。
func TestPostgreSQLVPN(t *testing.T) {
	for _, tc := range []struct {
		name string
		test func(*testing.T, *gorm.DB)
	}{
		{"套餐目录", runVPNCatalog},
		{"账户绑定", runInventoryBindings},
		{"面板凭据", testPanelStore},
		{"面板入站目录", testPanelInboundCatalog},
		{"面板绑定回填", exercisePostgreSQLPanelBackfill},
		{"账户操作恢复", testManagedAccountOperations},
		{"跨面板并发与租户占位", exercisePostgreSQLConcurrentSlots},
		{"订阅占位", func(t *testing.T, db *gorm.DB) {
			access := inventoryAccess(subscriptionFixtureAccess)
			plan := bindingTestPlan(t, fixtureIdentity(t, "shop", 7), New(access, nil, db), "subscription-plan", "")
			exerciseVPNSubscriptions(t, db, plan)
		}},
		{"运营发放", exerciseVPNOperatorGrantSwitch},
		{"通用履约", exerciseVPNFulfillmentContract},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.test(t, newVPNPostgreSQLDB(t))
		})
	}
}

// TestPostgreSQLVPNPanelInboundCatalogUpgrade 验证面板存量升级与空库初始化的目录结构一致。
func TestPostgreSQLVPNPanelInboundCatalogUpgrade(t *testing.T) {
	const version = "000040_vpn_panel_inbound_catalog.up.sql"
	source := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	staged := t.TempDir()
	files, err := filepath.Glob(filepath.Join(source, "*.up.sql"))
	require.NoError(t, err)
	copyMigration := func(path string) {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staged, filepath.Base(path)), data, 0600))
	}
	for _, path := range files {
		if filepath.Base(path) < version {
			copyMigration(path)
		}
	}
	upgraded := testkit.PostgreSQLDatabase(t, staged)
	require.NoError(t, upgraded.Exec(`INSERT INTO blade_vpn_panel
		(id, panel_key, name, origin, admin_username, admin_password, revision, create_time, update_time, status)
		VALUES (125, 'old-panel', 'old-panel', 'https://example.test', 'test', 'test', 3, now(), now(), 1)`).Error)
	copyMigration(filepath.Join(source, version))
	_, err = migration.NewRunner(upgraded, os.DirFS(staged)).Up(t.Context())
	require.NoError(t, err)
	old, err := loadPanel(t.Context(), upgraded, 125, "", false)
	require.NoError(t, err)
	require.EqualValues(t, 3, old.Revision)
	require.Nil(t, old.InboundSyncedAt)
	require.Nil(t, old.InboundAttemptedAt)
	require.False(t, old.InboundSyncOK)
	const scopeVersion = "000041_vpn_plan_inbound_scope.up.sql"
	legacyCtx := tenant.WithTenant(t.Context(), "legacy")
	now := time.Now().UTC()
	require.NoError(t, upgraded.WithContext(legacyCtx).Omit("InboundScope").Create(&catalogVersion{
		ID: 501, PlanID: 500, VersionNo: 1, Name: "历史版本", DurationDays: 30, QuotaBytes: 1000,
		TenantID: "legacy", PublishedAt: &now, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, upgraded.WithContext(legacyCtx).Omit("InboundTags", "InboundAdopted", "InboundOrderMapping").Create(&subscription{
		ID: 502, VersionID: 501, OwnerUserID: 503, RequestID: "legacy-pending", Source: subscriptionOperator,
		TenantID: "legacy", Status: subscriptionQueued, CreateTime: now, UpdateTime: now,
	}).Error)
	copyMigration(filepath.Join(source, scopeVersion))
	_, err = migration.NewRunner(upgraded, os.DirFS(staged)).Up(t.Context())
	require.NoError(t, err)
	var versionRow catalogVersion
	require.NoError(t, upgraded.WithContext(legacyCtx).First(&versionRow, 501).Error)
	require.Nil(t, versionRow.InboundScope)
	var pending subscription
	require.NoError(t, subscriptionRows(legacyCtx, upgraded).First(&pending, 502).Error)
	require.Nil(t, pending.InboundTags)
	require.Equal(t, subscriptionQueued, pending.Status)

	fresh := testkit.PostgreSQLDatabase(t, staged)
	const schema = `SELECT concat_ws('|', table_name, ordinal_position, column_name, data_type, is_nullable,
		column_default, collation_name, character_maximum_length, datetime_precision) AS definition
		FROM information_schema.columns WHERE table_schema = 'public'
		AND table_name IN ('blade_vpn_panel', 'blade_vpn_panel_inbound', 'blade_vpn_plan_version', 'blade_vpn_subscription')
		ORDER BY table_name, ordinal_position`
	var upgradeSchema, freshSchema []string
	require.NoError(t, upgraded.Raw(schema).Scan(&upgradeSchema).Error)
	require.NoError(t, fresh.Raw(schema).Scan(&freshSchema).Error)
	require.NotEmpty(t, upgradeSchema)
	require.Equal(t, freshSchema, upgradeSchema)
	require.True(t, upgraded.Migrator().HasIndex(&panelInbound{}, "uk_vpn_panel_inbound_identity"))
}

// TestPostgreSQLVPNAccountOwnershipUpgrade 验证存量回填、历史保留和重复归属的事务性拒绝。
func TestPostgreSQLVPNAccountOwnershipUpgrade(t *testing.T) {
	source := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	staged := t.TempDir()
	copyMigration := func(name string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(source, name))
		checkErr(t, err)
		checkErr(t, os.WriteFile(filepath.Join(staged, name), data, 0600))
	}
	for _, name := range []string{"000001_base_schema.up.sql", "000002_reference_seed.up.sql", "000003_dict_value_en.up.sql"} {
		copyMigration(name)
	}
	db := testkit.PostgreSQLDatabase(t, staged)
	ctx := tenant.WithTenant(t.Context(), "shop")
	const insertAccount = `INSERT INTO blade_vpn_account
		(id,panel_key,username,remote_created_at,owner_user_id,tenant_id,create_time,update_time)
		VALUES (?, ?, ?, '2026-11-20T01:02:03Z', 22, 'shop', now(), now())`
	checkErr(t, db.WithContext(ctx).Exec(insertAccount, 100, "hk", "old-user").Error)
	checkErr(t, db.WithContext(ctx).Exec(insertAccount, 101, "sg", "other-user").Error)
	checkErr(t, db.WithContext(ctx).Exec(`INSERT INTO blade_vpn_subscription
		(id,source,request_id,owner_user_id,version_id,tenant_id,create_user,status,create_time,update_time)
		VALUES (100,'operator','legacy-subscription',22,19,'shop',7,5,now(),now())`).Error)
	copyMigration("000004_vpn_account_ownership.up.sql")
	runner := migration.NewRunner(db, os.DirFS(staged))
	if _, err := runner.Up(ctx); err == nil || !strings.Contains(err.Error(), "Conflicting VPN account bindings") {
		t.Fatalf("重复归属未阻止存量升级 %v", err)
	}
	if db.Migrator().HasColumn(&subscription{}, "vpn_account_id") {
		t.Fatal("失败迁移部分提交")
	}
	checkErr(t, db.WithContext(ctx).Exec("UPDATE blade_vpn_account SET is_deleted = 1 WHERE tenant_id = 'shop' AND id = 101").Error)
	_, err := runner.Up(ctx)
	checkErr(t, err)
	var saved subscription
	checkErr(t, subscriptionRows(ctx, db).Where("id = 100").Take(&saved).Error)
	if saved.VPNAccountID == nil || *saved.VPNAccountID != 100 || saved.UsageBaseline != 0 {
		t.Fatalf("历史订阅没有回填到其原账户 %v", saved.VPNAccountID)
	}
	if err := db.WithContext(ctx).Exec(insertAccount, 102, "sg", "new-user").Error; database.ClassifyError(err) != database.ErrorDuplicateKey {
		t.Fatalf("不同面板仍可为同一归属新增账户 %v", err)
	}
	_, err = runner.Up(ctx)
	checkErr(t, err)
}

func newVPNPostgreSQLDB(t *testing.T) *gorm.DB {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "..", "deploy", "sql", "postgresql", "migrations")
	return testkit.PostgreSQLDatabase(t, dir)
}

func exercisePostgreSQLConcurrentSlots(t *testing.T, db *gorm.DB) {
	shop := fixtureIdentity(t, "shop", 7)
	other := fixtureIdentity(t, "other", 7)
	admin := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	first, second := bindingFixtureServer(db), bindingFixtureServer(db)
	for _, replica := range []*Server{first, second} {
		replica.access = inventoryAccess(subscriptionFixtureAccess)
		replica.EnableAccountManagement(nil, "")
		replica.EnableSubscriptions()
		replica.SetRuntimeSettings(defaultOperatorGrantReader{})
	}
	hk, err := first.SavePanel(admin, &v1.SavePanelRequest{
		Key: "hk", Name: "HK", Origin: "https://hk.example.test", Enabled: true,
		Username: "fixture", Password: "secret", CreateProtocol: "vless",
	})
	checkErr(t, err)
	east, err := first.SavePanel(admin, &v1.SavePanelRequest{
		Key: "east", Name: "East", Origin: "https://east.example.test", Enabled: true,
		Username: "fixture", Password: "secret", CreateProtocol: "trojan",
	})
	checkErr(t, err)
	plans := []*v1.PlanView{
		bindingTestPlan(t, shop, first, "shop-hk", ""),
		bindingTestPlan(t, shop, first, "shop-east", ""),
		bindingTestPlan(t, other, first, "shop-hk", ""),
	}
	panels := []int64{hk.Id, east.Id, hk.Id}
	for i, plan := range plans {
		tid := []string{"shop", "shop", "other"}[i]
		_, err := first.SetPanelPlanBinding(admin, &v1.SetPanelPlanBindingRequest{
			PanelId: panels[i], TenantId: tid, PlanId: plan.Id, Enabled: true,
		})
		checkErr(t, err)
	}
	type grantResult struct {
		requestID string
		view      *v1.SubscriptionView
		err       error
	}
	start, results := make(chan struct{}), make(chan grantResult, 8)
	for i := range cap(results) {
		replica := []*Server{first, second}[i%2]
		req := &v1.GrantSubscriptionRequest{
			RequestId: fmt.Sprintf("concurrent-grant-%d", i), OwnerUserId: 22,
			VersionId: plans[i%2].GetPublished().Id, PanelId: panels[i%2],
		}
		go func() {
			<-start
			view, err := replica.GrantSubscription(shop, req)
			results <- grantResult{req.RequestId, view, err}
		}()
	}
	close(start)
	var accepted []grantResult
	for range cap(results) {
		result := <-results
		if result.err != nil {
			expectStatus(t, result.err, codes.FailedPrecondition)
			continue
		}
		accepted = append(accepted, result)
	}
	if len(accepted) != 1 || accepted[0].view.GetState() != "processing" {
		t.Fatalf("跨面板并发应只受理一次，实际 %v", accepted)
	}
	req := &v1.GrantSubscriptionRequest{RequestId: accepted[0].requestID, OwnerUserId: 22,
		VersionId: plans[2].GetPublished().Id, PanelId: panels[2]}
	foreign, err := first.GrantSubscription(other, req)
	checkErr(t, err)
	if foreign.GetId() == accepted[0].view.GetId() {
		t.Fatal("不同租户使用了同一个订阅占位")
	}
	req.RequestId = strings.ToUpper(req.RequestId)
	req.OwnerUserId = 23
	differentKey, err := first.GrantSubscription(other, req)
	checkErr(t, err)
	if differentKey.GetId() == foreign.GetId() {
		t.Fatal("只改变请求键大小写后错误回放了原订阅")
	}
}

func exercisePostgreSQLPanelBackfill(t *testing.T, db *gorm.DB) {
	writer := fixtureIdentity(t, "shop", 7)
	other := fixtureIdentity(t, "other", 7)
	admin := fixtureIdentity(t, tenant.DefaultTenantID, 7)
	server := bindingFixtureServer(db)
	legacy := bindingTestPlan(t, writer, server, "legacy-plan", panelKey)
	otherPlan := bindingTestPlan(t, other, server, "legacy-plan", panelKey)
	independent := bindingTestPlan(t, writer, server, "new-plan", "")
	hk, err := server.SavePanel(admin, &v1.SavePanelRequest{
		Key: panelKey, Name: "HK", Origin: "https://hk.example.test", Enabled: true,
		Username: "fixture", Password: "secret", CreateProtocol: "vless",
	})
	checkErr(t, err)
	assertProvisioningPanels(t, writer, server, legacy.GetPublished().Id, legacy.Id, panelKey)
	assertProvisioningPanels(t, other, server, otherPlan.GetPublished().Id, otherPlan.Id, panelKey)
	assertProvisioningPanels(t, writer, server, independent.GetPublished().Id, independent.Id)
	_, err = server.SetPanelPlanBinding(admin, &v1.SetPanelPlanBindingRequest{
		PanelId: hk.Id, TenantId: "shop", PlanId: otherPlan.Id, Enabled: true,
	})
	expectStatus(t, err, codes.NotFound)
	_, err = server.ListPanelPlanBindings(other, &v1.PanelTenantPageRequest{PanelId: hk.Id, TenantId: "shop"})
	expectStatus(t, err, codes.PermissionDenied)

	set := &v1.SetPanelPlanBindingRequest{PanelId: hk.Id, TenantId: "shop", PlanId: legacy.Id}
	_, err = server.SetPanelPlanBinding(admin, set)
	checkErr(t, err)
	checkErr(t, backfillHKPanelPlans(admin, db, snowflake.ID(hk.Id)))
	page := &v1.PanelTenantPageRequest{PanelId: hk.Id, TenantId: "shop"}
	list, err := server.ListPanelPlanBindings(admin, page)
	checkErr(t, err)
	if list.GetTotal() != 1 || list.GetRecords()[0].GetEnabled() || list.GetRecords()[0].GetDefaultForNew() {
		t.Fatalf("重复回填修改了已停用绑定 %v", list)
	}
	enabled := true
	set.Enabled, set.DefaultForNew = true, &enabled
	_, err = server.SetPanelPlanBinding(admin, set)
	checkErr(t, err)
	list, err = server.ListPanelPlanBindings(admin, page)
	checkErr(t, err)
	if list.GetTotal() != 1 || !list.GetRecords()[0].GetDefaultForNew() {
		t.Fatalf("默认面板投影异常 %v", list)
	}
}
