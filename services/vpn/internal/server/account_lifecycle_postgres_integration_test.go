//go:build integration

package server

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	fv1 "github.com/go-blade/api/proto/fulfillment/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/fulfillment"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
)

// TestPostgreSQLVPNAccountFreezeRevokeDelete 在真实 PostgreSQL 18 上验证 000039 迁移、冻结解冻、链接吊销与受控删除释放占位。
func TestPostgreSQLVPNAccountFreezeRevokeDelete(t *testing.T) {
	db := newVPNPostgreSQLDB(t)

	// 1. 校验 000039 迁移与结构红线（0 外键、0 CHECK、0 触发器、0 GENERATED STORED）。
	var migCount int64
	require.NoError(t, db.Raw("SELECT count(*) FROM blade_postgresql_schema_migrations WHERE version = '000039'").Scan(&migCount).Error)
	require.EqualValues(t, 1, migCount)

	var idxCount int64
	require.NoError(t, db.Raw(`
		SELECT count(*)
		FROM pg_catalog.pg_indexes
		WHERE schemaname = current_schema() AND tablename = 'blade_vpn_account' AND indexname = 'idx_vpn_account_frozen'`).Scan(&idxCount).Error)
	require.EqualValues(t, 1, idxCount)

	var menuCount int64
	require.NoError(t, db.Raw(`
		SELECT count(*)
		FROM blade_menu
		WHERE id = 1123598815738681530 AND code = 'vpn_account_delete' AND action = 'vpn:account:delete' AND is_deleted = 0`).Scan(&menuCount).Error)
	require.EqualValues(t, 1, menuCount)

	var redline struct {
		Constraints int64 `gorm:"column:constraints"`
		Triggers    int64 `gorm:"column:triggers"`
		Generated   int64 `gorm:"column:generated"`
	}
	require.NoError(t, db.Raw(`
		SELECT
			(SELECT count(*) FROM pg_catalog.pg_constraint k
			 JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
			 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname = current_schema() AND k.contype IN ('f', 'c')) AS constraints,
			(SELECT count(*) FROM pg_catalog.pg_trigger t
			 JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
			 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname = current_schema() AND NOT t.tgisinternal) AS triggers,
			(SELECT count(*) FROM pg_catalog.pg_attribute a
			 JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
			 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname = current_schema() AND a.attgenerated <> '') AS generated`).Scan(&redline).Error)
	require.Zero(t, redline.Constraints)
	require.Zero(t, redline.Triggers)
	require.Zero(t, redline.Generated)

	// 2. 装配 PanelStore + Mock Marzban 面板，验证冻结/筛选/吊销/删除/重建与 DeletePanel 解锁。
	panel := newLifecycleMockPanel(t)
	_, rds := newTestMiniRedis(t)
	keyBytes := bytes.Repeat([]byte{5}, 32)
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

	srv := NewServer(lifecycleAccessStub{}, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(st)

	adminCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 1)
	savedPanel, err := srv.SavePanel(adminCtx, &v1.SavePanelRequest{
		Key:            "sg",
		Name:           "SG PG Panel",
		Origin:         panel.server.URL,
		Username:       "panel-admin",
		Password:       "panel-secret",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)

	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 22)
	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	past := now.Add(-24 * time.Hour).Unix()
	limit := int64(10 << 30)

	acct := accountBinding{
		ID: 8801, PanelKey: "sg", Username: "bladevpn_8801", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_8801", CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 100, DataLimit: &limit, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/pg-8801-v0",
	})

	sub := subscription{
		ID: 8811, Source: subscriptionOperator, RequestID: "pg-sub-8811", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt, PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg",
		VersionID: 1, DurationDays: 30, QuotaBytes: limit, StartsAt: now.Add(-time.Hour).Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&sub).Error)

	// 冻结 + ListAccounts status="frozen"
	opFreeze, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "pg-freeze-req-00001", Action: "state", AccountId: acct.ID.Int64(),
		Enabled: new(false), Reason: "PG 冻结验证",
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opFreeze.GetState())

	listed, err := srv.ListAccounts(ctx, &v1.ListAccountsRequest{Current: 1, Size: 10, Status: "frozen"})
	require.NoError(t, err)
	require.EqualValues(t, 1, listed.GetTotal())
	require.True(t, listed.GetRecords()[0].GetFrozen())
	require.Equal(t, "PG 冻结验证", listed.GetRecords()[0].GetFreezeReason())

	// 有效订阅存在且 force=false 时 DeleteAccount 要求强确认 (48604)。
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteConfirmationRequired)

	// 订阅过期后 DeleteAccount 成功并释放 uk_vpn_account_owner 槽位。
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", sub.ID).
		Updates(map[string]any{"expires_at": past, "service_expires_at": past}).Error)

	delResp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64()})
	require.NoError(t, err)
	require.True(t, delResp.GetDeleted())
	require.Equal(t, "deleted", delResp.GetRemoteStatus())

	// 同一 owner_user_id + panel_key 可立即重新绑定新账户（uk_vpn_account_owner 已释放）。
	recreated := accountBinding{
		ID: 8802, PanelKey: "sg", Username: "bladevpn_8802", RemoteCreatedAt: "2026-12-02T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&recreated).Error)
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_8802", CreatedAt: recreated.RemoteCreatedAt, Status: "active",
		UsedTraffic: 0, DataLimit: &limit, Expire: &future,
		SubscriptionURL: "https://panel.example.invalid/sub/pg-8802-v0",
	})

	// 吊销新账户订阅链接 + 用户自助重置 24h 3 次限流（含面板 503 退还次数，第 4 次返 48603）+ 过期解冻复购激活 + 幽灵清理。
	_, err = srv.RevokeAccountSubscription(ctx, &v1.RevokeAccountSubscriptionRequest{AccountId: recreated.ID.Int64()})
	require.NoError(t, err)

	subRecreated := subscription{
		ID: 8812, Source: subscriptionOperator, RequestID: "pg-sub-8812", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &recreated.ID, RemoteCreatedAt: recreated.RemoteCreatedAt, PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg",
		VersionID: 1, DurationDays: 30, QuotaBytes: limit, StartsAt: now.Add(-time.Hour).Unix(), ExpiresAt: future, ServiceExpiresAt: future,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&subRecreated).Error)

	panel.failRevokeStatus.Store(http.StatusServiceUnavailable)
	_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
	require.Error(t, err)
	panel.failRevokeStatus.Store(0)

	for range 3 {
		_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
		require.NoError(t, err)
	}
	_, err = srv.RevokeMySubscriptionLink(ctx, &v1.RevokeMySubscriptionLinkRequest{})
	assertBizCode(t, err, xerr.VPNLinkRevokeRateLimited)

	// 过期账户冻结 -> 解冻（expired_or_limited，远端保持 disabled）-> 复购/代发重新激活远端 active。
	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", subRecreated.ID).
		Updates(map[string]any{"expires_at": past, "service_expires_at": past, "holds_slot": subscriptionSlotFree}).Error)
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_8802", CreatedAt: recreated.RemoteCreatedAt, Status: "disabled",
		UsedTraffic: 512, DataLimit: &limit, Expire: &past,
		SubscriptionURL: "https://panel.example.invalid/sub/pg-8802-v4",
	})
	opFreezeExpired, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "pg-freeze-exp-0001", Action: "state", AccountId: recreated.ID.Int64(),
		Enabled: new(false), Reason: "PG 过期冻结",
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opFreezeExpired.GetState())
	panel.clearPuts()

	opUnfreezeExpired, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "pg-unfreeze-exp-001", Action: "state", AccountId: recreated.ID.Int64(), Enabled: new(true),
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opUnfreezeExpired.GetState())
	require.Equal(t, "expired_or_limited", opUnfreezeExpired.GetReason())
	require.Empty(t, panel.clearPuts())

	opPanel, opWriter, err := srv.operationPanel(ctx, "sg")
	require.NoError(t, err)
	regrant := subscription{
		ID: 8813, Source: subscriptionOperator, RequestID: "pg-sub-8813", OwnerUserID: 22, OwnerDeptID: 12,
		VPNAccountID: &recreated.ID, PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg",
		VersionID: 1, DurationDays: 30, QuotaBytes: limit * 2, StartsAt: now.Unix(), ExpiresAt: future + 30*86400,
		Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&regrant).Error)
	srv.dispatchSubscriptionToAccount(ctx, regrant, opPanel, opWriter)
	var savedRegrant subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", regrant.ID).Take(&savedRegrant).Error)
	require.Equal(t, subscriptionDelivered, savedRegrant.Status)
	regrantSnap, err := opPanel.Account(ctx, recreated.Username)
	require.NoError(t, err)
	require.Equal(t, "active", regrantSnap.Status)

	require.NoError(t, db.WithContext(database.WithDataScope(ctx, database.DataScope{Type: database.DataScopeAll})).
		Model(&subscription{}).Where("id = ?", regrant.ID).
		Updates(map[string]any{"expires_at": past, "service_expires_at": past}).Error)
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: recreated.ID.Int64()})
	require.NoError(t, err)

	// 幽灵清理 identity_mismatch_skipped：远端 created_at 不一致时 0 次 DELETE 请求。
	ghostAcct := accountBinding{
		ID: 8803, PanelKey: "sg", Username: "bladevpn_8803", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 23, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&ghostAcct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: "bladevpn_8803", CreatedAt: "2026-12-10T00:00:00Z", Status: "active",
		UsedTraffic: 0, DataLimit: &limit, Expire: &future,
	})
	deleteHitsBefore := panel.deleteHits.Load()
	ghostResp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: ghostAcct.ID.Int64()})
	require.NoError(t, err)
	require.True(t, ghostResp.GetDeleted())
	require.True(t, ghostResp.GetGhostCleaned())
	require.Equal(t, "identity_mismatch_skipped", ghostResp.GetRemoteStatus())
	require.Equal(t, deleteHitsBefore, panel.deleteHits.Load())

	panelView, err := srv.GetPanel(adminCtx, &v1.PanelIDRequest{Id: savedPanel.GetId()})
	require.NoError(t, err)
	_, err = srv.DeletePanel(adminCtx, &v1.PanelRevisionRequest{Id: savedPanel.GetId(), Revision: panelView.GetRevision()})
	require.NoError(t, err)
}

// TestPostgreSQLVPNAccountUnifiedEditAndForceDelete 在真实 PostgreSQL 18 上验证 BE-03 §2.4：
// 分级强删（48604 -> force=true 三阶段收尾）、CancelFulfillment 拒退、DeletePanel 解锁、删后重购新建以及统一编辑+漂移校准+ResetAccountUsage。
func TestPostgreSQLVPNAccountUnifiedEditAndForceDelete(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	panel := newUnifiedEditPanel(t)
	_, rds := newTestMiniRedis(t)
	keyBytes := bytes.Repeat([]byte{6}, 32)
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

	srv := NewServer(lifecycleAccessStub{}, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(st)

	const tid = "shop"
	adminCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 1)
	ctx := testAuthCtx(t.Context(), tid, 22)

	savedPanel, err := srv.SavePanel(adminCtx, &v1.SavePanelRequest{
		Key:            "sg",
		Name:           "SG PG Unified",
		Origin:         panel.server.URL,
		Username:       "panel-admin",
		Password:       "panel-secret",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)

	// 准备套餐与版本并绑定面板，用于验证删后重购/重发新订阅。
	planResp, err := srv.CreatePlan(ctx, &v1.CreatePlanRequest{
		Code:  "pg_force_del_plan",
		Terms: &v1.PlanTerms{Name: "PG Plan", DurationDays: 30, QuotaBytes: 10 << 30, PoolKey: "", Tier: 1},
	})
	require.NoError(t, err)
	pubPlan, err := publishLegacyPlanFixture(srv, ctx, &v1.PlanRevisionRequest{Id: planResp.GetId(), Revision: planResp.GetRevision()})
	require.NoError(t, err)
	versionID := pubPlan.GetPublished().GetId()
	_, err = srv.SetPanelPlanBinding(adminCtx, &v1.SetPanelPlanBindingRequest{
		PanelId: savedPanel.GetId(), TenantId: tid, PlanId: pubPlan.GetId(), Enabled: true, DefaultForNew: new(true),
	})
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Second)
	t0 := now.Add(-5 * 24 * time.Hour).Unix()
	t1 := now.Add(25 * 24 * time.Hour).Unix()
	t2 := now.Add(55 * 24 * time.Hour).Unix()
	t3 := now.Add(85 * 24 * time.Hour).Unix()
	t4 := now.Add(115 * 24 * time.Hour).Unix()
	limit := int64(10 << 30)

	// 1. 构建账户 + 主订阅 + 2 段续费 + 1 段未来预约降档（远端时间故意漂移 -7200s）。
	acct := accountBinding{
		ID: 9101, PanelKey: "sg", Username: "staratlas-pg9101", RemoteCreatedAt: "2026-12-01T00:00:00Z",
		OwnerUserID: 22, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "active",
		UsedTraffic: 2048, DataLimit: &limit, Expire: new(t3 - 7200), ResetStrategy: "no_reset",
		SubscriptionURL: "https://panel.example.invalid/sub/pg-9101-v1",
	})

	commCtx := tenant.WithTenant(t.Context(), tid)
	rootID := snowflake.ID(9201)
	r1Next := time.Unix(t1, 0).UTC()
	r2Next := time.Unix(t2, 0).UTC()
	dNext := time.Unix(t3, 0).UTC()
	require.NoError(t, db.WithContext(commCtx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "pg-fulfill-root-9201", OrderID: 9901,
		OwnerUserID: 22, OwnerDeptID: 12, VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt,
		PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg", PlanID: snowflake.ID(pubPlan.GetId()), VersionID: snowflake.ID(versionID),
		DurationDays: 30, QuotaBytes: limit, UsageBaseline: 1024, StartsAt: t0, ExpiresAt: t1, ServiceExpiresAt: t3,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotHeld, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(commCtx).Create(&subscription{
		ID: 9202, Source: subscriptionCommerce, RequestID: "pg-fulfill-ren-9202", OrderID: 9902,
		OwnerUserID: 22, OwnerDeptID: 12, VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt,
		PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg", PlanID: snowflake.ID(pubPlan.GetId()), VersionID: snowflake.ID(versionID),
		DurationDays: 30, QuotaBytes: limit, StartsAt: t1, ExpiresAt: t2, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, TrafficNextAttempt: &r1Next, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(commCtx).Create(&subscription{
		ID: 9203, Source: subscriptionCommerce, RequestID: "pg-fulfill-ren-9203", OrderID: 9903,
		OwnerUserID: 22, OwnerDeptID: 12, VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt,
		PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg", PlanID: snowflake.ID(pubPlan.GetId()), VersionID: snowflake.ID(versionID),
		DurationDays: 30, QuotaBytes: limit, StartsAt: t2, ExpiresAt: t3, RenewalSubscriptionID: &rootID,
		TrafficState: trafficPending, TrafficNextAttempt: &r2Next, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: 9204, Source: subscriptionOperator, RequestID: "pg-fulfill-down-9204",
		OwnerUserID: 22, OwnerDeptID: 12, VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt,
		PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg", PlanID: snowflake.ID(pubPlan.GetId()), VersionID: snowflake.ID(versionID),
		DurationDays: 30, QuotaBytes: limit / 2, StartsAt: t3, ExpiresAt: t4, ChangeType: "downgrade",
		NextAttempt: &dNext, Status: subscriptionQueued, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	// 用例 4：GetAccount 检出漂移 -> 统一 update 扩容+顺移+漂移校准 -> ResetAccountUsage 清零。
	detailBefore, err := srv.GetAccount(ctx, &v1.AccountIDRequest{Id: acct.ID.Int64()})
	require.NoError(t, err)
	require.True(t, detailBefore.GetLifecycle().GetExpiryDrifted())
	require.Equal(t, int32(2), detailBefore.GetLifecycle().GetPendingRenewalCount())
	require.True(t, detailBefore.GetLifecycle().GetHasScheduledDowngrade())

	newLimit := int64(20 << 30)
	shiftDelta := int64(2 * 86400)
	shiftedExpiry := t3 + shiftDelta
	opUpd, err := srv.SubmitAccountChange(ctx, &v1.AccountChangeRequest{
		RequestId: "pg-unified-upd-0001", Action: "update", AccountId: acct.ID.Int64(),
		QuotaBytes: &newLimit, ExpiresAt: &shiftedExpiry,
	})
	require.NoError(t, err)
	require.Equal(t, "configured", opUpd.GetState())

	detailAfterUpd, err := srv.GetAccount(ctx, &v1.AccountIDRequest{Id: acct.ID.Int64()})
	require.NoError(t, err)
	require.False(t, detailAfterUpd.GetLifecycle().GetExpiryDrifted())
	require.Equal(t, shiftedExpiry, detailAfterUpd.GetLifecycle().GetLocalServiceExpiresAt())

	resetView, err := srv.ResetAccountUsage(ctx, &v1.ResetAccountUsageRequest{AccountId: acct.ID.Int64()})
	require.NoError(t, err)
	require.Equal(t, int64(0), resetView.GetSnapshot().GetUsedBytes())
	var rootAfterReset subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", rootID).Take(&rootAfterReset).Error)
	require.Equal(t, int64(0), rootAfterReset.UsageBaseline)
	require.Equal(t, newLimit, rootAfterReset.QuotaBytes)

	// 用例 1：force=false 阻断 48604，force=true 三阶段收尾。
	_, err = srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64()})
	assertBizCode(t, err, xerr.VPNAccountDeleteConfirmationRequired)

	delResp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64(), Force: true})
	require.NoError(t, err)
	require.True(t, delResp.GetDeleted())
	require.Equal(t, "deleted", delResp.GetRemoteStatus())
	require.EqualValues(t, 4, delResp.GetTerminatedSubscriptions())
	require.EqualValues(t, 1, panel.deleteCount.Load())

	var deletedAcct accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", acct.ID).Take(&deletedAcct).Error)
	require.Equal(t, int16(1), deletedAcct.IsDeleted)

	for _, sid := range []int64{9201, 9202, 9203, 9204} {
		var sub subscription
		require.NoError(t, db.WithContext(ctx).Where("id = ?", sid).Take(&sub).Error)
		require.Equal(t, cancelCancelled, sub.CancelState)
		require.Equal(t, "admin_account_deleted", sub.CancelReason)
		require.Equal(t, subscriptionSlotFree, sub.HoldsSlot)
		if sid == 9204 {
			require.Equal(t, subscriptionRejected, sub.Status)
		}
	}

	// Worker 执行应零报错。
	_, trafficErr := srv.processDueTraffic(ctx)
	require.NoError(t, trafficErr)
	_, subErr := srv.processDueSubscriptions(ctx)
	require.NoError(t, subErr)

	// 用例 3：CancelFulfillment 对 admin_account_deleted 返回 Rejected(account_deleted)，CancelMyPendingDowngrade 拒退。
	backend := &fulfillmentBackend{
		vpn:    srv,
		buyers: lifecycleBuyerStub{tenantID: tid},
	}
	cancelRes, err := backend.CancelFulfillment(tenant.WithTenant(t.Context(), tid), &fv1.CancelFulfillmentRequest{
		FulfillmentId: "pg-fulfill-ren-9202",
		OrderId:       "9902",
		BuyerId:       "22",
		Reason:        "buyer_cancelled",
	})
	require.NoError(t, err)
	require.Equal(t, fulfillment.CancelStatusRejected, cancelRes.GetStatus())
	require.Equal(t, "account_deleted", cancelRes.GetFailureCode())

	_, err = srv.CancelMyPendingDowngrade(ctx, &v1.CancelMyDowngradeRequest{Id: 9204})
	require.Error(t, err)

	// 用例 2：删后同一 owner_user_id 再次运营发放新订阅，驱动 Worker 完成建号交付并在远端/PG 校验后强删解锁面板。
	granted, err := srv.GrantSubscription(ctx, &v1.GrantSubscriptionRequest{
		RequestId: "pg-regrant-after-del-1", OwnerUserId: 22, VersionId: versionID, PanelId: savedPanel.GetId(),
	})
	require.NoError(t, err)
	for range 4 {
		worked, procErr := srv.processDueSubscriptions(ctx)
		require.NoError(t, procErr)
		if !worked {
			break
		}
	}
	var regrantSub subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", granted.GetId()).Take(&regrantSub).Error)
	require.Equal(t, subscriptionDelivered, regrantSub.Status)
	expectedNewUsername := managedUsername(regrantSub.ID)
	require.True(t, strings.HasPrefix(expectedNewUsername, "staratlas-"))

	var regrantAcct accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ? AND is_deleted = 0", regrantSub.ID).Take(&regrantAcct).Error)
	require.Equal(t, expectedNewUsername, regrantAcct.Username)

	opPanel, _, err := srv.operationPanel(ctx, "sg")
	require.NoError(t, err)
	createdRemote, err := opPanel.Account(ctx, expectedNewUsername)
	require.NoError(t, err)
	require.Equal(t, expectedNewUsername, createdRemote.Username)

	delRegrantResp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: regrantAcct.ID.Int64(), Force: true})
	require.NoError(t, err)
	require.True(t, delRegrantResp.GetDeleted())
	require.Equal(t, "deleted", delRegrantResp.GetRemoteStatus())
	require.EqualValues(t, 1, delRegrantResp.GetTerminatedSubscriptions())

	var deletedRegrantAcct accountBinding
	require.NoError(t, db.WithContext(ctx).Where("id = ?", regrantAcct.ID).Take(&deletedRegrantAcct).Error)
	require.Equal(t, int16(1), deletedRegrantAcct.IsDeleted)
	_, err = opPanel.Account(ctx, expectedNewUsername)
	require.True(t, errors.Is(err, marzban.ErrNotFound), "期望远端新账户已被删除，got err=%v", err)

	_, err = srv.SetPanelPlanBinding(adminCtx, &v1.SetPanelPlanBindingRequest{
		PanelId: savedPanel.GetId(), TenantId: tid, PlanId: pubPlan.GetId(), Enabled: false,
	})
	require.NoError(t, err)
	panelView, err := srv.GetPanel(adminCtx, &v1.PanelIDRequest{Id: savedPanel.GetId()})
	require.NoError(t, err)
	_, err = srv.DeletePanel(adminCtx, &v1.PanelRevisionRequest{Id: savedPanel.GetId(), Revision: panelView.GetRevision()})
	require.NoError(t, err)
}

// TestPostgreSQLVPNDeleteAccountWithExpiredHistoricalRenewal 在真实 PostgreSQL 18 上验证：
// 删除仅含已过期历史主订阅与已过期历史续费的账户时，force=false 成功且历史续费不被误标记为 admin_account_deleted。
func TestPostgreSQLVPNDeleteAccountWithExpiredHistoricalRenewal(t *testing.T) {
	db := newVPNPostgreSQLDB(t)
	panel := newUnifiedEditPanel(t)
	_, rds := newTestMiniRedis(t)
	keyBytes := bytes.Repeat([]byte{4}, 32)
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

	srv := NewServer(lifecycleAccessStub{}, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(st)

	const tid = "shop"
	adminCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 1)
	ctx := testAuthCtx(t.Context(), tid, 22)

	savedPanel, err := srv.SavePanel(adminCtx, &v1.SavePanelRequest{
		Key:            "sg",
		Name:           "SG PG Expired History",
		Origin:         panel.server.URL,
		Username:       "panel-admin",
		Password:       "panel-secret",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Second)
	pastStart := now.Add(-60 * 24 * time.Hour).Unix()
	pastMid := now.Add(-30 * 24 * time.Hour).Unix()
	pastEnd := now.Add(-24 * time.Hour).Unix()
	pastAttempt := now.Add(-time.Hour)
	limit := int64(10 << 30)

	acct := accountBinding{
		ID: 9301, PanelKey: "sg", Username: "staratlas-pg9301", RemoteCreatedAt: "2026-10-01T00:00:00Z",
		OwnerUserID: 32, OwnerDeptID: 12, TenantID: tid, Status: 1, CreateTime: now, UpdateTime: now,
	}
	require.NoError(t, db.WithContext(ctx).Create(&acct).Error)
	panel.setUser(&mockMarzbanUser{
		Username: acct.Username, CreatedAt: acct.RemoteCreatedAt, Status: "expired",
		UsedTraffic: 2048, DataLimit: &limit, Expire: &pastEnd,
	})

	commCtx := tenant.WithTenant(t.Context(), tid)
	rootID := snowflake.ID(9401)
	require.NoError(t, db.WithContext(commCtx).Create(&subscription{
		ID: rootID, Source: subscriptionCommerce, RequestID: "pg-exp-root-9401", OrderID: 9911,
		OwnerUserID: 32, OwnerDeptID: 12, VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt,
		PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg", VersionID: 1,
		DurationDays: 30, QuotaBytes: limit, StartsAt: pastStart, ExpiresAt: pastMid, ServiceExpiresAt: pastEnd,
		Status: subscriptionDelivered, HoldsSlot: subscriptionSlotFree, TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)
	histRenewalID := snowflake.ID(9402)
	require.NoError(t, db.WithContext(commCtx).Create(&subscription{
		ID: histRenewalID, Source: subscriptionCommerce, RequestID: "pg-exp-ren-9402", OrderID: 9912,
		OwnerUserID: 32, OwnerDeptID: 12, VPNAccountID: &acct.ID, RemoteCreatedAt: acct.RemoteCreatedAt,
		PanelID: snowflake.ID(savedPanel.GetId()), PanelKey: "sg", VersionID: 1,
		DurationDays: 30, QuotaBytes: limit, StartsAt: pastMid, ExpiresAt: pastEnd, RenewalSubscriptionID: &rootID,
		TrafficState: trafficApplied, TrafficNextAttempt: &pastAttempt, Status: subscriptionDelivered,
		TenantID: tid, CreateTime: now, UpdateTime: now,
	}).Error)

	delResp, err := srv.DeleteAccount(ctx, &v1.DeleteAccountRequest{AccountId: acct.ID.Int64(), Force: false})
	require.NoError(t, err)
	require.True(t, delResp.GetDeleted())
	require.Equal(t, "deleted", delResp.GetRemoteStatus())
	require.EqualValues(t, 0, delResp.GetTerminatedSubscriptions())

	var gotRenewal subscription
	require.NoError(t, db.WithContext(ctx).Where("id = ?", histRenewalID).Take(&gotRenewal).Error)
	require.Equal(t, cancelNone, gotRenewal.CancelState)
	require.Equal(t, "", gotRenewal.CancelReason)
	require.Nil(t, gotRenewal.TrafficNextAttempt)

	panelView, err := srv.GetPanel(adminCtx, &v1.PanelIDRequest{Id: savedPanel.GetId()})
	require.NoError(t, err)
	_, err = srv.DeletePanel(adminCtx, &v1.PanelRevisionRequest{Id: savedPanel.GetId(), Revision: panelView.GetRevision()})
	require.NoError(t, err)
}
