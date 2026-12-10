package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	v1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/jwt"
	pkgredis "github.com/go-blade/pkg/redis"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/vpn/internal/config"
	"github.com/go-blade/services/vpn/internal/marzban"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

type cacheTestAccess struct {
	fn func(context.Context, *systemv1.ResolveBusinessAccessRequest) (*systemv1.ResolveBusinessAccessResponse, error)
}

func (a cacheTestAccess) ResolveBusinessAccess(ctx context.Context, req *systemv1.ResolveBusinessAccessRequest, _ ...grpc.CallOption) (*systemv1.ResolveBusinessAccessResponse, error) {
	if a.fn != nil {
		return a.fn(ctx, req)
	}
	claims := jwt.FromClaims(ctx)
	uid := int64(0)
	if claims != nil {
		uid = claims.UserID
	}
	return &systemv1.ResolveBusinessAccessResponse{Allowed: true, AllData: true, UserId: uid, DeptId: 12}, nil
}

type cacheTestSettings struct {
	allowLink atomic.Bool
}

func (s *cacheTestSettings) GetBool(_ context.Context, def settings.Definition, _ settings.ReadMode) (settings.BoolResult, error) {
	val := def.DefaultBool
	if def.Key == v1.KeySelfLinkEnabled {
		val = s.allowLink.Load()
	}
	return settings.BoolResult{Key: def.Key, Value: val, Source: settings.SourceDefault}, nil
}

func (s *cacheTestSettings) GetServiceBool(ctx context.Context, def settings.Definition, mode settings.ReadMode) (settings.BoolResult, error) {
	return s.GetBool(ctx, def, mode)
}

// autoMigrateTestVPNTables 使用真实业务表模型完成 SQLite 测试迁移。
func autoMigrateTestVPNTables(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, db.AutoMigrate(
		&panelRow{},
		&subscription{},
		&accountBinding{},
		&accountOperation{},
		&panelPlanBinding{},
		&sqliteCancelOwner{},
	))
}

func newTestMiniRedis(t *testing.T) (*miniredis.Miniredis, *zeroredis.Redis) {
	t.Helper()
	pkgredis.SetRedis(nil)
	t.Cleanup(func() { pkgredis.SetRedis(nil) })
	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{
		Host: mr.Addr(),
		Type: zeroredis.NodeType,
	})
	return mr, rds
}

func testAuthCtx(ctx context.Context, tid string, uid int64) context.Context {
	claims := &jwt.BladeClaims{UserID: uid, TenantID: tid}
	md := metadata.Pairs(
		rpc.MetadataTenantID, tid,
		rpc.MetadataUserID, fmt.Sprintf("%d", uid),
	)
	return metadata.NewIncomingContext(jwt.WithClaims(tenant.WithTenant(ctx, tid), claims), md)
}

func newTestMarzbanSubServer(t *testing.T, subLink *atomic.Value, linkHits *atomic.Int32, verHits *atomic.Int32) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/admin/token":
			payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"panel-admin","access":"admin"}`))
			fmt.Fprintf(w, `{"access_token":"header.%s.signature","token_type":"bearer"}`, payload)
		case r.Method == http.MethodGet && r.URL.Path == "/api/system":
			if verHits != nil {
				verHits.Add(1)
			}
			fmt.Fprint(w, `{"version":"0.8.4"}`)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/user/"):
			if linkHits != nil {
				linkHits.Add(1)
			}
			uname := strings.TrimPrefix(r.URL.Path, "/api/user/")
			curLink, _ := subLink.Load().(string)
			fmt.Fprintf(w, `{"username":%q,"status":"active","created_at":"2026-12-01T00:00:00Z","used_traffic":0,"lifetime_used_traffic":0,"data_limit":1073741824,"expire":1900000000,"subscription_url":%q}`, uname, curLink)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600))
	return srv, caPath
}

// TestVPNCacheSubLinkEncryptedFailClosedAndInvalidation 验证 #19 sub_link 加密落库、无密钥环 Fail-Closed 旁路及变更即时失效。
func TestVPNCacheSubLinkEncryptedFailClosedAndInvalidation(t *testing.T) {
	mr, rds := newTestMiniRedis(t)

	db := openSQLiteCollateCompatDB(t, "sub_link_cache.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, db)

	var linkHits atomic.Int32
	var subLink atomic.Value
	subLink.Store("https://panel.example.invalid/sub/secret-token-v1")
	panelHTTP, caPath := newTestMarzbanSubServer(t, &subLink, &linkHits, nil)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	panelID := snowflake.ID(101)
	acctID := snowflake.ID(201)
	subID := snowflake.ID(301)
	ownerID := snowflake.ID(22)
	const tid = "shop"

	keyBytes := bytes.Repeat([]byte{7}, 32)
	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(keyBytes))
	storeCfg := config.PanelStoreConfig{
		KeyringJSON:    keyJSON,
		CAFile:         caPath,
		AllowedOrigins: []string{panelHTTP.URL},
		Timeout:        2 * time.Second,
	}

	settingsStub := &cacheTestSettings{}
	settingsStub.allowLink.Store(true)

	srv := NewServer(cacheTestAccess{}, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(settingsStub)

	// 写入面板、账户和有效订阅记录（使用非 hk key 避免 SQLite 触发 PG 专属 backfillHKPanelPlans 语法）。
	const testPanelKey = "sg"
	platformCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 7)
	panelView, err := srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Key:            testPanelKey,
		Name:           "SG Panel",
		Origin:         panelHTTP.URL,
		Username:       "panel-admin",
		Password:       "panel-secret-pass",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)
	panelID = snowflake.ID(panelView.Id)

	shopCtx := testAuthCtx(t.Context(), tid, ownerID.Int64())
	require.NoError(t, db.WithContext(shopCtx).Create(&accountBinding{
		ID: acctID, TenantID: tid, OwnerUserID: ownerID, PanelKey: testPanelKey, Username: "bladevpn_301", RemoteCreatedAt: "2026-12-01T00:00:00Z", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(shopCtx).Create(&subscription{
		ID: subID, TenantID: tid, OwnerUserID: ownerID, VPNAccountID: &acctID,
		PanelID: panelID, PanelKey: testPanelKey, PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, StartsAt: now.Unix() - 60, ExpiresAt: future, ServiceExpiresAt: future,
		CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "sub-link-req-1", QuotaBytes: 1024, DurationDays: 30, HoldsSlot: 1,
	}).Error)

	// 1. 首次读取走 Marzban，随后命中加密 Redis（密文以 enc:v1:1: 开头且不含明文链接）。
	got1, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/secret-token-v1", got1.Url)
	require.EqualValues(t, 1, linkHits.Load())

	cacheKey, err := subLinkScopedRedisKey(testPanelKey, 0, tid, acctID, subID)
	require.NoError(t, err)
	rawRedisVal, err := mr.Get(cacheKey)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(rawRedisVal, "enc:v1:1:"), "Redis 必须存储密文信封: %q", rawRedisVal)
	require.NotContains(t, rawRedisVal, "secret-token-v1", "Redis 中严禁出现订阅明文")

	// 二次读取命中 Redis，不触发 Marzban HTTP。
	got2, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, got1.Url, got2.Url)
	require.EqualValues(t, 1, linkHits.Load())

	// 2. 运行时设置关闭 SelfLinkEnabled 时，必须先拦截并返回业务码，不得命中或透出缓存链接。
	settingsStub.allowLink.Store(false)
	_, err = srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	code, _, _ := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.Equal(t, xerr.VPNSubscriptionLinkDisabled, code)
	settingsStub.allowLink.Store(true)

	// 3. 模拟账号操作完成 / 流量重置 / 取消订阅分别触发即时 InvalidateKey 并读到新链接。
	subLink.Store("https://panel.example.invalid/sub/secret-token-v2")
	opRow := accountOperation{
		ID: 901, RequestID: "op-disable-901", Action: "state", AccountID: acctID, PanelKey: testPanelKey,
		Username: "bladevpn_301", RemoteCreatedAt: "2026-12-01T00:00:00Z", OwnerUserID: ownerID, OwnerDeptID: 12,
		TenantID: tid, CreateUser: ownerID, CreateDept: 12, UpdateUser: ownerID, CreateTime: now, UpdateTime: now,
		Status: operationDispatching,
	}
	require.NoError(t, db.WithContext(shopCtx).Create(&opRow).Error)
	_, err = srv.finishOperation(shopCtx, opRow, operationConfigured, "", marzban.AccountSnapshot{})
	require.NoError(t, err)
	require.False(t, mr.Exists(cacheKey), "账户状态变更后必须立即删除 sub_link Redis 缓存")

	got3, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/secret-token-v2", got3.Url)
	require.EqualValues(t, 2, linkHits.Load())

	// 流量重置失效
	subLink.Store("https://panel.example.invalid/sub/secret-token-v3")
	require.NoError(t, db.WithContext(shopCtx).Model(&subscription{}).Where("id = ?", subID).Update("reset_state", resetPending).Error)
	usedZero := int64(0)
	life := int64(100)
	_, err = srv.executeResetTraffic(shopCtx, &subscription{
		ID: subID, TenantID: tid, ResetState: resetPending, ResetPreOffset: 50,
	}, nil, nil, accountBinding{ID: acctID, PanelKey: testPanelKey, Username: "bladevpn_301", RemoteCreatedAt: "2026-12-01T00:00:00Z"},
		&marzban.AccountSnapshot{UsedBytes: &usedZero, LifetimeUsedBytes: &life})
	require.NoError(t, err)
	require.False(t, mr.Exists(cacheKey), "流量重置后必须立即删除 sub_link Redis 缓存")

	got4, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/secret-token-v3", got4.Url)
	require.EqualValues(t, 3, linkHits.Load())

	// 4. 订阅取消后，status != "active" 检查在缓存读取前拒绝访问。
	require.NoError(t, db.WithContext(shopCtx).Model(&subscription{}).Where("id = ?", subID).Update("cancel_state", cancelCancelled).Error)
	_, err = srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	// 5. FAIL-CLOSED：当 s.panels == nil 或密钥环为空时，绝不向 Redis 写入任何明文订阅链接。
	mr.FlushAll()
	var legacyHits atomic.Int32
	legacyPanel := stubLinkPanel{url: "https://legacy.example.invalid/sub/plaintext-never-cache", hits: &legacyHits}
	legacySrv := NewServer(cacheTestAccess{}, legacyPanel, db, rds)
	legacySrv.EnableAccountManagement(nil, "")
	legacySrv.EnableSubscriptions()
	legacySrv.SetRuntimeSettings(settingsStub)
	require.Nil(t, legacySrv.subLinkCache, "未配置密钥环时 subLinkCache 必须保持 nil（fail-closed）")

	// 恢复 active 并切回 hk 兼容面板以验证 legacy fail-closed 旁路。
	require.NoError(t, db.WithContext(shopCtx).Model(&subscription{}).Where("id = ?", subID).Updates(map[string]any{"cancel_state": cancelNone, "panel_key": panelKey}).Error)
	require.NoError(t, db.WithContext(shopCtx).Model(&accountBinding{}).Where("id = ?", acctID).Update("panel_key", panelKey).Error)
	for range 2 {
		gotLegacy, err := legacySrv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
		require.NoError(t, err)
		require.Equal(t, "https://legacy.example.invalid/sub/plaintext-never-cache", gotLegacy.Url)
	}
	require.EqualValues(t, 2, legacyHits.Load(), "fail-closed 旁路缓存后每次必须直连面板")
	require.Empty(t, mr.Keys(), "fail-closed 模式下 Redis 不得出现任何明文 sub_link 键")

	// 6. FAIL-CLOSED：当 s.panels 存在但 keyring 为空时，同样必须置空 subLinkCache 并旁路 Redis（即使 panels 客户端已缓存仍返回链接，也绝不把明文写入 sub_link Redis 键）。
	srv.panels.keys = panelKeyring{}
	srv.initSubLinkCache()
	require.Nil(t, srv.subLinkCache, "空 keyring 必须 fail-closed 置空 subLinkCache")
	require.NoError(t, db.WithContext(shopCtx).Model(&subscription{}).Where("id = ?", subID).Update("panel_key", testPanelKey).Error)
	require.NoError(t, db.WithContext(shopCtx).Model(&accountBinding{}).Where("id = ?", acctID).Update("panel_key", testPanelKey).Error)
	mr.FlushAll()
	gotDirect, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/secret-token-v3", gotDirect.Url)
	require.False(t, mr.Exists(cacheKey), "空 keyring 下 Redis 不得出现任何明文 sub_link 键")
}

type stubLinkPanel struct {
	stubWorkerPanel
	url  string
	hits *atomic.Int32
}

func (p stubLinkPanel) SubscriptionURL(context.Context, string, string) (string, error) {
	if p.hits != nil {
		p.hits.Add(1)
	}
	return p.url, nil
}

// TestVPNCachePanelMetaAndVersionIsolation 验证 #20 panel_meta（仅密文凭据+修订号）与 panel_ver（30s TTL + 探针不旁路）。
func TestVPNCachePanelMetaAndVersionIsolation(t *testing.T) {
	mr, rds := newTestMiniRedis(t)
	db := openSQLiteCollateCompatDB(t, "panel_meta_ver.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, db)

	var verHits atomic.Int32
	var subLink atomic.Value
	subLink.Store("https://panel.example.invalid/sub/1")
	panelHTTP, caPath := newTestMarzbanSubServer(t, &subLink, nil, &verHits)

	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)))
	storeCfg := config.PanelStoreConfig{
		KeyringJSON:    keyJSON,
		CAFile:         caPath,
		AllowedOrigins: []string{panelHTTP.URL},
		Timeout:        2 * time.Second,
	}

	srv := NewServer(cacheTestAccess{}, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)

	platformCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 7)
	// 先创建一条 hk 面板（直插避免 backfillHKPanelPlans）供 GetPanelStatus 使用，并用 SavePanel 创建/更新/删除 sg 面板验证缓存失效。
	hkRow := panelRow{
		ID: snowflake.NextID(), PanelKey: panelKey, Name: "HK Panel", Origin: panelHTTP.URL,
		CreateProtocol: "vless", Revision: 1, Status: 1, CreateTime: time.Now().UTC(), UpdateTime: time.Now().UTC(),
	}
	var err error
	hkRow.AdminUsername, err = srv.panels.keys.seal(hkRow.ID, "username", "panel-admin")
	require.NoError(t, err)
	hkRow.AdminPassword, err = srv.panels.keys.seal(hkRow.ID, "password", "secret-panel-pass-xyz")
	require.NoError(t, err)
	require.NoError(t, db.WithContext(platformCtx).Create(&hkRow).Error)

	created, err := srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Key:            "sg",
		Name:           "SG Panel",
		Origin:         panelHTTP.URL,
		Username:       "panel-admin",
		Password:       "secret-panel-pass-xyz",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)

	// 1. resolvePanel 写入 panel_meta 至 Redis，绝不存储明文用户名/密码。
	pid, panel, err := srv.resolvePanel(t.Context(), "sg")
	require.NoError(t, err)
	require.Equal(t, created.Id, pid)
	metaKey, err := panelMetaCacheKey("sg")
	require.NoError(t, err)
	rawMeta, err := mr.Get(metaKey)
	require.NoError(t, err)
	require.NotContains(t, rawMeta, "panel-admin")
	require.NotContains(t, rawMeta, "secret-panel-pass-xyz")

	// 2. cachedPanelVersion 使用 Singleflight + 30s Redis TTL，多路并发只回源 1 次。
	const callers = 12
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, vErr := srv.cachedPanelVersion(t.Context(), pid, panel)
			require.NoError(t, vErr)
			require.Equal(t, "0.8.4", v)
		}()
	}
	wg.Wait()
	require.EqualValues(t, 1, verHits.Load())

	// 3. 管理员主动健康探测 ProbePanel / GetPanelStatus (panels.go:334) 必须绕过 panel_ver 实时探测面板。
	_, err = srv.ProbePanel(platformCtx, &v1.PanelIDRequest{Id: pid})
	require.NoError(t, err)
	require.EqualValues(t, 2, verHits.Load(), "ProbePanel 必须实时探测面板，不得被 panel_ver 缓存旁路")
	_, err = srv.GetPanelStatus(platformCtx, &v1.GetPanelStatusRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 3, verHits.Load(), "GetPanelStatus 必须实时探测面板，不得被 panel_ver 缓存旁路")

	// 4. 更新与删除面板均触发 InvalidateRevision 与 panel_ver 清理。
	verKey, err := panelVerCacheKey(pid)
	require.NoError(t, err)
	require.True(t, mr.Exists(verKey))
	updated, err := srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Id:             pid,
		Revision:       created.Revision,
		Key:            "sg",
		Name:           "SG Panel Updated",
		Origin:         panelHTTP.URL,
		Enabled:        false,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)
	require.False(t, mr.Exists(metaKey))
	require.False(t, mr.Exists(verKey))

	_, err = srv.DeletePanel(platformCtx, &v1.PanelRevisionRequest{Id: pid, Revision: updated.Revision})
	require.NoError(t, err)
	require.False(t, mr.Exists(metaKey))
	require.False(t, mr.Exists(verKey))
}

// TestMySubscriptionSummarySQLBudget 验证 ListMySubscriptions 与 mySubscriptionSummary 合并后 SQL 查询次数 <= 5 且语义精确。
func TestMySubscriptionSummarySQLBudget(t *testing.T) {
	var sqlCount atomic.Int32
	baseDB := openSQLiteCollateCompatDB(t, "summary_sql_budget.db")
	require.NoError(t, baseDB.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, baseDB)

	db := baseDB.Session(&gorm.Session{
		Logger: vpnSQLCountLogger{Interface: gormlogger.Discard, count: &sqlCount},
	})

	now := time.Now().UTC().Truncate(time.Second)
	future1 := now.Add(24 * time.Hour).Unix()
	future2 := now.Add(72 * time.Hour).Unix()
	future3 := now.Add(96 * time.Hour).Unix()
	const tid = "shop"
	owner := snowflake.ID(22)
	acctID := snowflake.ID(201)
	rootID := snowflake.ID(301)
	cycleID := snowflake.ID(302)
	pendingRenewalID := snowflake.ID(303)
	downgradeID := snowflake.ID(304)

	ctx := testAuthCtx(t.Context(), tid, owner.Int64())
	require.NoError(t, baseDB.WithContext(ctx).Create(&accountBinding{
		ID: acctID, TenantID: tid, OwnerUserID: owner, PanelKey: panelKey, Username: "bladevpn_301", RemoteCreatedAt: "2026-12-01T00:00:00Z", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)
	// 有效主订阅
	require.NoError(t, baseDB.WithContext(ctx).Create(&subscription{
		ID: rootID, TenantID: tid, OwnerUserID: owner, VPNAccountID: &acctID,
		PanelID: 1, PanelKey: panelKey, PlanID: 10, VersionID: 101,
		ChangeType: "activate", Status: subscriptionDelivered, StartsAt: now.Unix() - 100, ExpiresAt: future1, ServiceExpiresAt: future3,
		CreateTime: now, UpdateTime: now,
		Source: "commerce", RequestID: "r-root", QuotaBytes: 1000, DurationDays: 30, PlanName: "Basic", VersionNo: 1, HoldsSlot: 1,
	}).Error)
	// 已生效流量周期
	require.NoError(t, baseDB.WithContext(ctx).Create(&subscription{
		ID: cycleID, TenantID: tid, OwnerUserID: owner, VPNAccountID: &acctID, RenewalSubscriptionID: &rootID,
		PanelID: 1, PanelKey: panelKey, PlanID: 10, VersionID: 102,
		ChangeType: "renew", Status: subscriptionDelivered, TrafficState: trafficApplied, StartsAt: now.Unix() - 50, ExpiresAt: future2,
		CreateTime: now, UpdateTime: now,
		Source: "commerce", RequestID: "r-cycle", QuotaBytes: 2048, DurationDays: 30, PlanName: "Basic-R", VersionNo: 2,
	}).Error)
	// 待生效续期
	require.NoError(t, baseDB.WithContext(ctx).Create(&subscription{
		ID: pendingRenewalID, TenantID: tid, OwnerUserID: owner, VPNAccountID: &acctID, RenewalSubscriptionID: &rootID,
		PanelID: 1, PanelKey: panelKey, PlanID: 10, VersionID: 102,
		ChangeType: "renew", Status: subscriptionDelivered, TrafficState: trafficPending, StartsAt: future2, ExpiresAt: future3,
		CreateTime: now, UpdateTime: now,
		Source: "commerce", RequestID: "r-pending-ren", QuotaBytes: 2048, DurationDays: 30, PlanName: "Basic-R", VersionNo: 2,
	}).Error)
	// 待生效降档预约
	require.NoError(t, baseDB.WithContext(ctx).Create(&subscription{
		ID: downgradeID, TenantID: tid, OwnerUserID: owner, VPNAccountID: &acctID,
		PanelID: 1, PanelKey: panelKey, PlanID: 9, VersionID: 99,
		ChangeType: "downgrade", Status: subscriptionQueued, StartsAt: future3, ExpiresAt: future3 + 86400,
		CreateTime: now, UpdateTime: now,
		Source: "commerce", RequestID: "r-down", QuotaBytes: 512, DurationDays: 1, PlanName: "Lite", VersionNo: 1,
	}).Error)

	// 1. 直接验证 mySubscriptionSummary <= 5 SQL
	sqlCount.Store(0)
	summary, active, err := mySubscriptionSummary(ctx, db, owner, now)
	require.NoError(t, err)
	require.LessOrEqual(t, sqlCount.Load(), int32(5), "mySubscriptionSummary SQL 次数超预算: %d", sqlCount.Load())
	require.Equal(t, rootID, active.ID)
	require.Equal(t, int64(2048), active.QuotaBytes)
	require.Equal(t, future3+86400, summary.PurchasedUntil)
	require.Equal(t, future3, summary.ServiceExpiresAt)
	require.Equal(t, future2, summary.CurrentPeriodEndsAt)
	require.Equal(t, int32(1), summary.PendingRenewalCount)
	require.NotNil(t, summary.PendingDowngrade)
	require.Equal(t, downgradeID.Int64(), summary.PendingDowngrade.Id)
	require.True(t, summary.HasPendingChange)
	require.False(t, summary.TrafficResetPending)
	require.Equal(t, future2, summary.NextTrafficResetAt)

	// 2. 验证完整 ListMySubscriptions RPC <= 5 SQL（含分页 count/find 与 usage 复用）
	srv := NewServer(cacheTestAccess{}, stubWorkerPanel{}, db, nil)
	srv.EnableSubscriptions()
	sqlCount.Store(0)
	listResp, err := srv.ListMySubscriptions(ctx, &v1.ListMySubscriptionsRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.LessOrEqual(t, sqlCount.Load(), int32(5), "ListMySubscriptions SQL 次数超预算: %d", sqlCount.Load())
	require.Equal(t, int64(2), listResp.Total)
	require.Len(t, listResp.Records, 2)
	require.NotNil(t, listResp.Summary.CurrentPeriod)
}

// TestSubscriptionWorkerThreeIndependentLoopsAndBounds 验证 3 独立 Worker 循环互不阻塞、每面板并发上限与每账户串行保护。
func TestSubscriptionWorkerThreeIndependentLoopsAndBounds(t *testing.T) {
	db := openSQLiteCollateCompatDB(t, "three_workers.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, db)

	now := time.Now().UTC().Truncate(time.Second)
	future := now.Add(48 * time.Hour).Unix()
	const tid = "shop"
	ctx := testAuthCtx(t.Context(), tid, 7)

	// 1. 种子数据：1 条开通任务（panel="hk" 将被阻塞）、1 条流量周期任务（panel="sg"）、1 条取消补偿任务（panel="sg"）。
	acctTraffic := snowflake.ID(2101)
	subTraffic := snowflake.ID(3101)
	acctCancel := snowflake.ID(2102)
	rootCancel := snowflake.ID(3102)
	subCancel := snowflake.ID(3103)
	subProvision := snowflake.ID(3104)

	require.NoError(t, db.WithContext(ctx).Create(&sqliteCancelOwner{OwnerUserID: 101, TenantID: tid, UpdateTime: now}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&sqliteCancelOwner{OwnerUserID: 102, TenantID: tid, UpdateTime: now}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&sqliteCancelOwner{OwnerUserID: 103, TenantID: tid, UpdateTime: now}).Error)

	require.NoError(t, db.WithContext(ctx).Create(&accountBinding{
		ID: acctTraffic, TenantID: tid, OwnerUserID: 101, PanelKey: "hk", Username: "u_traffic", RemoteCreatedAt: "2026-12-01T00:00:00Z", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&accountBinding{
		ID: acctCancel, TenantID: tid, OwnerUserID: 102, PanelKey: "hk", Username: "u_cancel", RemoteCreatedAt: "2026-12-01T00:00:00Z", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)

	// 开通任务（blocked inside CreateAccount）
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: subProvision, TenantID: tid, OwnerUserID: 103,
		PanelID: 0, PanelKey: "hk", PlanID: 1, VersionID: 1,
		Status: subscriptionQueued, NextAttempt: &now, CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "w-prov", QuotaBytes: 1024, DurationDays: 30, Protocol: "vless", CreationMarker: "m-prov", HoldsSlot: 1,
	}).Error)

	// 流量任务
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: subTraffic, TenantID: tid, OwnerUserID: 101, VPNAccountID: &acctTraffic,
		PanelID: 0, PanelKey: "hk", PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, TrafficState: trafficPrepared, TrafficNextAttempt: &now,
		StartsAt: now.Unix() - 10, ExpiresAt: future, CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "w-traf", QuotaBytes: 2048, DurationDays: 30, RemoteCreatedAt: "2026-12-01T00:00:00Z",
	}).Error)

	// 取消补偿任务
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: rootCancel, TenantID: tid, OwnerUserID: 102, VPNAccountID: &acctCancel,
		PanelID: 0, PanelKey: "hk", PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, StartsAt: now.Unix() - 10, ExpiresAt: future, ServiceExpiresAt: future + 3600,
		CreateTime: now, UpdateTime: now,
		Source: "commerce", RequestID: "w-root-c", QuotaBytes: 1024, DurationDays: 30, RemoteCreatedAt: "2026-12-01T00:00:00Z", HoldsSlot: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&subscription{
		ID: subCancel, TenantID: tid, OwnerUserID: 102, VPNAccountID: &acctCancel, RenewalSubscriptionID: &rootCancel,
		PanelID: 0, PanelKey: "hk", PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, TrafficState: trafficPending, CancelState: cancelCancelling,
		StartsAt: future, ExpiresAt: future + 3600, CreateTime: now, UpdateTime: now,
		Source: "commerce", RequestID: "w-cancel", QuotaBytes: 1024, DurationDays: 30, RemoteCreatedAt: "2026-12-01T00:00:00Z",
	}).Error)

	provisionStarted := make(chan struct{})
	releaseProvision := make(chan struct{})
	trafficDone := make(chan struct{})
	cancelDone := make(chan struct{})

	used := int64(0)
	life := int64(0)
	quota := int64(1024)
	panel := stubWorkerPanel{
		accountFn: func(_ context.Context, username string) (marzban.AccountSnapshot, error) {
			return marzban.AccountSnapshot{
				Username: username, CreatedAt: "2026-12-01T00:00:00Z", Status: "active",
				UsedBytes: &used, LifetimeUsedBytes: &life, QuotaBytes: &quota, ExpiresAt: &future, ResetStrategy: "no_reset",
			}, nil
		},
	}
	writer := stubWorkerWriter{
		createFn: func(ctx context.Context, username, _ string, _ string, _ marzban.AccountChange) (marzban.AccountSnapshot, error) {
			select {
			case <-provisionStarted:
			default:
				close(provisionStarted)
			}
			select {
			case <-releaseProvision:
				return marzban.AccountSnapshot{}, marzban.ErrWriteNotSent
			case <-ctx.Done():
				return marzban.AccountSnapshot{}, marzban.ErrWriteNotSent
			}
		},
		changeFn: func(_ context.Context, username, _ string, change marzban.AccountChange) (marzban.AccountSnapshot, error) {
			switch username {
			case "u_traffic":
				select {
				case <-trafficDone:
				default:
					close(trafficDone)
				}
			case "u_cancel":
				select {
				case <-cancelDone:
				default:
					close(cancelDone)
				}
			}
			return marzban.AccountSnapshot{
				Username: username, CreatedAt: "2026-12-01T00:00:00Z", Status: "active",
				UsedBytes: &used, LifetimeUsedBytes: &life, QuotaBytes: change.QuotaBytes, ExpiresAt: change.ExpiresAt, ResetStrategy: "no_reset",
			}, nil
		},
	}

	srv := NewServer(nil, panel, db, nil)
	srv.EnableAccountManagement(writer, "vless")
	srv.EnableSubscriptions()
	runCtx, cancelRun := context.WithCancel(t.Context())
	defer cancelRun()

	// 2. 验证每面板并发上限 (maxConcurrentPerPanel = 4) 与同账户串行保护。
	var inFlightPanel, maxPanel atomic.Int32
	var inFlightAcct, maxAcct atomic.Int32
	var slotWg sync.WaitGroup
	for range 10 {
		slotWg.Add(1)
		go func() {
			defer slotWg.Done()
			rel, err := srv.acquireWorkerSlots(t.Context(), tid, 999, "hk")
			require.NoError(t, err)
			curA := inFlightAcct.Add(1)
			for {
				prev := maxAcct.Load()
				if curA <= prev || maxAcct.CompareAndSwap(prev, curA) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			inFlightAcct.Add(-1)
			rel()
		}()
	}
	slotWg.Wait()
	require.EqualValues(t, 1, maxAcct.Load(), "同账户并发操作必须严格串行")

	var panelWg sync.WaitGroup
	for i := range 10 {
		panelWg.Add(1)
		go func(uid snowflake.ID) {
			defer panelWg.Done()
			rel, err := srv.acquireWorkerSlots(t.Context(), tid, uid, "hk")
			require.NoError(t, err)
			curP := inFlightPanel.Add(1)
			for {
				prev := maxPanel.Load()
				if curP <= prev || maxPanel.CompareAndSwap(prev, curP) {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
			inFlightPanel.Add(-1)
			rel()
		}(snowflake.ID(5000 + i))
	}
	panelWg.Wait()
	require.LessOrEqual(t, maxPanel.Load(), int32(maxConcurrentPerPanel), "单面板并发不得超过上限")
	require.GreaterOrEqual(t, maxPanel.Load(), int32(2), "不同账户应允许面板有界并行")

	// 3. 验证 3 个独立循环在开通阻塞时，流量重置与取消补偿仍立即完成。
	var loopsWg sync.WaitGroup
	loopsWg.Add(3)
	go func() { defer loopsWg.Done(); _, _ = srv.processDueProvisioning(runCtx) }()
	go func() { defer loopsWg.Done(); _, _ = srv.processDueTraffic(runCtx) }()
	go func() { defer loopsWg.Done(); _, _ = srv.processPendingCancellations(runCtx) }()

	<-provisionStarted
	select {
	case <-trafficDone:
	case <-time.After(3 * time.Second):
		t.Fatal("开通循环阻塞时，流量周期重置独立循环不应被饿死")
	}
	select {
	case <-cancelDone:
	case <-time.After(3 * time.Second):
		t.Fatal("开通循环阻塞时，取消补偿独立循环不应被饿死")
	}
	close(releaseProvision)
	cancelRun()
	loopsWg.Wait()

	// 4. 验证 RunSubscriptionWorker 启停生命周期（3 个独立 job.RunLoop 协程正常启动并优雅退出）。
	emptyDB := openSQLiteCollateCompatDB(t, "three_workers_lifecycle.db")
	autoMigrateTestVPNTables(t, emptyDB)
	lifeSrv := NewServer(nil, nil, emptyDB, nil)
	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)))
	require.NoError(t, lifeSrv.EnablePanelStore(config.PanelStoreConfig{KeyringJSON: keyJSON}, true))
	lifeSrv.EnableAccountManagement(nil, "")
	lifeSrv.EnableSubscriptions()
	wCtx, wCancel := context.WithCancel(t.Context())
	wDone := make(chan struct{})
	go func() {
		defer close(wDone)
		lifeSrv.RunSubscriptionWorker(wCtx)
	}()
	time.Sleep(50 * time.Millisecond)
	wCancel()
	select {
	case <-wDone:
	case <-time.After(3 * time.Second):
		t.Fatal("RunSubscriptionWorker 未在取消上下文后及时退出")
	}
}

// TestVPNCache_PanelUpdateDeleteCrossTenantSubLinkInvalidation 验证 P1-5 修复：
// 平台租户 "000000" 修改或删除面板后，必须跨租户清理业务租户 "shop" 的全部活跃 sub_link 密文缓存。
func TestVPNCache_PanelUpdateDeleteCrossTenantSubLinkInvalidation(t *testing.T) {
	mr, rds := newTestMiniRedis(t)
	db := openSQLiteCollateCompatDB(t, "cross_tenant_sub_link.db")
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	autoMigrateTestVPNTables(t, db)

	var subLink atomic.Value
	subLink.Store("https://panel.example.invalid/sub/shop-v1")
	var linkHits atomic.Int32
	panelHTTP, caPath := newTestMarzbanSubServer(t, &subLink, &linkHits, nil)

	keyJSON := fmt.Sprintf(`{"active":1,"keys":{"1":%q}}`, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{8}, 32)))
	storeCfg := config.PanelStoreConfig{
		KeyringJSON:    keyJSON,
		CAFile:         caPath,
		AllowedOrigins: []string{panelHTTP.URL},
		Timeout:        2 * time.Second,
	}
	settingsStub := &cacheTestSettings{}
	settingsStub.allowLink.Store(true)

	srv := NewServer(cacheTestAccess{}, nil, db, rds)
	require.NoError(t, srv.EnablePanelStore(storeCfg, true))
	t.Cleanup(srv.ClosePanelStore)
	srv.EnableAccountManagement(nil, "")
	srv.EnableSubscriptions()
	srv.SetRuntimeSettings(settingsStub)

	// 平台租户 "000000" 创建 sg 面板。
	const testPanelKey = "sg"
	platformCtx := testAuthCtx(t.Context(), tenant.DefaultTenantID, 7)
	panelView, err := srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Key:            testPanelKey,
		Name:           "SG Panel",
		Origin:         panelHTTP.URL,
		Username:       "panel-admin",
		Password:       "panel-secret",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)
	panelID := snowflake.ID(panelView.Id)

	// 业务租户 "shop" 与 "vip" 持有活跃订阅，同时写入同面板过期/被替换/已取消历史行，预热 sub_link Redis 密文缓存。
	const tid = "shop"
	const tidVIP = "vip"
	ownerID := snowflake.ID(88)
	acctID := snowflake.ID(1001)
	subID := snowflake.ID(2001)
	vipOwnerID := snowflake.ID(89)
	vipAcctID := snowflake.ID(1002)
	vipSubID := snowflake.ID(2002)
	now := time.Now().UTC()
	future := now.Add(48 * time.Hour).Unix()
	shopCtx := testAuthCtx(t.Context(), tid, ownerID.Int64())
	vipCtx := testAuthCtx(t.Context(), tidVIP, vipOwnerID.Int64())
	require.NoError(t, db.WithContext(shopCtx).Create(&accountBinding{
		ID: acctID, TenantID: tid, OwnerUserID: ownerID, PanelKey: testPanelKey, Username: "bladevpn_88", RemoteCreatedAt: "2026-12-01T00:00:00Z", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(shopCtx).Create(&subscription{
		ID: subID, TenantID: tid, OwnerUserID: ownerID, VPNAccountID: &acctID,
		PanelID: panelID, PanelKey: testPanelKey, PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, CancelState: cancelNone, StartsAt: now.Unix() - 60, ExpiresAt: future, ServiceExpiresAt: future,
		CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "cross-tenant-sub-1", QuotaBytes: 1024, DurationDays: 30, HoldsSlot: 1,
	}).Error)
	// 同面板过期、被替换及已取消历史行（不应干扰 O(1) Scope Epoch 失效）
	supersededAt := now.Unix() - 1800
	require.NoError(t, db.WithContext(shopCtx).Create(&subscription{
		ID: snowflake.ID(2011), TenantID: tid, OwnerUserID: snowflake.ID(188), VPNAccountID: &acctID,
		PanelID: panelID, PanelKey: testPanelKey, PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, CancelState: cancelNone, StartsAt: now.Unix() - 7200, ExpiresAt: now.Unix() - 3600, ServiceExpiresAt: now.Unix() - 3600,
		CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "cross-tenant-expired-1", QuotaBytes: 1024, DurationDays: 30, HoldsSlot: 0,
	}).Error)
	require.NoError(t, db.WithContext(shopCtx).Create(&subscription{
		ID: snowflake.ID(2012), TenantID: tid, OwnerUserID: snowflake.ID(189), VPNAccountID: &acctID,
		PanelID: panelID, PanelKey: testPanelKey, PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, CancelState: cancelNone, SupersededByID: &subID, SupersededAt: supersededAt,
		StartsAt: now.Unix() - 7200, ExpiresAt: future, ServiceExpiresAt: supersededAt,
		CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "cross-tenant-superseded-1", QuotaBytes: 1024, DurationDays: 30, HoldsSlot: 0,
	}).Error)
	require.NoError(t, db.WithContext(shopCtx).Create(&subscription{
		ID: snowflake.ID(2013), TenantID: tid, OwnerUserID: snowflake.ID(190), VPNAccountID: &acctID,
		PanelID: panelID, PanelKey: testPanelKey, PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, CancelState: cancelCancelled, StartsAt: now.Unix() - 3600, ExpiresAt: future, ServiceExpiresAt: future,
		CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "cross-tenant-cancelled-1", QuotaBytes: 1024, DurationDays: 30, HoldsSlot: 0,
	}).Error)
	require.NoError(t, db.WithContext(vipCtx).Create(&accountBinding{
		ID: vipAcctID, TenantID: tidVIP, OwnerUserID: vipOwnerID, PanelKey: testPanelKey, Username: "bladevpn_89", RemoteCreatedAt: "2026-12-01T00:00:00Z", CreateTime: now, UpdateTime: now, Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(vipCtx).Create(&subscription{
		ID: vipSubID, TenantID: tidVIP, OwnerUserID: vipOwnerID, VPNAccountID: &vipAcctID,
		PanelID: panelID, PanelKey: testPanelKey, PlanID: 1, VersionID: 1,
		Status: subscriptionDelivered, CancelState: cancelNone, StartsAt: now.Unix() - 60, ExpiresAt: future, ServiceExpiresAt: future,
		CreateTime: now, UpdateTime: now,
		Source: "operator", RequestID: "cross-tenant-vip-1", QuotaBytes: 1024, DurationDays: 30, HoldsSlot: 1,
	}).Error)

	got1, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/shop-v1", got1.Url)
	gotVIP1, err := srv.GetMySubscriptionLink(vipCtx, &v1.SubscriptionIDRequest{Id: vipSubID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/shop-v1", gotVIP1.Url)
	require.EqualValues(t, 2, linkHits.Load())

	cacheKey0, err := subLinkScopedRedisKey(testPanelKey, 0, tid, acctID, subID)
	require.NoError(t, err)
	require.True(t, mr.Exists(cacheKey0), "预热后 shop sub_link e0 缓存键必须存在")
	vipCacheKey0, err := subLinkScopedRedisKey(testPanelKey, 0, tidVIP, vipAcctID, vipSubID)
	require.NoError(t, err)
	require.True(t, mr.Exists(vipCacheKey0), "预热后 vip sub_link e0 缓存键必须存在")

	epochKey, err := cache.FormatKey("vpn", "sub_link", testPanelKey, "epoch")
	require.NoError(t, err)
	require.False(t, mr.Exists(epochKey), "初始未失效时 Scope Epoch 键不应存在")

	// 平台租户 "000000" 禁用面板（Status=2） -> 必须 O(1) 推进面板 Scope Epoch，使全部租户活跃 sub_link 失效。
	subLink.Store("https://panel.example.invalid/sub/shop-v2")
	disabled, err := srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Id:             panelID.Int64(),
		Revision:       panelView.Revision,
		Key:            testPanelKey,
		Name:           "SG Panel Disabled",
		Origin:         panelHTTP.URL,
		Enabled:        false,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)
	require.True(t, mr.Exists(epochKey), "P1-2: 平台租户禁用面板后必须创建/递增 panel_key Scope Epoch 键")
	epoch1Raw, err := mr.Get(epochKey)
	require.NoError(t, err)
	epoch1, err := strconv.ParseInt(epoch1Raw, 10, 64)
	require.NoError(t, err)
	require.Greater(t, epoch1, int64(0))

	// 重新启用并再次读取，必须回源获取 shop-v2 并写入 epoch1 新键（不命中残留 e0）。
	reEnabled, err := srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Id:             panelID.Int64(),
		Revision:       disabled.Revision,
		Key:            testPanelKey,
		Name:           "SG Panel Enabled",
		Origin:         panelHTTP.URL,
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)
	got2, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/shop-v2", got2.Url)
	gotVIP2, err := srv.GetMySubscriptionLink(vipCtx, &v1.SubscriptionIDRequest{Id: vipSubID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/shop-v2", gotVIP2.Url)
	require.EqualValues(t, 4, linkHits.Load())

	cacheKey1, err := subLinkScopedRedisKey(testPanelKey, epoch1, tid, acctID, subID)
	require.NoError(t, err)
	require.True(t, mr.Exists(cacheKey1), "推进 Epoch 后新读取必须落入 e<epoch1> 缓存键")

	// 变更凭据（resetProbe）同样必须递增 Scope Epoch，使 epoch1 活跃订阅立即失效。
	subLink.Store("https://panel.example.invalid/sub/shop-v3")
	rotated, err := srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Id:             panelID.Int64(),
		Revision:       reEnabled.Revision,
		Key:            testPanelKey,
		Name:           "SG Panel Creds Rotated",
		Origin:         panelHTTP.URL,
		Username:       "panel-admin",
		Password:       "panel-secret-rotated",
		Enabled:        true,
		CreateProtocol: "vless",
	})
	require.NoError(t, err)
	epoch2Raw, err := mr.Get(epochKey)
	require.NoError(t, err)
	epoch2, err := strconv.ParseInt(epoch2Raw, 10, 64)
	require.NoError(t, err)
	require.Greater(t, epoch2, epoch1, "P1-2: 变更面板凭据后 Scope Epoch 必须严格递增")

	got3, err := srv.GetMySubscriptionLink(shopCtx, &v1.SubscriptionIDRequest{Id: subID.Int64()})
	require.NoError(t, err)
	require.Equal(t, "https://panel.example.invalid/sub/shop-v3", got3.Url)
	require.EqualValues(t, 5, linkHits.Load(), "递增 Epoch 后活跃订阅必须穿透旧 e<epoch1> 缓存并回源")
	cacheKey2, err := subLinkScopedRedisKey(testPanelKey, epoch2, tid, acctID, subID)
	require.NoError(t, err)
	require.True(t, mr.Exists(cacheKey2), "新订阅链接必须写入 e<epoch2> 缓存键")

	// 模拟 Redis 不可达时，SavePanel 必须在 <4s 有界时间内返回，不得阻塞主流程。
	mr.Close()
	start := time.Now()
	_, err = srv.SavePanel(platformCtx, &v1.SavePanelRequest{
		Id:             panelID.Int64(),
		Revision:       rotated.Revision,
		Key:            testPanelKey,
		Name:           "SG Panel Redis Down",
		Origin:         panelHTTP.URL,
		Enabled:        false,
		CreateProtocol: "vless",
	})
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Less(t, elapsed, 4*time.Second, "Redis 不可达时 SavePanel 必须在 <4s 有界时间内返回，实际耗时: %s", elapsed)
}
