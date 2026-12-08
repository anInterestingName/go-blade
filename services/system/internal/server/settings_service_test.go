// Package server 验证 System 运行时配置授权、共享 Redis 缓存、失效重试、并发竞态与权威读取语义。
package server

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var testDemoSettingDef = settings.Definition{
	Key:              "demo.feature.enabled",
	Namespace:        "demo",
	Type:             settings.TypeBool,
	Scope:            settings.ScopeTenant,
	DefaultBool:      false,
	AllowedReadModes: []settings.ReadMode{settings.ReadCached, settings.ReadAuthoritative},
	DefaultReadMode:  settings.ReadCached,
	ViewPermission:   "demo:settings:view",
	EditPermission:   "demo:settings:edit",
	DisplayName:      "演示测试开关",
	Description:      "用于验证多命名空间接入",
}

type countingSettingStore struct {
	inner     managedSettingStore
	reads     atomic.Int32
	updates   atomic.Int32
	onRead    func(ctx context.Context, tenantID string, def settings.Definition)
	failRead  atomic.Bool
	failWrite atomic.Bool
}

func (c *countingSettingStore) Read(ctx context.Context, tenantID string, def settings.Definition) (settings.BoolResult, error) {
	c.reads.Add(1)
	if c.onRead != nil {
		c.onRead(ctx, tenantID, def)
	}
	if c.failRead.Load() {
		return settings.BoolResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, "db down"))
	}
	return c.inner.Read(ctx, tenantID, def)
}

func (c *countingSettingStore) Update(ctx context.Context, tenantID string, actor settingsActor, def settings.Definition, value bool, expectedVersion int64) (managedSettingWriteResult, error) {
	c.updates.Add(1)
	if c.failWrite.Load() {
		return managedSettingWriteResult{}, xerr.ToGrpcError(xerr.NewCodeError(xerr.SettingsUnavailable, "db write down"))
	}
	return c.inner.Update(ctx, tenantID, actor, def, value, expectedVersion)
}

type faultyRedisProxy struct {
	inner         *zeroredis.Redis
	failGets      atomic.Bool
	failEvalCount atomic.Int32
}

func (f *faultyRedisProxy) GetCtx(ctx context.Context, key string) (string, error) {
	if f.failGets.Load() {
		return "", errors.New("simulated redis get outage")
	}
	return f.inner.GetCtx(ctx, key)
}

func (f *faultyRedisProxy) DelCtx(ctx context.Context, keys ...string) (int, error) {
	if f.failGets.Load() {
		return 0, errors.New("simulated redis del outage")
	}
	return f.inner.DelCtx(ctx, keys...)
}

func (f *faultyRedisProxy) EvalCtx(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	for {
		cur := f.failEvalCount.Load()
		if cur <= 0 {
			break
		}
		if f.failEvalCount.CompareAndSwap(cur, cur-1) {
			return nil, errors.New("simulated redis eval failure")
		}
	}
	return f.inner.EvalCtx(ctx, script, keys, args...)
}

func setupSettingsFixtureDB(t *testing.T) (*SystemServer, *countingSettingStore, *faultyRedisProxy, *miniredis.Miniredis, map[string]rpc.ServiceCallerPolicy) {
	t.Helper()
	_, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.SettingAudit{}))

	// 准备两个正常租户与一个冻结租户
	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 901, TenantID: "100001", TenantName: "租户一", Status: 1},
		{ID: 902, TenantID: "100002", TenantName: "租户二", Status: 1},
		{ID: 903, TenantID: "100003", TenantName: "冻结租户", Status: 2},
	}).Error)

	// 角色与用户：租户 100001 的管理员 (id=100, 读写权限)、只读员 (id=101, 仅查看)、普通用户 (id=102, 无设置权限，甚至有通配符 *)、冻结用户 (id=103)
	// 租户 100002 的管理员 (id=200, 读写权限)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&[]model.Role{
		{ID: 501, TenantID: "100001", RoleName: "VPN配置管理员", RoleAlias: "vpn_cfg_mgr", Status: 1, DataScopeType: 1},
		{ID: 502, TenantID: "100001", RoleName: "VPN配置只读", RoleAlias: "vpn_cfg_ro", Status: 1, DataScopeType: 1},
		{ID: 503, TenantID: "100001", RoleName: "通配符角色", RoleAlias: "wildcard_user", Status: 1, DataScopeType: 1},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100002")).Create(&model.Role{
		ID: 504, TenantID: "100002", RoleName: "租户二管理员", RoleAlias: "t2_mgr", Status: 1, DataScopeType: 1,
	}).Error)

	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 600, Code: "vpnSettings", Path: vpnv1.SettingsMenuPath, Component: "views/vpn/settings", Category: 1, Status: 1},
		{ID: 601, ParentID: 600, Code: "vpn_settings_view", Action: vpnv1.PermissionSettingsView, Category: 2, Status: 1},
		{ID: 602, ParentID: 600, Code: "vpn_settings_edit", Action: vpnv1.PermissionSettingsEdit, Category: 2, Status: 1},
		{ID: 603, ParentID: 600, Code: "wildcard_perm", Action: "*", Category: 2, Status: 1},
		{ID: 604, ParentID: 600, Code: "demo_view", Action: testDemoSettingDef.ViewPermission, Category: 2, Status: 1},
		{ID: 605, ParentID: 600, Code: "demo_edit", Action: testDemoSettingDef.EditPermission, Category: 2, Status: 1},
	}).Error)

	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 700, RoleID: 501, MenuID: 600}, {ID: 701, RoleID: 501, MenuID: 601}, {ID: 702, RoleID: 501, MenuID: 602},
		{ID: 703, RoleID: 501, MenuID: 604}, {ID: 704, RoleID: 501, MenuID: 605},
		{ID: 705, RoleID: 502, MenuID: 600}, {ID: 706, RoleID: 502, MenuID: 601},
		{ID: 707, RoleID: 503, MenuID: 600}, {ID: 708, RoleID: 503, MenuID: 603},
		{ID: 709, RoleID: 504, MenuID: 600}, {ID: 710, RoleID: 504, MenuID: 601}, {ID: 711, RoleID: 504, MenuID: 602},
	}).Error)

	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&[]model.User{
		{ID: 100, TenantID: "100001", Account: "cfg_mgr", Name: "配置管理", RoleID: "501", Status: 1},
		{ID: 101, TenantID: "100001", Account: "cfg_ro", Name: "配置只读", RoleID: "502", Status: 1},
		{ID: 102, TenantID: "100001", Account: "cfg_wild", Name: "通配用户", RoleID: "503", Status: 1},
		{ID: 103, TenantID: "100001", Account: "cfg_frozen", Name: "冻结用户", RoleID: "501", Status: 2},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100002")).Create(&model.User{
		ID: 200, TenantID: "100002", Account: "t2_mgr", Name: "租户二管理", RoleID: "504", Status: 1,
	}).Error)

	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
	proxy := &faultyRedisProxy{inner: rds}

	reg, err := settings.NewRegistry(vpnv1.OperatorGrantEnabled, testDemoSettingDef)
	require.NoError(t, err)

	callers := map[string]rpc.ServiceCallerPolicy{
		"service-vpn": {
			Caller:            "service-vpn",
			AllowedNamespaces: map[string]struct{}{"vpn": {}},
		},
		"service-demo": {
			Caller:            "service-demo",
			AllowedNamespaces: map[string]struct{}{"demo": {}},
		},
	}

	store := &countingSettingStore{inner: newGormManagedSettingStore(db)}
	srv := NewSystemServer(
		&svc.ServiceContext{DB: db},
		WithSettingsRegistry(reg),
		WithSettingsCallers(callers),
		WithSettingsRedisStore(proxy),
		WithSettingsStore(store),
		WithSettingsCacheTTL(5*time.Second),
		WithSettingsInvalidationRetry(3, 5*time.Millisecond),
	)
	return srv, store, proxy, mr, callers
}

var settingsTestRules = []rpctest.TestMachineRule{
	{
		Target:   "system",
		Methods:  []string{settingsv1.SettingsService_GetRuntimeSetting_FullMethodName},
		Scope:    "blade.rpc.system.runtime-settings",
		Callers:  []string{"vpn", "demo", "commerce"},
		Identity: "either",
	},
	{
		Target:   "system",
		Methods:  []string{settingsv1.SettingsService_GetManagedSetting_FullMethodName, settingsv1.SettingsService_UpdateManagedSetting_FullMethodName},
		Scope:    "blade.rpc.system.manage-settings",
		Callers:  []string{"vpn", "demo", "commerce", "gateway"},
		Identity: "user",
	},
}

func incomingIdentityCtx(ctx context.Context, tid string, uid int64) context.Context {
	ctx = jwt.WithClaims(tenant.WithTenant(ctx, tid), &jwt.BladeClaims{TenantID: tid, UserID: uid})
	return metadata.NewIncomingContext(ctx, metadata.Pairs(rpc.MetadataTenantID, tid, rpc.MetadataUserID, strconv.FormatInt(uid, 10)))
}

func incomingMachineUserCtx(t *testing.T, issuer *rpctest.TestMachineIssuer, callerService, tid string, uid int64) context.Context {
	t.Helper()
	srvInt := issuer.ServerInterceptor(t, "system", settingsTestRules)
	tok := issuer.SignToken(t, callerService, "service-system", jwt.RPCMachineScope, "blade.rpc.system.runtime-settings", jwt.RPCTenantScope(tid))
	md := metadata.Pairs("authorization", "Bearer "+tok, rpc.MetadataTenantID, tid, rpc.MetadataUserID, strconv.FormatInt(uid, 10))
	inCtx := jwt.WithClaims(tenant.WithTenant(metadata.NewIncomingContext(t.Context(), md), tid), &jwt.BladeClaims{TenantID: tid, UserID: uid})
	var authed context.Context
	_, err := srvInt(inCtx, nil, &grpc.UnaryServerInfo{FullMethod: settingsv1.SettingsService_GetRuntimeSetting_FullMethodName}, func(c context.Context, _ any) (any, error) {
		authed = c
		return nil, nil
	})
	require.NoError(t, err)
	return authed
}

func TestSettingsService_AuthorizationAndMenuFiltering(t *testing.T) {
	srv, _, _, _, _ := setupSettingsFixtureDB(t)
	issuer := rpctest.NewTestMachineIssuer(t, "vpn", "demo", "gateway", "system")

	// 1. 直接 gRPC 运行期鉴权校验（无机器身份拒绝）
	_, err := srv.GetRuntimeSetting(t.Context(), &settingsv1.GetRuntimeSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	_, err = srv.GetRuntimeSetting(incomingIdentityCtx(t.Context(), "100001", 100),
		&settingsv1.GetRuntimeSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 跨命名空间拒绝
	vpnCtx := incomingMachineUserCtx(t, issuer, "vpn", "100001", 100)
	demoCtx := incomingMachineUserCtx(t, issuer, "demo", "100001", 100)
	_, err = srv.GetRuntimeSetting(vpnCtx, &settingsv1.GetRuntimeSettingRequest{Key: testDemoSettingDef.Key})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 未登记键（同命名空间）拒绝
	_, err = srv.GetRuntimeSetting(vpnCtx, &settingsv1.GetRuntimeSettingRequest{Key: "vpn.unregistered.flag"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 显式租户与业务声明不一致拒绝
	mismatchCtx := jwt.WithClaims(vpnCtx, &jwt.BladeClaims{TenantID: "100002", UserID: 100})
	_, err = srv.GetRuntimeSetting(mismatchCtx, &settingsv1.GetRuntimeSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 合法读取 VPN 与 Demo 两个命名空间
	vpnRes, err := srv.GetRuntimeSetting(vpnCtx, &settingsv1.GetRuntimeSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.NoError(t, err)
	require.True(t, vpnRes.GetRecord().GetBoolValue())
	require.Equal(t, settings.SourceDefault, vpnRes.GetRecord().GetSource())

	demoRes, err := srv.GetRuntimeSetting(demoCtx, &settingsv1.GetRuntimeSettingRequest{Key: testDemoSettingDef.Key})
	require.NoError(t, err)
	require.False(t, demoRes.GetRecord().GetBoolValue())
	require.Equal(t, settings.SourceDefault, demoRes.GetRecord().GetSource())

	// 2. 管理端权限与状态校验
	// 无权限 / 通配符角色不能查看或修改
	_, err = srv.GetManagedSetting(incomingIdentityCtx(t.Context(), "100001", 102),
		&settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 只读用户能查不能改
	roCtx := incomingIdentityCtx(t.Context(), "100001", 101)
	roGet, err := srv.GetManagedSetting(roCtx, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.NoError(t, err)
	require.True(t, roGet.GetRecord().GetBoolValue())

	_, err = srv.UpdateManagedSetting(roCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             vpnv1.KeyOperatorGrantEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 冻结用户与冻结租户拒绝
	_, err = srv.GetManagedSetting(incomingIdentityCtx(t.Context(), "100001", 103),
		&settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	_, err = srv.GetManagedSetting(incomingIdentityCtx(t.Context(), "100003", 100),
		&settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	// 3. 动态导航仅对拥有 vpn:settings:view 的用户返回 /vpn/settings
	routesMgr, err := srv.GetUserRoutes(incomingIdentityCtx(t.Context(), "100001", 100), &systemv1.GetUserRoutesRequest{UserId: 100})
	require.NoError(t, err)
	require.Len(t, routesMgr.GetRoutes(), 1)
	require.Equal(t, vpnv1.SettingsMenuPath, routesMgr.GetRoutes()[0].GetPath())

	routesWild, err := srv.GetUserRoutes(incomingIdentityCtx(t.Context(), "100001", 102), &systemv1.GetUserRoutesRequest{UserId: 102})
	require.NoError(t, err)
	require.Empty(t, routesWild.GetRoutes())
}

func TestSettingsService_TwoReplicasCacheInvalidationRacesAndFallback(t *testing.T) {
	srv1, store1, proxy, mr, callers := setupSettingsFixtureDB(t)
	issuer := rpctest.NewTestMachineIssuer(t, "vpn", "demo", "gateway", "system")
	db := srv1.svcCtx.DB

	// 构造第二套 System 副本，共享同一个数据库与同一个 Redis
	store2 := &countingSettingStore{inner: newGormManagedSettingStore(db)}
	srv2 := NewSystemServer(
		&svc.ServiceContext{DB: db},
		WithSettingsCallers(callers),
		WithSettingsRedisStore(proxy),
		WithSettingsStore(store2),
		WithSettingsCacheTTL(5*time.Second),
		WithSettingsInvalidationRetry(3, 5*time.Millisecond),
	)

	mgr1 := incomingMachineUserCtx(t, issuer, "vpn", "100001", 100)
	mgr2 := incomingMachineUserCtx(t, issuer, "vpn", "100002", 200)

	// 1. 副本 1 常规读取回源并回填 Redis -> 副本 2 命中共享 Redis（0 DB 查询）
	r1, err := srv1.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.True(t, r1.GetRecord().GetBoolValue())
	require.Equal(t, int32(1), store1.reads.Load())

	r2, err := srv2.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.True(t, r2.GetRecord().GetBoolValue())
	require.Equal(t, int32(0), store2.reads.Load(), "副本 2 必须直接命中共享 Redis，不回源数据库")

	// 租户 100002 预热自己的独立缓存
	_, err = srv2.GetManagedSetting(mgr2, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.Equal(t, int32(1), store2.reads.Load())

	// 2. 失败的写事务不得破坏有效缓存
	_, err = srv1.UpdateManagedSetting(mgr1, &settingsv1.UpdateManagedSettingRequest{
		Key:             vpnv1.KeyOperatorGrantEnabled,
		ExpectedVersion: 99,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false},
	})
	require.Equal(t, codes.Aborted, status.Code(err))
	_, err = srv2.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.Equal(t, int32(1), store2.reads.Load(), "失败的数据库更新不得使有效缓存失效")

	// 3. 副本 1 提交修改为 false (v1) -> 精确失效租户 100001 -> 副本 2 读取到新值，租户 100002 缓存依然命中
	upd1, err := srv1.UpdateManagedSetting(mgr1, &settingsv1.UpdateManagedSettingRequest{
		Key:             vpnv1.KeyOperatorGrantEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false},
	})
	require.NoError(t, err)
	require.False(t, upd1.GetRecord().GetBoolValue())
	require.Equal(t, int64(1), upd1.GetRecord().GetVersion())

	r2After, err := srv2.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.False(t, r2After.GetRecord().GetBoolValue())
	require.Equal(t, int64(1), r2After.GetRecord().GetVersion())
	require.Equal(t, int32(2), store2.reads.Load())

	// 租户 100002 依然命中旧缓存，不回源
	r2Other, err := srv2.GetManagedSetting(mgr2, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.True(t, r2Other.GetRecord().GetBoolValue())
	require.Equal(t, int32(2), store2.reads.Load())

	// 4. 慢回填与失效竞态：清空租户 100001 缓存后，让副本 1 回源暂停在 v1，期间副本 2 提交 v2 (true) 并失效
	dataKey, _ := settingCacheKeys("100001", vpnv1.OperatorGrantEnabled)
	mr.Del(dataKey)

	inLoader := make(chan struct{})
	releaseLoader := make(chan struct{})
	store1.onRead = func(context.Context, string, settings.Definition) {
		close(inLoader)
		<-releaseLoader
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = srv1.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	}()
	<-inLoader

	_, err = srv2.UpdateManagedSetting(mgr1, &settingsv1.UpdateManagedSettingRequest{
		Key:             vpnv1.KeyOperatorGrantEnabled,
		ExpectedVersion: 1,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.NoError(t, err)
	close(releaseLoader)
	wg.Wait()
	store1.onRead = nil

	// 慢回填 v1 不得覆盖或写入 Redis；副本 2 再次查询读到最新 v2
	r2Race, err := srv2.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.True(t, r2Race.GetRecord().GetBoolValue())
	require.Equal(t, int64(2), r2Race.GetRecord().GetVersion())

	// 5. 慢回填超过 TTL 时直接跳过写缓存，避免延长陈旧有效期
	shortTTLServer := NewSystemServer(
		&svc.ServiceContext{DB: db},
		WithSettingsCallers(callers),
		WithSettingsRedisStore(proxy),
		WithSettingsStore(&countingSettingStore{
			inner: newGormManagedSettingStore(db),
			onRead: func(context.Context, string, settings.Definition) {
				time.Sleep(110 * time.Millisecond)
			},
		}),
		WithSettingsCacheTTL(80*time.Millisecond),
	)
	mr.Del(dataKey)
	_, err = shortTTLServer.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	rawAfterSlow, err := proxy.GetCtx(t.Context(), dataKey)
	require.NoError(t, err)
	require.Empty(t, rawAfterSlow, "慢回填超时后不得再写回 Redis")

	// 6. Redis 缓存损坏与 Redis 故障均回源 MySQL；失效错误有界重试并可观测
	require.NoError(t, proxy.inner.Set(dataKey, "{corrupt-json"))
	readsBefore := store1.reads.Load()
	rCorrupt, err := srv1.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.True(t, rCorrupt.GetRecord().GetBoolValue())
	require.Equal(t, readsBefore+1, store1.reads.Load())

	// 7. 失效重试成功与重试耗尽均产生指标与可观测日志，同时权威读取立即可见新值
	beforeRetryOK := testutil.ToFloat64(metrics.DefaultCollector().SettingsInvalidationsTotal.WithLabelValues("vpn", vpnv1.KeyOperatorGrantEnabled, "retry_ok"))
	proxy.failEvalCount.Store(2)
	_, err = srv1.UpdateManagedSetting(mgr1, &settingsv1.UpdateManagedSettingRequest{
		Key:             vpnv1.KeyOperatorGrantEnabled,
		ExpectedVersion: 2,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false},
	})
	require.NoError(t, err)
	require.Equal(t, beforeRetryOK+1, testutil.ToFloat64(metrics.DefaultCollector().SettingsInvalidationsTotal.WithLabelValues("vpn", vpnv1.KeyOperatorGrantEnabled, "retry_ok")))

	// 模拟失效彻底失败且 Redis 仍持旧值 true -> 权威读取直接绕过陈旧 Redis 读到 false
	require.NoError(t, proxy.inner.Set(dataKey, `{"key":"vpn.subscription.operator_grant_enabled","valueType":1,"value":true,"source":2,"version":2}`))
	beforeFailed := testutil.ToFloat64(metrics.DefaultCollector().SettingsInvalidationsTotal.WithLabelValues("vpn", vpnv1.KeyOperatorGrantEnabled, "failed"))
	proxy.failEvalCount.Store(5)
	_, err = srv1.UpdateManagedSetting(mgr1, &settingsv1.UpdateManagedSettingRequest{
		Key:             vpnv1.KeyOperatorGrantEnabled,
		ExpectedVersion: 3,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.NoError(t, err)
	proxy.failEvalCount.Store(0)
	require.Equal(t, beforeFailed+1, testutil.ToFloat64(metrics.DefaultCollector().SettingsInvalidationsTotal.WithLabelValues("vpn", vpnv1.KeyOperatorGrantEnabled, "failed")))

	// 再改回 false 后强制把旧 true 塞回 Redis，验证 ReadAuthoritative 穿透旧 Redis
	_, err = srv1.UpdateManagedSetting(mgr1, &settingsv1.UpdateManagedSettingRequest{
		Key:             vpnv1.KeyOperatorGrantEnabled,
		ExpectedVersion: 4,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false},
	})
	require.NoError(t, err)
	require.NoError(t, proxy.inner.Set(dataKey, `{"key":"vpn.subscription.operator_grant_enabled","valueType":1,"value":true,"source":2,"version":4}`))

	authRes, err := srv2.GetRuntimeSetting(mgr1, &settingsv1.GetRuntimeSettingRequest{
		Key:      vpnv1.KeyOperatorGrantEnabled,
		ReadMode: settings.ReadAuthoritative,
	})
	require.NoError(t, err)
	require.False(t, authRes.GetRecord().GetBoolValue())
	require.Equal(t, int64(5), authRes.GetRecord().GetVersion())

	// Redis 全部报错时，常规读取与权威读取均正常回源 MySQL
	proxy.failGets.Store(true)
	fallbackRes, err := srv1.GetManagedSetting(mgr1, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadCached})
	require.NoError(t, err)
	require.False(t, fallbackRes.GetRecord().GetBoolValue())
	proxy.failGets.Store(false)

	// 8. 损坏数据库记录返回 DataLoss / SettingsInvalidData
	require.NoError(t, db.Exec("UPDATE blade_param SET param_value = 'corrupt' WHERE tenant_id = '100001' AND param_key = ?", vpnv1.OperatorGrantEnabled.StorageKey()).Error)
	_, err = srv1.GetRuntimeSetting(mgr1, &settingsv1.GetRuntimeSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled, ReadMode: settings.ReadAuthoritative})
	require.Equal(t, codes.DataLoss, status.Code(err))
}

func TestSettingsService_LoopbackClientTimeoutAndSecondNamespace(t *testing.T) {
	srv, store, _, _, _ := setupSettingsFixtureDB(t)
	issuer := rpctest.NewTestMachineIssuer(t, "demo", "system")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcSrv := rpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "system", settingsTestRules)))
	settingsv1.RegisterSettingsServiceServer(grpcSrv, srv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	conn, err := rpc.DialWithConfig(
		rpc.ClientConfig{Target: lis.Addr().String(), Timeout: 2000, DisableBreaker: true},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "demo", "system", settingsTestRules)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	demoClient := settings.NewClientFromConn(conn, settings.ClientConfig{})
	actorCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 100})

	// 1. 第二命名空间完整路径验证
	res, err := demoClient.GetBool(actorCtx, testDemoSettingDef, settings.ReadCached)
	require.NoError(t, err)
	require.False(t, res.Value)
	require.Equal(t, settings.SourceDefault, res.Source)

	updated, err := demoClient.UpdateManagedBool(actorCtx, testDemoSettingDef, true, 0)
	require.NoError(t, err)
	require.True(t, updated.Value)
	require.Equal(t, int64(1), updated.Version)

	res2, err := demoClient.GetBool(actorCtx, testDemoSettingDef, settings.ReadAuthoritative)
	require.NoError(t, err)
	require.True(t, res2.Value)
	require.Equal(t, int64(1), res2.Version)

	// 2. 服务端慢查询导致客户端超时返回 ErrTimeout
	store.onRead = func(ctx context.Context, _ string, _ settings.Definition) {
		select {
		case <-time.After(150 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	timeoutCtx, cancel := context.WithTimeout(actorCtx, 25*time.Millisecond)
	defer cancel()
	_, err = demoClient.GetBool(timeoutCtx, testDemoSettingDef, settings.ReadAuthoritative)
	require.ErrorIs(t, err, settings.ErrTimeout)
}

func TestRuntimeSettingsMachineAuthorization(t *testing.T) {
	_, store, _, _, callers := setupSettingsFixtureDB(t)
	policy := callers["service-vpn"]
	policy.AllowedTenants = map[string]struct{}{tenant.DefaultTenantID: {}, "100001": {}}
	callers["service-vpn"] = policy
	srv := NewSystemServer(&svc.ServiceContext{}, WithSettingsCallers(callers), WithSettingsStore(store))
	issuer := rpctest.NewTestMachineIssuer(t, "vpn", "system")
	srvInt := issuer.ServerInterceptor(t, "system", settingsTestRules)
	method := &grpc.UnaryServerInfo{FullMethod: settingsv1.SettingsService_GetRuntimeSetting_FullMethodName}

	makeMD := func(tid string) metadata.MD {
		tok := issuer.SignToken(t, "vpn", "service-system", jwt.RPCMachineScope, "blade.rpc.system.runtime-settings", jwt.RPCTenantScope(tid))
		return metadata.Pairs("authorization", "Bearer "+tok, rpc.MetadataTenantID, tid)
	}
	call := func(t *testing.T, md metadata.MD, key string) (*settingsv1.GetRuntimeSettingResponse, error) {
		t.Helper()
		ctx := metadata.NewIncomingContext(t.Context(), md)
		out, err := rpc.ServerUnaryInterceptor()(ctx, &settingsv1.GetRuntimeSettingRequest{Key: key}, method,
			func(ctx context.Context, req any) (any, error) {
				return srvInt(ctx, req, method, func(authCtx context.Context, r any) (any, error) {
					return srv.GetRuntimeSetting(authCtx, r.(*settingsv1.GetRuntimeSettingRequest))
				})
			})
		if err != nil {
			return nil, err
		}
		return out.(*settingsv1.GetRuntimeSettingResponse), nil
	}

	base := makeMD(tenant.DefaultTenantID)
	allowed, err := call(t, base, vpnv1.KeyCommerceFulfillmentEnabled)
	require.NoError(t, err)
	require.True(t, allowed.GetRecord().GetBoolValue())

	// 伪造不完整/多值用户头被机器鉴权拒绝
	for _, key := range []string{rpc.MetadataUserID, rpc.MetadataDeptID, rpc.MetadataRoleID, rpc.MetadataRoleName, rpc.MetadataAccount, rpc.MetadataUserName, rpc.MetadataNickName} {
		for _, values := range [][]string{{""}, {"1", "1"}} {
			md := base.Copy()
			md.Set(key, values...)
			_, err := call(t, md, vpnv1.KeyCommerceFulfillmentEnabled)
			require.Equal(t, codes.PermissionDenied, status.Code(err), "%s: %v", key, values)
		}
	}
	for _, values := range [][]string{nil, {""}, {tenant.DefaultTenantID, tenant.DefaultTenantID}} {
		md := base.Copy()
		md[rpc.MetadataTenantID] = values
		_, err := call(t, md, vpnv1.KeyCommerceFulfillmentEnabled)
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}
	_, err = call(t, makeMD("100002"), vpnv1.KeyCommerceFulfillmentEnabled)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = call(t, base, vpnv1.KeyOperatorGrantEnabled)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = call(t, base, "commerce.fulfillment.vpn.sales_enabled")
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = srv.GetRuntimeSetting(incomingMachineUserCtx(t, issuer, "vpn", "100001", 101), &settingsv1.GetRuntimeSettingRequest{Key: vpnv1.KeyOperatorGrantEnabled})
	require.NoError(t, err)

	// 无机器令牌调用管理端设置接口必须拒绝
	ctx := metadata.NewIncomingContext(tenant.WithTenant(t.Context(), tenant.DefaultTenantID), metadata.Pairs(rpc.MetadataTenantID, tenant.DefaultTenantID))
	_, err = srv.GetManagedSetting(ctx, &settingsv1.GetManagedSettingRequest{Key: vpnv1.KeyCommerceFulfillmentEnabled})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = srv.UpdateManagedSetting(ctx, &settingsv1.UpdateManagedSettingRequest{Key: vpnv1.KeyCommerceFulfillmentEnabled,
		Value: &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false}})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestSettingsService_PaymentDirectPayEnabled(t *testing.T) {
	def, ok := DefaultSettingsRegistry().Lookup(commercev1.PaymentDirectPayEnabled.Key)
	require.True(t, ok, "PaymentDirectPayEnabled 必须注册在 DefaultSettingsRegistry")
	require.False(t, def.DefaultBool)
	require.Equal(t, commercev1.PermissionPaymentSettingsView, def.ViewPermission)
	require.Equal(t, commercev1.PermissionPaymentSettingsEdit, def.EditPermission)

	fixture, _, _, _, _ := setupSettingsFixtureDB(t)
	db := fixture.svcCtx.DB
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 931, Code: "direct_pay_view", Category: 2, Action: commercev1.PermissionPaymentSettingsView, Status: 1},
		{ID: 932, Code: "direct_pay_edit", Category: 2, Action: commercev1.PermissionPaymentSettingsEdit, Status: 1},
	}).Error)
	// Role 501 (user 100) 拥有 view + edit；Role 502 (user 101) 仅拥有 view；Role 503 (user 102) 仅通配符。
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 941, RoleID: 501, MenuID: 931},
		{ID: 942, RoleID: 501, MenuID: 932},
		{ID: 943, RoleID: 502, MenuID: 931},
	}).Error)

	callers := map[string]rpc.ServiceCallerPolicy{
		"service-commerce": {Caller: "service-commerce", AllowedNamespaces: map[string]struct{}{"commerce": {}}},
	}
	srv := NewSystemServer(fixture.svcCtx, WithSettingsCallers(callers))
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "system")

	mgrCtx := incomingMachineUserCtx(t, issuer, "commerce", "100001", 100)
	roCtx := incomingMachineUserCtx(t, issuer, "commerce", "100001", 101)
	wildCtx := incomingMachineUserCtx(t, issuer, "commerce", "100001", 102)

	// 1. 缺省值为 false、SourceDefault、Version=0
	rtRes, err := srv.GetRuntimeSetting(mgrCtx, &settingsv1.GetRuntimeSettingRequest{
		Key:      commercev1.PaymentDirectPayEnabled.Key,
		ReadMode: settings.ReadAuthoritative,
	})
	require.NoError(t, err)
	require.False(t, rtRes.GetRecord().GetBoolValue())
	require.Equal(t, settings.SourceDefault, rtRes.GetRecord().GetSource())
	require.Zero(t, rtRes.GetRecord().GetVersion())

	// 2. 无权限与只读权限校验
	_, err = srv.GetManagedSetting(wildCtx, &settingsv1.GetManagedSettingRequest{
		Key:      commercev1.PaymentDirectPayEnabled.Key,
		ReadMode: settings.ReadAuthoritative,
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	roGet, err := srv.GetManagedSetting(roCtx, &settingsv1.GetManagedSettingRequest{
		Key:      commercev1.PaymentDirectPayEnabled.Key,
		ReadMode: settings.ReadAuthoritative,
	})
	require.NoError(t, err)
	require.False(t, roGet.GetRecord().GetBoolValue())

	_, err = srv.UpdateManagedSetting(roCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             commercev1.PaymentDirectPayEnabled.Key,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 管理员 CAS 更新及版本冲突拦截
	updRes, err := srv.UpdateManagedSetting(mgrCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             commercev1.PaymentDirectPayEnabled.Key,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.NoError(t, err)
	require.True(t, updRes.GetRecord().GetBoolValue())
	require.EqualValues(t, 1, updRes.GetRecord().GetVersion())

	_, err = srv.UpdateManagedSetting(mgrCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             commercev1.PaymentDirectPayEnabled.Key,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false},
	})
	require.ErrorIs(t, settings.MapGRPCError("update", commercev1.PaymentDirectPayEnabled.Key, err), settings.ErrVersionConflict)

	latestRes, err := srv.GetManagedSetting(mgrCtx, &settingsv1.GetManagedSettingRequest{
		Key:      commercev1.PaymentDirectPayEnabled.Key,
		ReadMode: settings.ReadAuthoritative,
	})
	require.NoError(t, err)
	require.True(t, latestRes.GetRecord().GetBoolValue())
	require.EqualValues(t, 1, latestRes.GetRecord().GetVersion())
}

func TestGormManagedSettingStore_ContextTimeoutMapsToDeadlineExceeded(t *testing.T) {
	_, store, _, _, _ := setupSettingsFixtureDB(t)
	expiredCtx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()

	_, err := store.Read(expiredCtx, "100001", testDemoSettingDef)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.ErrorIs(t, settings.MapGRPCError("GetRuntimeSetting", testDemoSettingDef.Key, err), settings.ErrTimeout)
}
