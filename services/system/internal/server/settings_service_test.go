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
	authv1 "github.com/go-blade/api/proto/auth/v1"
	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/metrics"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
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

func (f *faultyRedisProxy) SetexCtx(ctx context.Context, key, value string, seconds int) error {
	if f.failGets.Load() {
		return errors.New("simulated redis setex outage")
	}
	return f.inner.SetexCtx(ctx, key, value, seconds)
}

func (f *faultyRedisProxy) DelCtx(ctx context.Context, keys ...string) (int, error) {
	if f.failGets.Load() {
		return 0, errors.New("simulated redis del outage")
	}
	return f.inner.DelCtx(ctx, keys...)
}

func (f *faultyRedisProxy) ScriptRunCtx(ctx context.Context, script *zeroredis.Script, keys []string, args ...any) (any, error) {
	for {
		cur := f.failEvalCount.Load()
		if cur <= 0 {
			break
		}
		if f.failEvalCount.CompareAndSwap(cur, cur-1) {
			return nil, errors.New("simulated redis script failure")
		}
	}
	return f.inner.ScriptRunCtx(ctx, script, keys, args...)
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
		Callers:  []string{"auth", "vpn", "demo", "commerce"},
		Identity: "either",
	},
	{
		Target:   "system",
		Methods:  []string{settingsv1.SettingsService_GetManagedSetting_FullMethodName, settingsv1.SettingsService_UpdateManagedSetting_FullMethodName},
		Scope:    "blade.rpc.system.manage-settings",
		Callers:  []string{"auth", "vpn", "demo", "commerce", "gateway"},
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

func TestDefaultSettingsRegistry_AuthDefinitions(t *testing.T) {
	reg := DefaultSettingsRegistry()
	require.NotNil(t, reg)

	defs := reg.Definitions()
	require.Len(t, defs, 11, "DefaultSettingsRegistry 应包含 auth(3) + commerce(4) + vpn(4) 共 11 项受管开关")

	wantAuth := []struct {
		key         string
		defaultBool bool
	}{
		{key: authv1.KeyRegisterEnabled, defaultBool: false},
		{key: authv1.KeyPasswordResetEnabled, defaultBool: true},
		{key: authv1.KeyRememberLoginEnabled, defaultBool: true},
	}
	for _, tc := range wantAuth {
		def, ok := reg.Lookup(tc.key)
		require.True(t, ok, "DefaultSettingsRegistry 缺少认证开关 %s", tc.key)
		require.Equal(t, authv1.SettingsNamespace, def.Namespace)
		require.Equal(t, tc.defaultBool, def.DefaultBool)
		require.True(t, def.AllowServicePrincipal)
		require.Equal(t, settings.ReadAuthoritative, def.DefaultReadMode)
		require.Equal(t, []settings.ReadMode{settings.ReadCached, settings.ReadAuthoritative}, def.AllowedReadModes)
		require.Equal(t, authv1.PermissionSettingsView, def.ViewPermission)
		require.Equal(t, authv1.PermissionSettingsEdit, def.EditPermission)
	}
}

func TestSettingsService_AuthSwitchesAndNamespaceIsolation(t *testing.T) {
	fixture, _, proxy, _, _ := setupSettingsFixtureDB(t)
	db := fixture.svcCtx.DB

	// 准备认证开关及系统设置文档精确权限按钮
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 1511, Code: "auth_settings_view", Category: 2, Action: authv1.PermissionSettingsView, Status: 1},
		{ID: 1512, Code: "auth_settings_edit", Category: 2, Action: authv1.PermissionSettingsEdit, Status: 1},
		{ID: 1502, Code: "settings_general_view", Category: 2, Action: "system:settings:general:view", Status: 1},
		{ID: 1503, Code: "settings_general_edit", Category: 2, Action: "system:settings:general:edit", Status: 1},
		{ID: 1505, Code: "settings_security_view", Category: 2, Action: "system:settings:security:view", Status: 1},
		{ID: 1506, Code: "settings_security_edit", Category: 2, Action: "system:settings:security:edit", Status: 1},
		{ID: 1508, Code: "settings_legal_view", Category: 2, Action: "system:settings:legal:view", Status: 1},
		{ID: 1509, Code: "settings_legal_edit", Category: 2, Action: "system:settings:legal:edit", Status: 1},
	}).Error)

	// Role 501 (user 100, tenant 100001): auth view+edit + 6 个设置文档权限；
	// Role 502 (user 101, tenant 100001): 仅 auth view；
	// Role 503 (user 102, tenant 100001): 仅通配符 *；
	// Role 504 (user 200, tenant 100002): auth view+edit；
	// Role 505 (user 104, tenant 100001): DataScopeType=5(本人) 但持有精确 auth:settings:view 与 system:settings:general:edit。
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&model.Role{
		ID: 505, TenantID: "100001", RoleName: "设置专员", RoleAlias: "settings_specialist", Status: 1, DataScopeType: 5,
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&model.User{
		ID: 104, TenantID: "100001", Account: "settings_spec", Name: "设置专员", RoleID: "505", Status: 1,
	}).Error)

	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 1701, RoleID: 501, MenuID: 1511}, {ID: 1702, RoleID: 501, MenuID: 1512},
		{ID: 1703, RoleID: 501, MenuID: 1502}, {ID: 1704, RoleID: 501, MenuID: 1503},
		{ID: 1705, RoleID: 501, MenuID: 1505}, {ID: 1706, RoleID: 501, MenuID: 1506},
		{ID: 1707, RoleID: 501, MenuID: 1508}, {ID: 1708, RoleID: 501, MenuID: 1509},
		{ID: 1709, RoleID: 502, MenuID: 1511},
		{ID: 1710, RoleID: 504, MenuID: 1511}, {ID: 1711, RoleID: 504, MenuID: 1512},
		{ID: 1712, RoleID: 505, MenuID: 1511}, {ID: 1713, RoleID: 505, MenuID: 1503},
	}).Error)

	callers := map[string]rpc.ServiceCallerPolicy{
		"service-auth":     {Caller: "service-auth", AllowedNamespaces: map[string]struct{}{"auth": {}}},
		"service-vpn":      {Caller: "service-vpn", AllowedNamespaces: map[string]struct{}{"vpn": {}}},
		"service-commerce": {Caller: "service-commerce", AllowedNamespaces: map[string]struct{}{"commerce": {}}},
	}
	store := &countingSettingStore{inner: newGormManagedSettingStore(db)}
	srv := NewSystemServer(
		fixture.svcCtx,
		WithSettingsCallers(callers),
		WithSettingsRedisStore(proxy),
		WithSettingsStore(store),
		WithSettingsCacheTTL(5*time.Second),
	)

	issuer := rpctest.NewTestMachineIssuer(t, "auth", "vpn", "commerce", "gateway", "system")
	srvInt := issuer.ServerInterceptor(t, "system", settingsTestRules)
	rtMethod := &grpc.UnaryServerInfo{FullMethod: settingsv1.SettingsService_GetRuntimeSetting_FullMethodName}

	callRuntimeMachineOnly := func(callerService, tid, key string, mode settings.ReadMode) (*settingsv1.GetRuntimeSettingResponse, error) {
		tok := issuer.SignToken(t, callerService, "service-system", jwt.RPCMachineScope, "blade.rpc.system.runtime-settings", jwt.RPCTenantScope(tid))
		md := metadata.Pairs("authorization", "Bearer "+tok, rpc.MetadataTenantID, tid)
		inCtx := metadata.NewIncomingContext(t.Context(), md)
		out, err := rpc.ServerUnaryInterceptor()(inCtx, &settingsv1.GetRuntimeSettingRequest{Key: key, ReadMode: mode}, rtMethod,
			func(ctx context.Context, req any) (any, error) {
				return srvInt(ctx, req, rtMethod, func(authCtx context.Context, r any) (any, error) {
					return srv.GetRuntimeSetting(authCtx, r.(*settingsv1.GetRuntimeSettingRequest))
				})
			})
		if err != nil {
			return nil, err
		}
		return out.(*settingsv1.GetRuntimeSettingResponse), nil
	}

	// 1. service-auth 使用机器主体（无用户身份）读取全部 3 个 auth.* 开关默认值成功
	regRes, err := callRuntimeMachineOnly("auth", "100001", authv1.KeyRegisterEnabled, settings.ReadAuthoritative)
	require.NoError(t, err)
	require.False(t, regRes.GetRecord().GetBoolValue())
	require.Equal(t, settings.SourceDefault, regRes.GetRecord().GetSource())

	resetRes, err := callRuntimeMachineOnly("auth", "100001", authv1.KeyPasswordResetEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.True(t, resetRes.GetRecord().GetBoolValue())
	require.Equal(t, settings.SourceDefault, resetRes.GetRecord().GetSource())

	remRes, err := callRuntimeMachineOnly("auth", "100001", authv1.KeyRememberLoginEnabled, settings.ReadAuthoritative)
	require.NoError(t, err)
	require.True(t, remRes.GetRecord().GetBoolValue())

	// 2. 跨命名空间严格隔离：vpn/commerce 读 auth.* 拒，auth 读 vpn.*/commerce.* 拒
	for _, otherCaller := range []string{"vpn", "commerce"} {
		_, err = callRuntimeMachineOnly(otherCaller, "100001", authv1.KeyRegisterEnabled, settings.ReadAuthoritative)
		require.Equal(t, codes.PermissionDenied, status.Code(err), "%s 不得读取 auth.*", otherCaller)
	}
	for _, foreignKey := range []string{vpnv1.KeyCommerceFulfillmentEnabled, commercev1.PaymentRechargeEnabled.Key} {
		_, err = callRuntimeMachineOnly("auth", "100001", foreignKey, settings.ReadAuthoritative)
		require.Equal(t, codes.PermissionDenied, status.Code(err), "service-auth 不得读取 %s", foreignKey)
	}

	// service-commerce 不可借 GetManagedSetting/UpdateManagedSetting 读取或修改 auth.*
	commerceUserCtx := incomingMachineUserCtx(t, issuer, "commerce", "100001", 100)
	_, err = srv.GetManagedSetting(commerceUserCtx, &settingsv1.GetManagedSettingRequest{Key: authv1.KeyRegisterEnabled})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = srv.UpdateManagedSetting(commerceUserCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             authv1.KeyRegisterEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. 管理端精确权限（auth:settings:view/edit）校验与多租户隔离
	mgrCtx := incomingIdentityCtx(t.Context(), "100001", 100)
	roCtx := incomingIdentityCtx(t.Context(), "100001", 101)
	wildCtx := incomingIdentityCtx(t.Context(), "100001", 102)
	t2MgrCtx := incomingIdentityCtx(t.Context(), "100002", 200)

	_, err = srv.GetManagedSetting(wildCtx, &settingsv1.GetManagedSettingRequest{Key: authv1.KeyRegisterEnabled})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	roRead, err := srv.GetManagedSetting(roCtx, &settingsv1.GetManagedSettingRequest{Key: authv1.KeyRegisterEnabled})
	require.NoError(t, err)
	require.False(t, roRead.GetRecord().GetBoolValue())

	_, err = srv.UpdateManagedSetting(roCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             authv1.KeyRegisterEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	updReg, err := srv.UpdateManagedSetting(mgrCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             authv1.KeyRegisterEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.NoError(t, err)
	require.True(t, updReg.GetRecord().GetBoolValue())
	require.Equal(t, settings.SourceExplicit, updReg.GetRecord().GetSource())
	require.EqualValues(t, 1, updReg.GetRecord().GetVersion())

	// 过期版本冲突返回 48302
	_, err = srv.UpdateManagedSetting(mgrCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             authv1.KeyRegisterEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: false},
	})
	require.ErrorIs(t, settings.MapGRPCError("update", authv1.KeyRegisterEnabled, err), settings.ErrVersionConflict)

	// 租户 100001 运行期读到新值 true，租户 100002 保持缺省 false
	rtT1, err := callRuntimeMachineOnly("auth", "100001", authv1.KeyRegisterEnabled, settings.ReadAuthoritative)
	require.NoError(t, err)
	require.True(t, rtT1.GetRecord().GetBoolValue())
	require.EqualValues(t, 1, rtT1.GetRecord().GetVersion())

	rtT2, err := srv.GetManagedSetting(t2MgrCtx, &settingsv1.GetManagedSettingRequest{Key: authv1.KeyRegisterEnabled, ReadMode: settings.ReadAuthoritative})
	require.NoError(t, err)
	require.False(t, rtT2.GetRecord().GetBoolValue())
	require.Equal(t, settings.SourceDefault, rtT2.GetRecord().GetSource())

	// 4. ResolveBusinessAccess 对全部新增设置中心权限码执行精确校验与整租户 AllData=true 放行
	newSettingPerms := []string{
		authv1.PermissionSettingsView,
		authv1.PermissionSettingsEdit,
		"system:settings:general:view",
		"system:settings:general:edit",
		"system:settings:security:view",
		"system:settings:security:edit",
		"system:settings:legal:view",
		"system:settings:legal:edit",
	}
	for _, perm := range newSettingPerms {
		// 通配符角色拒绝
		_, err = srv.ResolveBusinessAccess(wildCtx, &systemv1.ResolveBusinessAccessRequest{Permission: perm})
		require.Equal(t, codes.PermissionDenied, status.Code(err), "通配符不得绕过 %s", perm)

		// 精确授权角色放行且 AllData=true
		resolved, resErr := srv.ResolveBusinessAccess(mgrCtx, &systemv1.ResolveBusinessAccessRequest{Permission: perm})
		require.NoError(t, resErr, "精确授权 %s 应放行", perm)
		require.True(t, resolved.GetAllowed())
		require.True(t, resolved.GetAllData())
	}

	// DataScopeType=5 的非超管专员持有精确设置权限时，同样返回 AllData=true；未获授权的相邻设置权限被拒
	specCtx := incomingIdentityCtx(t.Context(), "100001", 104)
	specResolved, err := srv.ResolveBusinessAccess(specCtx, &systemv1.ResolveBusinessAccessRequest{Permission: "system:settings:general:edit"})
	require.NoError(t, err)
	require.True(t, specResolved.GetAllowed())
	require.True(t, specResolved.GetAllData())

	_, err = srv.ResolveBusinessAccess(specCtx, &systemv1.ResolveBusinessAccessRequest{Permission: "system:settings:legal:view"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestSettingsService_ListFeatureSettings_ExactRBACAndDomainFilter(t *testing.T) {
	fixture, _, proxy, mr, _ := setupSettingsFixtureDB(t)
	db := fixture.svcCtx.DB

	// 准备覆盖 5 组精确权限的按钮定义（复用 fixture 中已存在的 601/602 作为 vpn:settings:view/edit）
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 1601, Code: "feat_auth_view", Category: 2, Action: authv1.PermissionSettingsView, Status: 1},
		{ID: 1602, Code: "feat_auth_edit", Category: 2, Action: authv1.PermissionSettingsEdit, Status: 1},
		{ID: 1603, Code: "feat_commerce_view", Category: 2, Action: commercev1.PermissionSettingsView, Status: 1},
		{ID: 1604, Code: "feat_commerce_edit", Category: 2, Action: commercev1.PermissionSettingsEdit, Status: 1},
		{ID: 1605, Code: "feat_payment_view", Category: 2, Action: commercev1.PermissionPaymentSettingsView, Status: 1},
		{ID: 1606, Code: "feat_payment_edit", Category: 2, Action: commercev1.PermissionPaymentSettingsEdit, Status: 1},
		{ID: 1607, Code: "feat_promo_view", Category: 2, Action: commercev1.PermissionPromoView, Status: 1},
		{ID: 1608, Code: "feat_promo_edit", Category: 2, Action: commercev1.PermissionPromoEdit, Status: 1},
	}).Error)

	// 补充角色：
	// - Role 501 (user 100): 全部 5 组 view + edit（11 项全可见全可改）
	// - Role 510 (user 110): 混合角色 — auth 只读 + payment 读写 + vpn 只读（共 9 项，不含 commerce sales 与 promo）
	// - Role 511 (user 111): 仅有 auth:settings:edit 而无 auth:settings:view（应返回空列表）
	// - Role 503 (user 102): 通配符 *（应返回空列表）
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&[]model.Role{
		{ID: 510, TenantID: "100001", RoleName: "混合开关角色", RoleAlias: "mixed_feat", Status: 1, DataScopeType: 5},
		{ID: 511, TenantID: "100001", RoleName: "仅写无读角色", RoleAlias: "edit_only_feat", Status: 1, DataScopeType: 5},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&[]model.User{
		{ID: 110, TenantID: "100001", Account: "mixed_u", Name: "混合角色", RoleID: "510", Status: 1},
		{ID: 111, TenantID: "100001", Account: "edit_only_u", Name: "仅写角色", RoleID: "511", Status: 1},
	}).Error)

	require.NoError(t, db.Create(&[]model.RoleMenu{
		// Role 501: 补齐 auth + commerce + payment + promo（vpn 601/602 已存在）
		{ID: 1801, RoleID: 501, MenuID: 1601}, {ID: 1802, RoleID: 501, MenuID: 1602},
		{ID: 1803, RoleID: 501, MenuID: 1603}, {ID: 1804, RoleID: 501, MenuID: 1604},
		{ID: 1805, RoleID: 501, MenuID: 1605}, {ID: 1806, RoleID: 501, MenuID: 1606},
		{ID: 1807, RoleID: 501, MenuID: 1607}, {ID: 1808, RoleID: 501, MenuID: 1608},
		// Role 510: auth view + payment view/edit + vpn view
		{ID: 1811, RoleID: 510, MenuID: 1601},
		{ID: 1812, RoleID: 510, MenuID: 1605}, {ID: 1813, RoleID: 510, MenuID: 1606},
		{ID: 1814, RoleID: 510, MenuID: 601},
		// Role 511: 仅 auth edit（无 view）
		{ID: 1821, RoleID: 511, MenuID: 1602},
	}).Error)

	var readKeysMu sync.Mutex
	var readKeys []string
	store := &countingSettingStore{
		inner: newGormManagedSettingStore(db),
		onRead: func(_ context.Context, _ string, def settings.Definition) {
			readKeysMu.Lock()
			readKeys = append(readKeys, def.Key)
			readKeysMu.Unlock()
		},
	}
	resetReadLog := func() {
		readKeysMu.Lock()
		readKeys = nil
		readKeysMu.Unlock()
		store.reads.Store(0)
	}
	snapshotReadKeys := func() []string {
		readKeysMu.Lock()
		defer readKeysMu.Unlock()
		return append([]string(nil), readKeys...)
	}

	srv := NewSystemServer(
		fixture.svcCtx,
		WithSettingsRedisStore(proxy),
		WithSettingsStore(store),
		WithSettingsCacheTTL(5*time.Second),
	)

	fullCtx := incomingIdentityCtx(t.Context(), "100001", 100)
	mixedCtx := incomingIdentityCtx(t.Context(), "100001", 110)
	editOnlyCtx := incomingIdentityCtx(t.Context(), "100001", 111)
	wildCtx := incomingIdentityCtx(t.Context(), "100001", 102)
	frozenUserCtx := incomingIdentityCtx(t.Context(), "100001", 103)
	frozenTenantCtx := incomingIdentityCtx(t.Context(), "100003", 100)

	// 先显式修改 auth.register.enabled = true (v1)，验证 source/version/updatedAt/updatedBy 透传
	_, err := srv.UpdateManagedSetting(fullCtx, &settingsv1.UpdateManagedSettingRequest{
		Key:             authv1.KeyRegisterEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.NoError(t, err)

	// 1. 全权限管理员查询：返回全部 11 项，包含精确 domain / high_risk_close / can_edit / cache_max_age_seconds / source
	resetReadLog()
	fullResp, err := srv.ListFeatureSettings(fullCtx, &settingsv1.ListFeatureSettingsRequest{Mode: "cached"})
	require.NoError(t, err)
	require.Len(t, fullResp.GetItems(), 11)

	itemByKey := make(map[string]*settingsv1.FeatureSettingItem, len(fullResp.GetItems()))
	for _, item := range fullResp.GetItems() {
		itemByKey[item.GetKey()] = item
		require.True(t, item.GetCanEdit(), "全权限角色对 %s 应具备 canEdit", item.GetKey())
		require.NotEmpty(t, item.GetDisplayName())
		require.NotEmpty(t, item.GetDescription())
	}

	// 验证显式保存项元数据
	regItem := itemByKey[authv1.KeyRegisterEnabled]
	require.NotNil(t, regItem)
	require.Equal(t, "auth", regItem.GetDomain())
	require.True(t, regItem.GetEnabled())
	require.Equal(t, "tenant", regItem.GetSource())
	require.EqualValues(t, 1, regItem.GetVersion())
	require.NotEmpty(t, regItem.GetUpdatedAt())
	require.EqualValues(t, 100, regItem.GetUpdatedBy())
	require.EqualValues(t, 5, regItem.GetCacheMaxAgeSeconds())
	require.True(t, regItem.GetHighRiskClose())

	// 验证全部 4 项高危开关与其余 7 项非高危开关精确标记
	highRiskKeys := map[string]bool{
		authv1.KeyRegisterEnabled:              true,
		commercev1.PaymentRechargeEnabled.Key:  true,
		commercev1.PaymentDirectPayEnabled.Key: true,
		vpnv1.KeyCommerceFulfillmentEnabled:    true,
	}
	for key, item := range itemByKey {
		require.Equal(t, highRiskKeys[key], item.GetHighRiskClose(), "key=%s high_risk_close 不符合 AC-011", key)
	}
	// 仅权威读取的支付总闸 cache_max_age_seconds 为 0，且在 mode=cached 下自动回落权威读取不报错
	require.EqualValues(t, 0, itemByKey[commercev1.PaymentRechargeEnabled.Key].GetCacheMaxAgeSeconds())
	require.EqualValues(t, 0, itemByKey[commercev1.PaymentDirectPayEnabled.Key].GetCacheMaxAgeSeconds())
	require.Equal(t, "default", itemByKey[commercev1.PaymentRechargeEnabled.Key].GetSource())
	require.EqualValues(t, 5, itemByKey[vpnv1.KeyOperatorGrantEnabled].GetCacheMaxAgeSeconds())

	// 2. 二次 cached 查询：可缓存的 9 项命中共享 Redis，仅 2 项权威支付开关回源数据库
	resetReadLog()
	_, err = srv.ListFeatureSettings(fullCtx, &settingsv1.ListFeatureSettingsRequest{})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{
		commercev1.PaymentRechargeEnabled.Key,
		commercev1.PaymentDirectPayEnabled.Key,
	}, snapshotReadKeys())

	// 3. 构造陈旧 Redis 缓存，验证 mode=authoritative 穿透缓存读到最新权威值
	regDataKey, _ := settingCacheKeys("100001", authv1.RegisterEnabled)
	require.NoError(t, proxy.inner.Set(regDataKey, `{"key":"auth.register.enabled","valueType":1,"value":false,"source":2,"version":1}`))
	cachedStale, err := srv.ListFeatureSettings(fullCtx, &settingsv1.ListFeatureSettingsRequest{Mode: "cached", Domain: "auth"})
	require.NoError(t, err)
	require.Len(t, cachedStale.GetItems(), 3)
	require.False(t, cachedStale.GetItems()[0].GetEnabled(), "cached 模式应读到共享缓存快照")

	authFresh, err := srv.ListFeatureSettings(fullCtx, &settingsv1.ListFeatureSettingsRequest{Mode: "authoritative", Domain: "auth"})
	require.NoError(t, err)
	require.Len(t, authFresh.GetItems(), 3)
	require.True(t, authFresh.GetItems()[0].GetEnabled(), "authoritative 模式必须穿透陈旧 Redis 返回数据库真实值")
	mr.Del(regDataKey)

	// 4. 混合权限角色：严格裁剪为 9 项，不读也不返回未授权的 commerce sales / promo
	resetReadLog()
	mixedResp, err := srv.ListFeatureSettings(mixedCtx, &settingsv1.ListFeatureSettingsRequest{Mode: "authoritative"})
	require.NoError(t, err)
	require.Len(t, mixedResp.GetItems(), 9)
	for _, item := range mixedResp.GetItems() {
		require.NotEqual(t, commercev1.FulfillmentVPNSalesEnabled.Key, item.GetKey())
		require.NotEqual(t, commercev1.PromoRechargeEnabled.Key, item.GetKey())
		switch item.GetDomain() {
		case "auth", "vpn":
			require.False(t, item.GetCanEdit(), "只读域 %s 的 canEdit 必须为 false", item.GetKey())
		case "commerce":
			require.True(t, item.GetCanEdit(), "支付读写权限项 %s 的 canEdit 必须为 true", item.GetKey())
		}
	}
	for _, readKey := range snapshotReadKeys() {
		require.NotEqual(t, commercev1.FulfillmentVPNSalesEnabled.Key, readKey, "不得对未授权开关发起存储读取")
		require.NotEqual(t, commercev1.PromoRechargeEnabled.Key, readKey, "不得对未授权开关发起存储读取")
	}

	// 按 domain=commerce 过滤仅返回该角色有权查看的 2 项支付开关
	mixedCommerce, err := srv.ListFeatureSettings(mixedCtx, &settingsv1.ListFeatureSettingsRequest{Domain: "commerce"})
	require.NoError(t, err)
	require.Len(t, mixedCommerce.GetItems(), 2)
	for _, item := range mixedCommerce.GetItems() {
		require.Equal(t, "commerce", item.GetDomain())
		require.True(t, item.GetCanEdit())
	}

	// 5. 无权角色（通配符 * 与 仅 edit 无 view）返回空列表且零存储读取，绝不泄漏任何开关值
	resetReadLog()
	wildResp, err := srv.ListFeatureSettings(wildCtx, &settingsv1.ListFeatureSettingsRequest{})
	require.NoError(t, err)
	require.Empty(t, wildResp.GetItems())
	require.Zero(t, store.reads.Load())

	editOnlyResp, err := srv.ListFeatureSettings(editOnlyCtx, &settingsv1.ListFeatureSettingsRequest{Domain: "auth"})
	require.NoError(t, err)
	require.Empty(t, editOnlyResp.GetItems())
	require.Zero(t, store.reads.Load())

	// 6. 实时撤销数据库权限后立即生效
	require.NoError(t, db.Delete(&model.RoleMenu{ID: 1814}).Error)
	afterRevoke, err := srv.ListFeatureSettings(mixedCtx, &settingsv1.ListFeatureSettingsRequest{Domain: "vpn"})
	require.NoError(t, err)
	require.Empty(t, afterRevoke.GetItems(), "撤销 vpn:settings:view 后必须立即过滤掉 VPN 开关")

	// 7. 参数校验与失效身份边界
	_, err = srv.ListFeatureSettings(fullCtx, &settingsv1.ListFeatureSettingsRequest{Mode: "fast"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = srv.ListFeatureSettings(fullCtx, &settingsv1.ListFeatureSettingsRequest{Domain: "unknown"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = srv.ListFeatureSettings(t.Context(), &settingsv1.ListFeatureSettingsRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = srv.ListFeatureSettings(frozenUserCtx, &settingsv1.ListFeatureSettingsRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = srv.ListFeatureSettings(frozenTenantCtx, &settingsv1.ListFeatureSettingsRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestSettingsService_LegacyParamIsolationForAuthKeys(t *testing.T) {
	fixture, _, proxy, _, _ := setupSettingsFixtureDB(t)
	db := fixture.svcCtx.DB
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 1651, Code: "auth_param_view", Category: 2, Action: authv1.PermissionSettingsView, Status: 1},
		{ID: 1652, Code: "auth_param_edit", Category: 2, Action: authv1.PermissionSettingsEdit, Status: 1},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 1851, RoleID: 501, MenuID: 1651},
		{ID: 1852, RoleID: 501, MenuID: 1652},
	}).Error)

	srv := NewSystemServer(fixture.svcCtx, WithSettingsRedisStore(proxy))
	ctx := incomingIdentityCtx(t.Context(), "100001", 100)

	// 模拟 000033 迁移后的现场：旧 account.registerUser 已逻辑删除，新 settings.auth.register.enabled 已写入受管记录
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100001")).Create(&model.Param{
		ID:         snowflake.ID(99001),
		TenantID:   "100001",
		ParamName:  "旧注册开关",
		ParamKey:   "account.registerUser",
		ParamValue: "false",
		Status:     1,
		IsDeleted:  1,
	}).Error)

	normalResp, err := srv.SaveParam(ctx, &systemv1.SaveParamRequest{
		ParamName:  "普通站点参数",
		ParamKey:   "site.notice.banner",
		ParamValue: "welcome",
	})
	require.NoError(t, err)

	// 通过受管入口写入 settings.auth.register.enabled = true
	_, err = srv.UpdateManagedSetting(ctx, &settingsv1.UpdateManagedSettingRequest{
		Key:             authv1.KeyRegisterEnabled,
		ExpectedVersion: 0,
		Value:           &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true},
	})
	require.NoError(t, err)

	var managed model.Param
	require.NoError(t, db.WithContext(ctx).Where("param_key = ? AND is_deleted = 0", authv1.RegisterEnabled.StorageKey()).Take(&managed).Error)

	// 1. ListParams 屏蔽 settings.auth.* 且不显示已软删的 account.registerUser
	listed, err := srv.ListParams(ctx, &systemv1.ListParamsRequest{Current: 1, Size: 20})
	require.NoError(t, err)
	require.EqualValues(t, 1, listed.GetTotal())
	require.Len(t, listed.GetRecords(), 1)
	require.Equal(t, "site.notice.banner", listed.GetRecords()[0].GetParamKey())

	for _, searchKey := range []string{"settings.auth.", "register", "account.registerUser"} {
		filtered, listErr := srv.ListParams(ctx, &systemv1.ListParamsRequest{Current: 1, Size: 20, ParamKey: searchKey})
		require.NoError(t, listErr)
		require.Zero(t, filtered.GetTotal(), "搜索 %q 不应暴露受管认证开关或已软删旧键", searchKey)
	}

	// 2. SaveParam 禁止新增、改名或直接编辑 settings.auth.*（含大小写及空白变体）
	for _, reserved := range []string{
		authv1.RegisterEnabled.StorageKey(),
		"SETTINGS.AUTH.PASSWORD_RESET.ENABLED",
		" \tsettings.auth.login.remember_enabled\n",
	} {
		_, err = srv.SaveParam(ctx, &systemv1.SaveParamRequest{
			ParamName:  "非法写入",
			ParamKey:   reserved,
			ParamValue: "false",
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err), "SaveParam 必须拒绝保留键 %q", reserved)
	}
	_, err = srv.SaveParam(ctx, &systemv1.SaveParamRequest{
		Id:         managed.ID.Int64(),
		ParamName:  "尝试篡改受管注册开关",
		ParamKey:   authv1.RegisterEnabled.StorageKey(),
		ParamValue: "false",
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. DeleteParams 拒绝单删或混删受管认证开关
	_, err = srv.DeleteParams(ctx, &systemv1.DeleteParamsRequest{Ids: []int64{managed.ID.Int64()}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = srv.DeleteParams(ctx, &systemv1.DeleteParamsRequest{Ids: []int64{normalResp.GetId(), managed.ID.Int64()}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 4. 受管读取与聚合查询不受已软删旧 account.registerUser 干扰，仍返回 true (v1)
	got, err := srv.GetManagedSetting(ctx, &settingsv1.GetManagedSettingRequest{
		Key:      authv1.KeyRegisterEnabled,
		ReadMode: settings.ReadAuthoritative,
	})
	require.NoError(t, err)
	require.True(t, got.GetRecord().GetBoolValue())
	require.EqualValues(t, 1, got.GetRecord().GetVersion())

	feat, err := srv.ListFeatureSettings(ctx, &settingsv1.ListFeatureSettingsRequest{Mode: "authoritative", Domain: "auth"})
	require.NoError(t, err)
	require.Len(t, feat.GetItems(), 3)
	require.Equal(t, authv1.KeyRegisterEnabled, feat.GetItems()[0].GetKey())
	require.True(t, feat.GetItems()[0].GetEnabled())
}
