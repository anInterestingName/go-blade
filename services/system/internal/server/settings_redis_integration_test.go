//go:build integration

package server

import (
	"context"
	"net"
	"testing"
	"time"

	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/gorm"
)

func runSettingsRedisAndTwoSystemReplicas(t *testing.T, db *gorm.DB, redisAddr string) {
	t.Helper()
	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 951, TenantID: "100011", TenantName: "真实Redis租户1", Status: 1},
		{ID: 952, TenantID: "100012", TenantName: "真实Redis租户2", Status: 1},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100011")).Create(&model.Role{
		ID: 961, TenantID: "100011", RoleName: "租户1配置管理", RoleAlias: "cfg1", Status: 1, DataScopeType: 1,
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100012")).Create(&model.Role{
		ID: 962, TenantID: "100012", RoleName: "租户2配置管理", RoleAlias: "cfg2", Status: 1, DataScopeType: 1,
	}).Error)
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 970, Code: "vpnSettingsTest", Path: vpnv1.SettingsMenuPath, Component: "views/vpn/settings", Category: 1, Status: 1},
		{ID: 971, ParentID: 970, Code: "vpn_settings_view_t", Action: vpnv1.PermissionSettingsView, Category: 2, Status: 1},
		{ID: 972, ParentID: 970, Code: "vpn_settings_edit_t", Action: vpnv1.PermissionSettingsEdit, Category: 2, Status: 1},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 981, RoleID: 961, MenuID: 970}, {ID: 982, RoleID: 961, MenuID: 971}, {ID: 983, RoleID: 961, MenuID: 972},
		{ID: 984, RoleID: 962, MenuID: 970}, {ID: 985, RoleID: 962, MenuID: 971}, {ID: 986, RoleID: 962, MenuID: 972},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100011")).Create(&model.User{
		ID: 991, TenantID: "100011", Account: "mgr11", Name: "管理1", RoleID: "961", Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "100012")).Create(&model.User{
		ID: 992, TenantID: "100012", Account: "mgr12", Name: "管理2", RoleID: "962", Status: 1,
	}).Error)

	rds1 := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: redisAddr, Type: zeroredis.NodeType})
	rds2 := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: redisAddr, Type: zeroredis.NodeType})
	dataKey1, fenceKey1 := settingCacheKeys("100011", vpnv1.OperatorGrantEnabled)
	dataKey2, fenceKey2 := settingCacheKeys("100012", vpnv1.OperatorGrantEnabled)
	_, _ = rds1.DelCtx(t.Context(), dataKey1, fenceKey1, dataKey2, fenceKey2)
	t.Cleanup(func() { _, _ = rds1.DelCtx(context.Background(), dataKey1, fenceKey1, dataKey2, fenceKey2) })

	callers := map[string]rpc.ServiceCallerPolicy{
		"service-vpn": {
			Caller:            "service-vpn",
			AllowedNamespaces: map[string]struct{}{"vpn": {}},
		},
	}

	store1 := newGormManagedSettingStore(db)
	store2 := &countingSettingStore{inner: newGormManagedSettingStore(db)}

	redisFault := &faultyRedisProxy{inner: rds1}
	srv1 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds1}, WithSettingsCallers(callers), WithSettingsStore(store1), WithSettingsRedisStore(redisFault), WithSettingsCacheTTL(10*time.Second))
	srv2 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds2}, WithSettingsCallers(callers), WithSettingsStore(store2), WithSettingsCacheTTL(10*time.Second))
	issuer := rpctest.NewTestMachineIssuer(t, "vpn", "system")

	serve := func(srv *SystemServer) *settings.Client {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		gs := rpc.NewServer(grpc.ChainUnaryInterceptor(issuer.ServerInterceptor(t, "system", settingsTestRules)))
		settingsv1.RegisterSettingsServiceServer(gs, srv)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		conn, err := rpc.DialWithConfig(
			rpc.ClientConfig{Target: lis.Addr().String(), Timeout: 3000, DisableBreaker: true},
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithChainUnaryInterceptor(issuer.ClientInterceptor(t, "vpn", "system", settingsTestRules)),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return settings.NewClientFromConn(conn, settings.ClientConfig{})
	}

	c1, c2 := serve(srv1), serve(srv2)
	ctx1 := jwt.WithClaims(tenant.WithTenant(t.Context(), "100011"), &jwt.BladeClaims{TenantID: "100011", UserID: 991})
	ctx2 := jwt.WithClaims(tenant.WithTenant(t.Context(), "100012"), &jwt.BladeClaims{TenantID: "100012", UserID: 992})

	// 1. 副本 1 预热，副本 2 命中真实 Redis，零数据库查询
	r1, err := c1.GetManagedBool(ctx1, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.True(t, r1.Value)
	require.Equal(t, settings.SourceDefault, r1.Source)

	r2, err := c2.GetBool(ctx1, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.True(t, r2.Value)
	require.Equal(t, int32(0), store2.reads.Load())

	// 验证真实 Redis TTL 不超过 30 秒且已存在
	ttlSec, err := rds1.TtlCtx(t.Context(), dataKey1)
	require.NoError(t, err)
	require.Greater(t, ttlSec, 0)
	require.LessOrEqual(t, ttlSec, 30)

	// 2. 租户 100012 独立预热
	_, err = c2.GetManagedBool(ctx2, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.Equal(t, int32(1), store2.reads.Load())

	// 3. 副本 1 写入新值 false -> 精确失效真实 Redis -> 副本 2 读取立即见新值
	upd, err := c1.UpdateManagedBool(ctx1, vpnv1.OperatorGrantEnabled, false, 0)
	require.NoError(t, err)
	require.False(t, upd.Value)
	require.Equal(t, int64(1), upd.Version)

	after2, err := c2.GetManagedBool(ctx1, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.False(t, after2.Value)
	require.Equal(t, int64(1), after2.Version)
	require.Equal(t, int32(2), store2.reads.Load())

	// 租户 100012 缓存不受影响
	other2, err := c2.GetBool(ctx2, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.True(t, other2.Value)
	require.Equal(t, int32(2), store2.reads.Load())

	// 4. 耗尽失效重试，旧缓存仍可读，权威值立即更新，到期后按最新值回填。
	rawCache, err := rds1.GetCtx(t.Context(), dataKey1)
	require.NoError(t, err)
	require.NotEmpty(t, rawCache)
	require.NoError(t, rds1.SetexCtx(t.Context(), dataKey1, rawCache, 3))
	redisFault.failGets.Store(true)
	redisFault.failEvalCount.Store(defaultInvalidationMaxAttempts)
	upd, err = c1.UpdateManagedBool(ctx1, vpnv1.OperatorGrantEnabled, true, 1)
	require.NoError(t, err)
	require.EqualValues(t, 2, upd.Version)
	require.Zero(t, redisFault.failEvalCount.Load())
	stale, err := c2.GetBool(ctx1, vpnv1.OperatorGrantEnabled, settings.ReadCached)
	require.NoError(t, err)
	require.False(t, stale.Value)
	require.EqualValues(t, 1, stale.Version)
	auth, err := c2.GetBool(ctx1, vpnv1.OperatorGrantEnabled, settings.ReadAuthoritative)
	require.NoError(t, err)
	require.True(t, auth.Value)
	require.EqualValues(t, 2, auth.Version)
	require.Eventually(t, func() bool {
		res, err := c2.GetBool(ctx1, vpnv1.OperatorGrantEnabled, settings.ReadCached)
		return err == nil && res.Value && res.Version == 2
	}, 5*time.Second, 100*time.Millisecond)
}
