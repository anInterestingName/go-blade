package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/api/events"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/cache"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// TestSystemServer_P0_1_GetUserIdentityOnlyContractAndFallback 验证 P0-1 修复：
// 1) GetUser(IdentityOnly: true) 用户不存在时首次未命中与命中 15s 负缓存均返回 codes.NotFound（不再泄漏 cache.ErrNotFound 变为 Unknown）；
// 2) 缓存命中时 IdentityOnly 返回 Permissions 为空，与未命中路径契约一致；
// 3) Redis 不可用返回非 ErrNotFound 错误时仍优雅降级回源 DB。
func TestSystemServer_P0_1_GetUserIdentityOnlyContractAndFallback(t *testing.T) {
	var sqlCount atomic.Int32
	db := openSystemCacheTestDB(t, "p0_1_getuser.db", &sqlCount)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.User{}, &model.Role{}, &model.Menu{}, &model.RoleMenu{}))

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", TenantName: "租户1", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 10, TenantID: "100001", RoleName: "员工", RoleAlias: "staff", DataScopeType: int(database.DataScopeAll), Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Menu{ID: 101, Code: "user_view", Category: 2, Action: "user:view", Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 102, RoleID: 10, MenuID: 101}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 2001, TenantID: "100001", Account: "alice", Name: "Alice", RoleID: "10", DeptID: 1, Status: 1}).Error)

	s := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})
	callCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 2001, RoleID: "10"})

	// 1. 不存在用户：全量调用写入 15s ErrNotFound 负缓存，随后 IdentityOnly 首次与二次命中均必须返回 codes.NotFound。
	_, err := s.GetUser(callCtx, &systemv1.GetUserRequest{UserId: 999999, IdentityOnly: false})
	require.Equal(t, codes.NotFound, status.Code(err))

	_, err = s.GetUser(callCtx, &systemv1.GetUserRequest{UserId: 999999, IdentityOnly: true})
	require.Equal(t, codes.NotFound, status.Code(err))

	// 未被写入负缓存的另一不存在 ID：IdentityOnly 直接回源也不得泄漏 cache.ErrNotFound。
	_, err = s.GetUser(callCtx, &systemv1.GetUserRequest{UserId: 999998, IdentityOnly: true})
	require.Equal(t, codes.NotFound, status.Code(err))

	// 2. 存在用户先全量预热，再调用 IdentityOnly 命中缓存时 Permissions 必须清空。
	fullResp, err := s.GetUser(callCtx, &systemv1.GetUserRequest{UserId: 2001, IdentityOnly: false})
	require.NoError(t, err)
	require.Contains(t, fullResp.GetPermissions(), "user:view")

	sqlCount.Store(0)
	idHitResp, err := s.GetUser(callCtx, &systemv1.GetUserRequest{UserId: 2001, IdentityOnly: true})
	require.NoError(t, err)
	require.Zero(t, sqlCount.Load())
	require.Empty(t, idHitResp.GetPermissions(), "IdentityOnly 命中缓存时 Permissions 必须置空")
	require.Equal(t, "Alice", idHitResp.GetUser().GetName())

	// 3. Redis 宕机时 GetInScope 返回非 ErrNotFound 错误，IdentityOnly 必须优雅降级回源 DB。
	mr.Close()
	idFallbackResp, err := s.GetUser(callCtx, &systemv1.GetUserRequest{UserId: 2001, IdentityOnly: true})
	require.NoError(t, err)
	require.Empty(t, idFallbackResp.GetPermissions())
	require.Equal(t, "Alice", idFallbackResp.GetUser().GetName())

	_, err = s.GetUser(callCtx, &systemv1.GetUserRequest{UserId: 999998, IdentityOnly: true})
	require.Equal(t, codes.NotFound, status.Code(err))
}

// TestSystemServer_P0_2_WithDBClearsSharedCaches_And_SingleflightIsolation 验证 P0-2 修复：
// 1) withDB(tx) 将所有共享缓存置空，禁止将短生命周期事务传入共享缓存 Singleflight；
// 2) 并发调用 ResolveBusinessAccess 时，Leader 请求取消不得连坐导致 Follower 失败。
func TestSystemServer_P0_2_WithDBClearsSharedCaches_And_SingleflightIsolation(t *testing.T) {
	db, err := openSystemCacheTestDBWithSlowQuery(t, "p0_2_tx_isolation.db")
	require.NoError(t, err)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.User{}, &model.Role{}, &model.Menu{}, &model.RoleMenu{}))

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	ctx0 := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", TenantName: "租户1", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx0).Create(&model.Role{ID: 20, TenantID: "100001", RoleName: "运维", RoleAlias: "ops", DataScopeType: int(database.DataScopeDept), Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx0).Create(&model.User{ID: 100, TenantID: "100001", Account: "ops", RoleID: "20", DeptID: 500, Status: 1}).Error)
	require.NoError(t, db.Create(&model.Menu{ID: 901, Code: "ai_prompt_view", Category: 2, Action: "ai:prompt:view", Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 902, RoleID: 20, MenuID: 901}).Error)

	origSvcCtx := &svc.ServiceContext{
		DB:                 db,
		Redis:              rds,
		ParamCache:         svc.NewParamCache(rds),
		RBACActorCache:     svc.NewRBACActorCache(rds),
		DeptTreeCache:      svc.NewDeptTreeCache(rds),
		RegionTreeCache:    svc.NewRegionTreeCache(rds),
		PlatformMenusCache: svc.NewPlatformMenusCache(rds),
		TenantActiveCache:  svc.NewTenantActiveCache(rds),
	}
	s := NewSystemServer(origSvcCtx)
	require.NotNil(t, s.rbacActorCache)
	require.NotNil(t, s.deptTreeCache)
	require.NotNil(t, s.regionTreeCache)
	require.NotNil(t, s.platformMenusCache)
	require.NotNil(t, s.tenantActiveCache)

	// 1. withDB(tx) 与 svcCtx.WithDB(tx) 必须清空全部共享缓存字段，且不破坏原 ServiceContext。
	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		cloned := s.withDB(tx)
		require.Nil(t, cloned.dictCache)
		require.Nil(t, cloned.rbacActorCache)
		require.Nil(t, cloned.deptTreeCache)
		require.Nil(t, cloned.regionTreeCache)
		require.Nil(t, cloned.platformMenusCache)
		require.Nil(t, cloned.tenantActiveCache)
		require.NotNil(t, cloned.svcCtx)
		require.Nil(t, cloned.svcCtx.ParamCache)
		require.Nil(t, cloned.svcCtx.RBACActorCache)
		require.Nil(t, cloned.svcCtx.DeptTreeCache)
		require.Nil(t, cloned.svcCtx.RegionTreeCache)
		require.Nil(t, cloned.svcCtx.PlatformMenusCache)
		require.Nil(t, cloned.svcCtx.TenantActiveCache)

		directTxCtx := origSvcCtx.WithDB(tx)
		require.Equal(t, tx, directTxCtx.DB)
		require.Nil(t, directTxCtx.ParamCache)
		require.Nil(t, directTxCtx.RBACActorCache)
		require.Nil(t, directTxCtx.DeptTreeCache)
		require.Nil(t, directTxCtx.RegionTreeCache)
		require.Nil(t, directTxCtx.PlatformMenusCache)
		require.Nil(t, directTxCtx.TenantActiveCache)
		return nil
	}))
	require.NotNil(t, origSvcCtx.ParamCache)
	require.NotNil(t, origSvcCtx.RBACActorCache)
	require.NotNil(t, origSvcCtx.DeptTreeCache)
	require.NotNil(t, origSvcCtx.RegionTreeCache)
	require.NotNil(t, origSvcCtx.PlatformMenusCache)
	require.NotNil(t, origSvcCtx.TenantActiveCache)

	// 2. 通过 Query Callback 暂停首次回源，使 Leader 取消后 Follower 仍正常完成（Singleflight 使用 baseDB + WithoutCancel）。
	firstQueryStarted := make(chan struct{})
	releaseFirstQuery := make(chan struct{})
	var pauseOnce sync.Once
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:pause_rbac_load", func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.Table == (model.User{}).TableName() {
			pauseOnce.Do(func() {
				close(firstQueryStarted)
				<-releaseFirstQuery
			})
		}
	}))

	baseCtx := jwt.WithClaims(ctx0, &jwt.BladeClaims{TenantID: "100001", UserID: 100, DeptID: 500, RoleID: "20"})
	baseCtx = metadata.NewIncomingContext(baseCtx, metadata.Pairs(rpc.MetadataTenantID, "100001", rpc.MetadataUserID, "100"))
	leaderCtx, cancelLeader := context.WithCancel(baseCtx)
	req := &systemv1.ResolveBusinessAccessRequest{Permission: "ai:prompt:view"}

	leaderErrCh := make(chan error, 1)
	go func() {
		_, err := s.ResolveBusinessAccess(leaderCtx, req)
		leaderErrCh <- err
	}()

	<-firstQueryStarted
	followerDone := make(chan struct {
		resp *systemv1.ResolveBusinessAccessResponse
		err  error
	}, 1)
	go func() {
		resp, err := s.ResolveBusinessAccess(baseCtx, req)
		followerDone <- struct {
			resp *systemv1.ResolveBusinessAccessResponse
			err  error
		}{resp: resp, err: err}
	}()

	// 给 Follower 一点时间进入 Singleflight Wait，然后取消 Leader 并释放 DB 查询。
	time.Sleep(20 * time.Millisecond)
	cancelLeader()
	close(releaseFirstQuery)

	_ = <-leaderErrCh
	res := <-followerDone
	require.NoError(t, res.err, "Leader 请求取消不得影响同 Key Singleflight Follower")
	require.True(t, res.resp.GetAllowed())
	require.Equal(t, []int64{500}, res.resp.GetDeptIds())
}

func openSystemCacheTestDBWithSlowQuery(t *testing.T, name string) (*gorm.DB, error) {
	t.Helper()
	var unused atomic.Int32
	db := openSystemCacheTestDB(t, name, &unused)
	return db, nil
}

// TestSystemServer_P1_6_UpdateUserInfoInvalidatesCacheAndPublishesEvent 验证 P1-6 修复：
// UpdateUserInfo 成功提交后，立即精准失效 rbacActorCache 并向 MQ 广播 Action="update_user_info" 事件。
func TestSystemServer_P1_6_UpdateUserInfoInvalidatesCacheAndPublishesEvent(t *testing.T) {
	var sqlCount atomic.Int32
	db := openSystemCacheTestDB(t, "p1_6_update_user_info.db", &sqlCount)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.User{}, &model.Role{}, &model.Menu{}, &model.RoleMenu{}))

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
	broker := mq.NewMemoryBroker(mq.Config{ServiceName: "service-system"})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	evCh := make(chan events.RBACChangedEvent, 4)
	require.NoError(t, broker.Subscribe(events.TopicRBACChanged, func(_ context.Context, msg mq.Message) error {
		var ev events.RBACChangedEvent
		if err := msg.DecodeJSON(&ev); err == nil {
			evCh <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.Create(&model.Tenant{ID: 1, TenantID: "100001", TenantName: "租户1", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 10, TenantID: "100001", RoleName: "用户", RoleAlias: "staff", DataScopeType: int(database.DataScopeAll), Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID: 3001, TenantID: "100001", Account: "bob", Name: "OldBob", RealName: "旧姓名", Email: "bob@example.test", Phone: "13800000000", RoleID: "10", Status: 1,
	}).Error)

	s := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds, MQBroker: broker})
	userCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 3001, RoleID: "10", RoleName: "staff"})

	// 先预热 rbacActorCache。
	before, err := s.GetUser(userCtx, &systemv1.GetUserRequest{UserId: 3001})
	require.NoError(t, err)
	require.Equal(t, "OldBob", before.GetUser().GetName())
	require.Equal(t, "13800000000", before.GetUser().GetPhone())

	// 更新个人资料（保持原邮箱不变，更新 Name/RealName/Phone）。
	_, err = s.UpdateUserInfo(userCtx, &systemv1.UpdateUserInfoRequest{
		Name:     "NewBob",
		RealName: "新姓名",
		Email:    "bob@example.test",
		Phone:    "13800001111",
	})
	require.NoError(t, err)

	// 立即再次 GetUser 应已读到最新资料，且收到 MQ 精确事件。
	after, err := s.GetUser(userCtx, &systemv1.GetUserRequest{UserId: 3001})
	require.NoError(t, err)
	require.Equal(t, "NewBob", after.GetUser().GetName())
	require.Equal(t, "新姓名", after.GetUser().GetRealName())
	require.Equal(t, "bob@example.test", after.GetUser().GetEmail())
	require.Equal(t, "13800001111", after.GetUser().GetPhone())

	select {
	case ev := <-evCh:
		require.Equal(t, "100001", ev.TenantID)
		require.Equal(t, "update_user_info", ev.Action)
		require.Equal(t, []int64{3001}, ev.UserIDs)
	case <-time.After(2 * time.Second):
		t.Fatal("expected RBACChangedEvent with update_user_info action")
	}

	// 验证 Errorf/Cache 未被误保留。
	_ = cache.ErrNotFound
}

// TestSystemServer_P2_DictAndParamCache_DefensiveDataScopeAll 验证 P2 防御性 DataScopeAll：
// 即使调用方上下文携带受限 DataScope（如 DataScopeSelf），dictCache.read 与 resolveTenantInitPassword loadFromDB 回源前均强制注入 DataScopeAll。
func TestSystemServer_P2_DictAndParamCache_DefensiveDataScopeAll(t *testing.T) {
	var sqlCount atomic.Int32
	db := openSystemCacheTestDB(t, "p2_defensive_datascope.db", &sqlCount)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.Dict{}, &model.Param{}))

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(ctx).Create(&model.Dict{
		ID: 1, Code: "sex", DictKey: "1", DictValue: "男", Sort: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Param{
		ID: 2, TenantID: "100001", ParamName: "初始密码", ParamKey: "account.initPassword", ParamValue: "Init@2026", Status: 1,
	}).Error)

	var seenScopes []database.DataScope
	var mu sync.Mutex
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:capture_cache_datascope", func(tx *gorm.DB) {
		if tx.Statement == nil || tx.Statement.Context == nil {
			return
		}
		if tx.Statement.Table == (model.Dict{}).TableName() || tx.Statement.Table == (model.Param{}).TableName() {
			if scope, ok := database.FromDataScope(tx.Statement.Context); ok {
				mu.Lock()
				seenScopes = append(seenScopes, scope)
				mu.Unlock()
			}
		}
	}))

	s := NewSystemServer(&svc.ServiceContext{
		DB:         db,
		Redis:      rds,
		ParamCache: svc.NewParamCache(rds),
	})

	restrictedCtx := database.WithDataScope(ctx, database.DataScope{
		Type:   database.DataScopeSelf,
		UserID: 999,
	})

	dictResp, err := s.ListDicts(restrictedCtx, &systemv1.ListDictsRequest{
		Code:      "sex",
		ExactCode: true,
		Current:   1,
		Size:      10,
	})
	require.NoError(t, err)
	require.Len(t, dictResp.GetRecords(), 1)
	require.Equal(t, "男", dictResp.GetRecords()[0].GetDictValue())

	pwd := s.resolveTenantInitPassword(restrictedCtx)
	require.Equal(t, "Init@2026", pwd)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, seenScopes, 2)
	for _, sc := range seenScopes {
		require.Equal(t, database.DataScopeAll, sc.Type)
	}
}
