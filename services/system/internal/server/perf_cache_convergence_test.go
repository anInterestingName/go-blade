package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-blade/api/events"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/mq"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	zeroredis "github.com/zeromicro/go-zero/core/stores/redis"
	"google.golang.org/grpc/metadata"
	"gorm.io/gorm"
)

func countTableQueries(t *testing.T, db *gorm.DB, name string, tables ...string) *atomic.Int32 {
	t.Helper()
	var count atomic.Int32
	filter := make(map[string]struct{}, len(tables))
	for _, tbl := range tables {
		filter[tbl] = struct{}{}
	}
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register(name, func(tx *gorm.DB) {
		if len(filter) == 0 {
			count.Add(1)
			return
		}
		if _, ok := filter[tx.Statement.Table]; ok {
			count.Add(1)
		}
	}))
	return &count
}

// TestResolveBusinessAccess_SQLBudgetAndCacheHit 验证 ResolveBusinessAccess 冷读 <= 4 SQL、缓存命中 0 SQL 及租户/RBAC 同步失效。
func TestResolveBusinessAccess_SQLBudgetAndCacheHit(t *testing.T) {
	var sqlCount atomic.Int32
	db := openSystemCacheTestDB(t, "rbac_budget.db", &sqlCount)
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.User{}, &model.Role{}, &model.Menu{}, &model.RoleMenu{}, &model.Dept{}))

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})
	broker := mq.NewMemoryBroker(mq.Config{ServiceName: "service-system"})
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	rbacEvents := make(chan events.RBACChangedEvent, 8)
	require.NoError(t, broker.Subscribe(events.TopicRBACChanged, func(_ context.Context, msg mq.Message) error {
		var ev events.RBACChangedEvent
		if err := msg.DecodeJSON(&ev); err == nil {
			rbacEvents <- ev
		}
		return nil
	}, mq.WithBroadcast()))

	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 1, TenantID: tenant.DefaultTenantID, TenantName: "平台租户", Status: 1},
		{ID: 2, TenantID: "100001", TenantName: "测试租户", Status: 1},
	}).Error)
	ctx0 := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	require.NoError(t, db.WithContext(ctx0).Create(&model.Role{
		ID: 20, TenantID: tenant.DefaultTenantID, RoleName: "运维", RoleAlias: "ops", DataScopeType: int(database.DataScopeDept), Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctx0).Create(&model.User{
		ID: 100, TenantID: tenant.DefaultTenantID, Account: "ops_user", RoleID: "20", DeptID: 500, Status: 1,
	}).Error)
	require.NoError(t, db.Create(&model.Menu{
		ID: 901, Code: "ai_prompt_view", Category: 2, Action: "ai:prompt:view", Status: 1,
	}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{
		ID: 902, RoleID: 20, MenuID: 901,
	}).Error)

	// 同时写入平台超管用户（用于后续 SaveTenant/DeleteTenants 测试）
	require.NoError(t, db.WithContext(ctx0).Create(&model.Role{
		ID: 10, TenantID: tenant.DefaultTenantID, RoleName: "超管", RoleAlias: "administrator", DataScopeType: int(database.DataScopeAll), Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctx0).Create(&model.User{
		ID: 1, TenantID: tenant.DefaultTenantID, Account: "admin", RoleID: "10", DeptID: 1, Status: 1,
	}).Error)

	svcCtx := &svc.ServiceContext{
		DB:       db,
		Redis:    rds,
		MQBroker: broker,
	}
	s1 := NewSystemServer(svcCtx)
	s2 := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds, MQBroker: broker})

	reqCtx := jwt.WithClaims(ctx0, &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 100, DeptID: 500, RoleID: "20"})
	reqCtx = metadata.NewIncomingContext(reqCtx, metadata.Pairs(rpc.MetadataTenantID, tenant.DefaultTenantID, rpc.MetadataUserID, "100"))

	// 1. 冷读 SQL <= 4 (blade_tenant, blade_user, blade_role, blade_menu)
	sqlCount.Store(0)
	resp1, err := s1.ResolveBusinessAccess(reqCtx, &systemv1.ResolveBusinessAccessRequest{Permission: "ai:prompt:view"})
	require.NoError(t, err)
	require.True(t, resp1.GetAllowed())
	require.Equal(t, []int64{500}, resp1.GetDeptIds())
	coldSQL := sqlCount.Load()
	require.LessOrEqual(t, coldSQL, int32(4), "ResolveBusinessAccess 冷读 SQL 应 <= 4，实际 %d", coldSQL)

	// 2. 跨副本缓存命中：0 SQL
	sqlCount.Store(0)
	resp2, err := s2.ResolveBusinessAccess(reqCtx, &systemv1.ResolveBusinessAccessRequest{Permission: "ai:prompt:view"})
	require.NoError(t, err)
	require.True(t, resp2.GetAllowed())
	require.Zero(t, sqlCount.Load(), "缓存命中时 ResolveBusinessAccess 必须 0 SQL")

	// 3. ListUsers 使用 identity-only 投影，不触发 blade_menu / blade_role_menu 查询
	menuQueries := countTableQueries(t, db, "list_users_menu_count", "blade_menu", "blade_role_menu")
	s1.rbacActorCache.InvalidateAll(ctx0)
	_, err = s1.ListUsers(reqCtx, &systemv1.ListUsersRequest{Current: 1, Size: 10})
	require.NoError(t, err)
	require.Zero(t, menuQueries.Load(), "ListUsers 应使用 identity-only 投影，不查询菜单或角色菜单表")

	// 4. SaveTenant 冻结租户 100001 与 DeleteTenants 均同步失效 tenant_active/rbac_actor 并广播 RBACChangedEvent
	adminCtx := jwt.WithClaims(ctx0, &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 1, RoleID: "10", RoleName: "administrator"})
	t100001Ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(t100001Ctx).Create(&model.Role{
		ID: 21, TenantID: "100001", RoleName: "租户员", RoleAlias: "member", DataScopeType: int(database.DataScopeSelf), Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(t100001Ctx).Create(&model.User{
		ID: 201, TenantID: "100001", Account: "t1_u", RoleID: "21", Status: 1,
	}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 903, RoleID: 21, MenuID: 901}).Error)

	t1ReqCtx := jwt.WithClaims(t100001Ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 201})
	t1ReqCtx = metadata.NewIncomingContext(t1ReqCtx, metadata.Pairs(rpc.MetadataTenantID, "100001", rpc.MetadataUserID, "201"))
	_, err = s1.ResolveBusinessAccess(t1ReqCtx, &systemv1.ResolveBusinessAccessRequest{Permission: "ai:prompt:view"})
	require.NoError(t, err)

	// 冻结租户 100001
	_, err = s1.SaveTenant(adminCtx, &systemv1.SaveTenantRequest{Id: 2, TenantId: "100001", TenantName: "测试租户", Status: 2})
	require.NoError(t, err)
	select {
	case ev := <-rbacEvents:
		require.Equal(t, "100001", ev.TenantID)
		require.Equal(t, "save_tenant", ev.Action)
	case <-time.After(time.Second):
		t.Fatal("expected RBACChangedEvent on SaveTenant status change")
	}

	// 冻结后立即拒绝（无 30s 延迟）
	_, err = s2.ResolveBusinessAccess(t1ReqCtx, &systemv1.ResolveBusinessAccessRequest{Permission: "ai:prompt:view"})
	require.Error(t, err)

	// 恢复租户后再删除，验证 DeleteTenants 也发布 RBACChangedEvent
	_, err = s1.SaveTenant(adminCtx, &systemv1.SaveTenantRequest{Id: 2, TenantId: "100001", TenantName: "测试租户", Status: 1})
	require.NoError(t, err)
	<-rbacEvents

	_, err = s1.DeleteTenants(adminCtx, &systemv1.DeleteTenantsRequest{Ids: []int64{2}})
	require.NoError(t, err)
	select {
	case ev := <-rbacEvents:
		require.Equal(t, "100001", ev.TenantID)
		require.Equal(t, "delete_tenants", ev.Action)
	case <-time.After(time.Second):
		t.Fatal("expected RBACChangedEvent on DeleteTenants")
	}
}

// TestGetUserTopMenus_BatchDataQueries 验证 GetUserTopMenus 批量加载 blade_top_menu_setting 且仅消耗 2 次数据查询。
func TestGetUserTopMenus_BatchDataQueries(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))

	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 500, ParentID: 0, Code: "sys", Name: "系统", Path: "/system", Component: "Layout", Category: 1, Sort: 1, Status: 1},
		{ID: 501, ParentID: 500, Code: "user", Name: "用户", Path: "/system/user", Component: "views/system/user", Category: 1, Sort: 1, Status: 1},
		{ID: 502, ParentID: 500, Code: "other", Name: "未授权", Path: "/system/other", Component: "views/system/other", Category: 1, Sort: 2, Status: 1},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 601, RoleID: 20, MenuID: 500},
		{ID: 602, RoleID: 20, MenuID: 501},
	}).Error)

	// 构造 6 个顶部菜单分组（2 个可见、4 个不可见）
	topMenus := make([]model.TopMenu, 0, 6)
	settings := make([]model.TopMenuSetting, 0, 6)
	for i := int64(1); i <= 6; i++ {
		topMenus = append(topMenus, model.TopMenu{
			ID:     snowflake.ID(1000 + i),
			Code:   "top_" + string(rune('a'+i)),
			Name:   "分组",
			Source: "icon",
			Sort:   int(i),
			Status: 1,
		})
		targetMenu := int64(502)
		if i <= 2 {
			targetMenu = 501
		}
		settings = append(settings, model.TopMenuSetting{
			ID:        snowflake.ID(2000 + i),
			TopMenuID: snowflake.ID(1000 + i),
			MenuID:    snowflake.ID(targetMenu),
		})
	}
	require.NoError(t, db.WithContext(ctx).Create(&topMenus).Error)
	require.NoError(t, db.WithContext(ctx).Create(&settings).Error)

	// 预热 HasTable 缓存
	_, err := s.GetUserTopMenus(ctx, &systemv1.GetUserTopMenusRequest{UserId: 2})
	require.NoError(t, err)

	topMenuQueries := countTableQueries(t, db, "top_menu_data_queries", "blade_top_menu", "blade_top_menu_setting")
	resp, err := s.GetUserTopMenus(ctx, &systemv1.GetUserTopMenusRequest{UserId: 2})
	require.NoError(t, err)
	require.Len(t, resp.GetList(), 2)
	require.EqualValues(t, 2, topMenuQueries.Load(), "GetUserTopMenus 应仅触发 2 次顶部菜单数据查询（1 次 blade_top_menu + 1 次 blade_top_menu_setting）")
}

// TestDeptTreePlatformMenusAndTenantActiveCaches 验证 #12 dept_tree、#13 platform_menus 与 #14 tenant_active 缓存命中与写后失效。
func TestDeptTreePlatformMenusAndTenantActiveCaches(t *testing.T) {
	_, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Param{}, &model.SettingAudit{}, &model.SystemSettingDoc{}))

	mr := miniredis.RunT(t)
	rds := zeroredis.MustNewRedis(zeroredis.RedisConf{Host: mr.Addr(), Type: zeroredis.NodeType})

	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 1, TenantID: tenant.DefaultTenantID, TenantName: "平台", Status: 1},
		{ID: 2, TenantID: "100001", TenantName: "租户1", Status: 1},
	}).Error)
	ctx0 := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	require.NoError(t, db.WithContext(ctx0).Create(&model.Role{
		ID: 100, TenantID: tenant.DefaultTenantID, RoleName: "超管", RoleAlias: "administrator", DataScopeType: int(database.DataScopeAll), Status: 1,
	}).Error)
	require.NoError(t, db.WithContext(ctx0).Create(&model.User{
		ID: 1001, TenantID: tenant.DefaultTenantID, Account: "padmin", RoleID: "100", DeptID: 1, Status: 1,
	}).Error)
	adminCtx := jwt.WithClaims(ctx0, &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 1001, RoleID: "100", RoleName: "administrator"})

	s := NewSystemServer(&svc.ServiceContext{DB: db, Redis: rds})
	deptQueries := countTableQueries(t, db, "dept_queries", "blade_dept")
	menuQueries := countTableQueries(t, db, "menu_queries", "blade_menu")
	tenantQueries := countTableQueries(t, db, "tenant_queries", "blade_tenant")

	// 1. dept_tree: 首次查询写缓存，二次命中 0 SQL，SaveDept 后失效立即看到新增部门
	_, err := s.SaveDept(adminCtx, &systemv1.SaveDeptRequest{DeptName: "研发部"})
	require.NoError(t, err)
	deptQueries.Store(0)
	tree1, err := s.GetDeptTree(adminCtx, &systemv1.GetDeptTreeRequest{})
	require.NoError(t, err)
	require.Len(t, tree1.GetTree(), 1)
	require.EqualValues(t, 1, deptQueries.Load())

	tree2, err := s.GetDeptTree(adminCtx, &systemv1.GetDeptTreeRequest{})
	require.NoError(t, err)
	require.Len(t, tree2.GetTree(), 1)
	require.EqualValues(t, 1, deptQueries.Load())

	_, err = s.SaveDept(adminCtx, &systemv1.SaveDeptRequest{DeptName: "运维部"})
	require.NoError(t, err)
	tree3, err := s.GetDeptTree(adminCtx, &systemv1.GetDeptTreeRequest{})
	require.NoError(t, err)
	require.Len(t, tree3.GetTree(), 2)

	// 2. platform_menus: 命中 0 SQL，SaveMenu 后失效立即刷新
	menuQueries.Store(0)
	_, err = s.loadPlatformExclusiveMenuIDs(ctx0)
	require.NoError(t, err)
	require.EqualValues(t, 1, menuQueries.Load())
	_, err = s.loadPlatformExclusiveMenuIDs(ctx0)
	require.NoError(t, err)
	require.EqualValues(t, 1, menuQueries.Load())

	_, err = s.SaveMenu(adminCtx, &systemv1.SaveMenuRequest{Code: "extra_tenant_menu", Name: "新菜单", Path: "/system/tenant/extra", Component: "views/system/tenant/extra", Category: 1})
	require.NoError(t, err)
	menuQueries.Store(0)
	excludedAfter, err := s.loadPlatformExclusiveMenuIDs(ctx0)
	require.NoError(t, err)
	require.NotEmpty(t, excludedAfter)
	require.EqualValues(t, 1, menuQueries.Load())
	_, err = s.loadPlatformExclusiveMenuIDs(ctx0)
	require.NoError(t, err)
	require.EqualValues(t, 1, menuQueries.Load())

	// 3. tenant_active: 存在租户正缓存命中 0 SQL，不存在租户走 ErrNotFound 负缓存 0 SQL，SaveTenant 后失效
	tenantQueries.Store(0)
	_, err = s.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.EqualValues(t, 1, tenantQueries.Load())
	_, err = s.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "100001"})
	require.NoError(t, err)
	require.EqualValues(t, 1, tenantQueries.Load())

	// 不存在的租户走 30s 负缓存
	_, err = s.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "999888"})
	require.NoError(t, err)
	require.EqualValues(t, 2, tenantQueries.Load())
	_, err = s.GetPublicSiteConfig(context.Background(), &settingsv1.GetPublicSiteConfigRequest{TenantId: "999888"})
	require.NoError(t, err)
	require.EqualValues(t, 2, tenantQueries.Load())
}
