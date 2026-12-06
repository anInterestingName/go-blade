// Package server 验证角色授权和数据权限的安全边界。
package server

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/glebarez/sqlite"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/database"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/go-blade/services/system/internal/svc"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

func securityServer(t *testing.T) (*SystemServer, *gorm.DB, context.Context) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "authorization.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.Use(tenant.NewTenantPlugin()))
	require.NoError(t, db.Use(database.NewDataScopePlugin()))
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Role{}, &model.Menu{}, &model.RoleMenu{}, &model.Dept{}))
	return securityServerForDB(t, db)
}

func securityServerForDB(t *testing.T, db *gorm.DB) (*SystemServer, *gorm.DB, context.Context) {
	t.Helper()
	ctx := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Role{
		{ID: 10, RoleName: "管理员", RoleAlias: "administrator", DataScopeType: 1},
		{ID: 20, RoleName: "用户维护", RoleAlias: "staff", DataScopeType: 3},
		{ID: 30, RoleName: "下级部门", RoleAlias: "director", DataScopeType: 4},
		{ID: 40, RoleName: "本人", RoleAlias: "self", DataScopeType: 5},
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.User{
		{ID: 1, Account: "admin", RoleID: "10", Status: 1},
		{ID: 2, Account: "staff", RoleID: "20", DeptID: 100, Status: 1},
	}).Error)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 2, DeptID: 100, RoleID: "20", RoleName: "staff"})
	return NewSystemServer(&svc.ServiceContext{DB: db}), db, ctx
}

// TestRequestHandlersDoNotCreateMissingTables 验证写请求不替代部署迁移。
func TestRequestHandlersDoNotCreateMissingTables(t *testing.T) {
	server, db, ctx := securityServer(t)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1, RoleID: "10", RoleName: "administrator"})
	_, err := server.ReportUsualLogs(ctx, &systemv1.ReportUsualLogsRequest{Logs: []*systemv1.ClientLogEntry{{Message: "test"}}})
	require.Equal(t, codes.Internal, status.Code(err))
	require.False(t, db.Migrator().HasTable(&model.UsualLog{}))
	_, err = server.SaveTopMenu(ctx, &systemv1.SaveTopMenuRequest{Name: "test", Code: "test", Source: "icon-test"})
	require.Equal(t, codes.Internal, status.Code(err))
	require.False(t, db.Migrator().HasTable(&model.TopMenu{}))
}

// TestAuthorization_UserEditorCannotAssignAdministrator 验证用户编辑不能隐式获得角色分配权限。
func TestAuthorization_UserEditorCannotAssignAdministrator(t *testing.T) {
	s, db, ctx := securityServer(t)
	_, err := s.SaveUser(ctx, &systemv1.SaveUserRequest{Id: 2, Account: "staff", RoleId: "10"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	var user model.User
	require.NoError(t, db.WithContext(ctx).First(&user, 2).Error)
	require.Equal(t, "20", user.RoleID)
}

// TestAuthorization_ReservedAliasCannotBeCreatedByStaff 验证保留角色别名不能由普通角色创建。
func TestAuthorization_ReservedAliasCannotBeCreatedByStaff(t *testing.T) {
	s, _, ctx := securityServer(t)
	_, err := s.SaveRole(ctx, &systemv1.SaveRoleRequest{RoleName: "提权", RoleAlias: "ADMIN"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

// TestAuthorization_DataScopeCombinesDepartmentsAndSelf 验证范围按集合合并且以数据库当前角色为准。
func TestAuthorization_DataScopeCombinesDepartmentsAndSelf(t *testing.T) {
	s, db, ctx := securityServer(t)
	verifyAuthorizationDataScope(t, s, db, ctx)
}

func verifyAuthorizationDataScope(t *testing.T, s *SystemServer, db *gorm.DB, ctx context.Context) {
	t.Helper()
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = 2").Update("role_id", "20,30,40").Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Dept{{ID: 100, DeptName: "部门"}, {ID: 101, ParentID: 100, DeptName: "子部门"}}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.User{
		{ID: 3, Account: "child", DeptID: 101, Status: 1},
		{ID: 4, Account: "own", DeptID: 200, CreateUser: 2, Status: 1},
		{ID: 5, Account: "outside", DeptID: 200, CreateUser: 1, Status: 1},
	}).Error)
	result, err := s.ListUsers(ctx, &systemv1.ListUsersRequest{Size: 100})
	require.NoError(t, err)
	var accounts []string
	for _, user := range result.Records {
		accounts = append(accounts, user.Account)
	}
	require.ElementsMatch(t, []string{"staff", "child", "own"}, accounts)
}

// TestAuthorization_StaleAdminCannotReadAllUsers 验证旧管理员声明不能绕过数据库角色降权。
func TestAuthorization_StaleAdminCannotReadAllUsers(t *testing.T) {
	s, _, ctx := securityServer(t)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 2, RoleID: "10", RoleName: "administrator"})
	result, err := s.ListUsers(ctx, &systemv1.ListUsersRequest{Size: 100})
	require.NoError(t, err)
	require.Len(t, result.Records, 1)
	require.Equal(t, "staff", result.Records[0].Account)
}

// TestAuthorization_UserWritesCannotEscapeScope 验证修改、删除和重置密码都受当前数据范围约束。
func TestAuthorization_UserWritesCannotEscapeScope(t *testing.T) {
	s, db, ctx := securityServer(t)
	verifyAuthorizationScopedWrites(t, s, db, ctx)
}

func verifyAuthorizationScopedWrites(t *testing.T, s *SystemServer, db *gorm.DB, ctx context.Context) {
	t.Helper()
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 3, Account: "outside", RoleID: "20", DeptID: 200, Status: 1}).Error)
	_, err := s.SaveUser(ctx, &systemv1.SaveUserRequest{Id: 3, Account: "outside", RoleId: "20", DeptId: 200, Name: "越权修改"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	deleted, err := s.DeleteUsers(ctx, &systemv1.DeleteUsersRequest{Ids: []int64{3}})
	require.NoError(t, err)
	require.Zero(t, deleted.Affected)
	reset, err := s.ResetPassword(ctx, &systemv1.ResetPasswordRequest{UserIds: []int64{3}})
	require.NoError(t, err)
	require.Zero(t, reset.Affected)
	_, err = s.ResetPassword(ctx, &systemv1.ResetPasswordRequest{UserIds: []int64{1}})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "普通角色不能重置管理员密码")
	_, err = s.SaveUser(ctx, &systemv1.SaveUserRequest{Id: 2, Account: "staff", RoleId: "20", DeptId: 200})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "不能通过修改本人部门扩大后续数据范围")
}

// TestAuthorization_InvalidGrantDoesNotClearExistingMenus 验证错误角色和菜单授权不会清空原有关系。
func TestAuthorization_InvalidGrantDoesNotClearExistingMenus(t *testing.T) {
	s, db, ctx := securityServer(t)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	require.NoError(t, db.Create(&model.Menu{ID: 100, Code: "existing", Name: "现有权限", Category: 2, Action: "user:add"}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 100, RoleID: 20, MenuID: 100}).Error)
	_, err := s.GrantRoleMenus(ctx, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{20}, MenuIds: []int64{999}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	var count int64
	require.NoError(t, db.Model(&model.RoleMenu{}).Where("role_id = 20").Count(&count).Error)
	require.EqualValues(t, 1, count)
}

// TestAuthorization_MissingRoleFailsClosed 验证无角色和角色查询错误不能退化为全部数据。
func TestAuthorization_MissingRoleFailsClosed(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = 2").Update("role_id", "999").Error)
	_, err := s.ListUsers(ctx, &systemv1.ListUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.NoError(t, db.Migrator().DropTable(&model.Role{}))
	_, err = s.ListUsers(ctx, &systemv1.ListUsersRequest{})
	require.Error(t, err)
}

// TestAuthorization_TenantAdminCannotChangeGlobalMenus 验证租户管理员不能更改跨租户共享的权限定义。
func TestAuthorization_TenantAdminCannotChangeGlobalMenus(t *testing.T) {
	s, _, ctx := securityServer(t)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	_, err := s.SaveMenu(ctx, &systemv1.SaveMenuRequest{Name: "全局菜单", Category: 1})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.DeleteMenus(ctx, &systemv1.DeleteMenusRequest{Ids: []int64{100}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

// TestPlatformTenantBoundary_TenantDictRegionAndMenus 验证 C1+H8：平台独占接口拒访与非 000000 租户菜单/按钮/授权过滤。
func TestPlatformTenantBoundary_TenantDictRegionAndMenus(t *testing.T) {
	s, db, tenantCtx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Dict{}, &model.Region{}, &model.TopMenu{}, &model.TopMenuSetting{}))

	// 准备 000000 平台超管与普通用户，以及 100001 租户普通管理员和普通员工
	platformBase := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	require.NoError(t, db.WithContext(platformBase).Create(&[]model.Role{
		{ID: 100, RoleName: "平台超管", RoleAlias: "administrator", DataScopeType: 1},
		{ID: 101, RoleName: "平台专员", RoleAlias: "operator", DataScopeType: 1},
	}).Error)
	require.NoError(t, db.WithContext(platformBase).Create(&[]model.User{
		{ID: 1001, Account: "padmin", RoleID: "100", Status: 1},
		{ID: 1002, Account: "pop", RoleID: "101", Status: 1},
	}).Error)
	platformAdminCtx := jwt.WithClaims(platformBase, &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 1001, RoleID: "100", RoleName: "administrator"})
	platformOpCtx := jwt.WithClaims(platformBase, &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 1002, RoleID: "101", RoleName: "operator"})
	tenantAdminCtx := jwt.WithClaims(tenantCtx, &jwt.BladeClaims{TenantID: "100001", UserID: 1, RoleID: "10", RoleName: "administrator"})

	// 1. 租户管理接口：非 000000 或非超管一律 PermissionDenied
	for _, badCtx := range []context.Context{tenantAdminCtx, platformOpCtx} {
		_, err := s.ListTenants(badCtx, &systemv1.ListTenantsRequest{})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		_, err = s.SaveTenant(badCtx, &systemv1.SaveTenantRequest{TenantId: "100009", TenantName: "越权租户"})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		_, err = s.DeleteTenants(badCtx, &systemv1.DeleteTenantsRequest{Ids: []int64{1}})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
	}

	// 2. 字典与行政区划写删入口：非 000000 拒绝，000000 放行，普通租户可读
	_, err := s.SaveDict(tenantAdminCtx, &systemv1.SaveDictRequest{Code: "sex", DictKey: "1", DictValue: "男"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.DeleteDicts(tenantAdminCtx, &systemv1.DeleteDictsRequest{Ids: []int64{1}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.SaveRegion(tenantAdminCtx, &systemv1.SaveRegionRequest{Code: "1100", Name: "北京"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.DeleteRegions(tenantAdminCtx, &systemv1.DeleteRegionsRequest{Codes: []string{"1100"}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	savedDict, err := s.SaveDict(platformAdminCtx, &systemv1.SaveDictRequest{Code: "sex", DictKey: "1", DictValue: "男"})
	require.NoError(t, err)
	require.Greater(t, savedDict.Id, int64(0))
	dictsForTenant, err := s.ListDicts(tenantAdminCtx, &systemv1.ListDictsRequest{Code: "sex"})
	require.NoError(t, err)
	require.EqualValues(t, 1, dictsForTenant.Total)

	_, err = s.SaveRegion(platformAdminCtx, &systemv1.SaveRegionRequest{Code: "1100", Name: "北京"})
	require.NoError(t, err)
	regTree, err := s.GetRegionTree(tenantAdminCtx, &systemv1.GetRegionTreeRequest{})
	require.NoError(t, err)
	require.Len(t, regTree.Tree, 1)

	// 3. 平台独占菜单与关联按钮在 GetUser / GetUserRoutes / GetMenuTree / GetTopMenuGrantTree / validateMenuGrant 五处过滤与拒授
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 500, ParentID: 0, Code: "system", Name: "系统管理", Path: "/system", Component: "Layout", Category: 1, Sort: 1},
		{ID: 501, ParentID: 500, Code: "user", Name: "用户管理", Path: "/system/user", Component: "views/system/user", Category: 1, Sort: 1},
		{ID: 502, ParentID: 500, Code: "tenant", Name: "租户管理", Path: "/system/tenant", Component: "views/system/tenant", Category: 1, Sort: 2},
		{ID: 503, ParentID: 500, Code: "dict", Name: "字典管理", Path: "/system/dict", Component: "views/system/dict", Category: 1, Sort: 3},
		{ID: 504, ParentID: 500, Code: "menu", Name: "菜单管理", Path: "/system/menu", Component: "views/system/menu", Category: 1, Sort: 4},
		{ID: 505, ParentID: 0, Code: "base", Name: "基础管理", Path: "/base", Component: "Layout", Category: 1, Sort: 2},
		{ID: 506, ParentID: 505, Code: "region", Name: "行政区划", Path: "/base/region", Component: "views/base/region", Category: 1, Sort: 1},
		{ID: 511, ParentID: 501, Code: "user_add", Name: "用户新增", Category: 2, Action: "user:add"},
		{ID: 512, ParentID: 502, Code: "tenant_add", Name: "租户新增", Category: 2, Action: "tenant:add"},
		{ID: 513, ParentID: 503, Code: "dict_add", Name: "字典新增", Category: 2, Action: "dict:add"},
		{ID: 514, ParentID: 504, Code: "menu_add", Name: "菜单新增", Category: 2, Action: "menu:add"},
		{ID: 515, ParentID: 504, Code: "menu_list", Name: "菜单查询", Category: 2, Action: "menu:list"},
		{ID: 516, ParentID: 506, Code: "region_add", Name: "区划新增", Category: 2, Action: "region:add"},
	}).Error)

	// 即使历史数据里 100001 角色已被授予平台独占菜单与按钮，也不得返回给非 000000 租户用户
	var rmID int64 = 500
	for _, mid := range []int64{500, 501, 502, 503, 504, 505, 506, 511, 512, 513, 514, 515, 516} {
		rmID++
		require.NoError(t, db.Create(&model.RoleMenu{ID: snowflake.ID(rmID), RoleID: 10, MenuID: snowflake.ID(mid)}).Error)
		rmID++
		require.NoError(t, db.Create(&model.RoleMenu{ID: snowflake.ID(rmID), RoleID: 100, MenuID: snowflake.ID(mid)}).Error)
	}

	// GetUser: 100001 过滤平台按钮，仅保留 user:add；000000 保留全部
	uTenant, err := s.GetUser(tenantAdminCtx, &systemv1.GetUserRequest{UserId: 1})
	require.NoError(t, err)
	require.Equal(t, []string{"user:add"}, uTenant.Permissions)
	uPlatform, err := s.GetUser(platformAdminCtx, &systemv1.GetUserRequest{UserId: 1001})
	require.NoError(t, err)
	require.Contains(t, uPlatform.Permissions, "tenant:add")
	require.Contains(t, uPlatform.Permissions, "dict:add")

	// GetUserRoutes: 100001 过滤平台菜单与按钮，且 /base 在 /base/region 被剔除后自动隐藏
	rTenant, err := s.GetUserRoutes(tenantAdminCtx, &systemv1.GetUserRoutesRequest{UserId: 1})
	require.NoError(t, err)
	require.Equal(t, []string{"user:add"}, rTenant.Buttons)
	var tenantPaths []string
	for _, r := range rTenant.Routes {
		tenantPaths = append(tenantPaths, r.Path)
	}
	require.ElementsMatch(t, []string{"/system", "/system/user"}, tenantPaths)

	rPlatform, err := s.GetUserRoutes(platformAdminCtx, &systemv1.GetUserRoutesRequest{UserId: 1001})
	require.NoError(t, err)
	var platformPaths []string
	for _, r := range rPlatform.Routes {
		platformPaths = append(platformPaths, r.Path)
	}
	require.Contains(t, platformPaths, "/system/tenant")
	require.Contains(t, platformPaths, "/base")
	require.Contains(t, platformPaths, "/base/region")

	// GetMenuTree: 100001 过滤平台菜单、关联按钮及空 /base 目录
	treeTenant, err := s.GetMenuTree(tenantAdminCtx, &systemv1.GetMenuTreeRequest{})
	require.NoError(t, err)
	var treeIDs []int64
	for _, m := range treeTenant.List {
		treeIDs = append(treeIDs, m.Id)
	}
	require.ElementsMatch(t, []int64{500, 501, 511}, treeIDs)

	// GetTopMenuGrantTree: 100001 超管分支也过滤平台菜单及空 /base
	topTreeTenant, err := s.GetTopMenuGrantTree(tenantAdminCtx, &systemv1.GetTopMenuGrantTreeRequest{})
	require.NoError(t, err)
	var topTreeIDs []int64
	for _, m := range topTreeTenant.Menu {
		topTreeIDs = append(topTreeIDs, m.Id)
	}
	require.ElementsMatch(t, []int64{500, 501}, topTreeIDs)

	// GrantRoleMenus: 非 000000 租户即使超管也不可授予平台独占菜单或按钮
	for _, badMenuID := range []int64{502, 503, 504, 506, 512, 513, 514, 515, 516} {
		_, err = s.GrantRoleMenus(tenantAdminCtx, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{20}, MenuIds: []int64{badMenuID}})
		require.Equal(t, codes.PermissionDenied, status.Code(err), "menu_id=%d", badMenuID)
	}
	// 平台租户可正常授予
	_, err = s.GrantRoleMenus(platformAdminCtx, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{101}, MenuIds: []int64{502, 512}})
	require.NoError(t, err)
}

// TestAuthorization_H11_NonSuperAdminRoleHierarchyProtection 验证 H11：非超管不得冻结/修改拥有更高角色的同范围用户，也不得清空或降级他人高权角色权限。
func TestAuthorization_H11_NonSuperAdminRoleHierarchyProtection(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.WithContext(ctx).Create(&model.Dept{ID: 100, DeptName: "本部门"}).Error)
	// staff (User 2, Role 20) 拥有 role:grant 与 user:edit 权限
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 701, Code: "u_edit", Name: "编辑用户", Category: 2, Action: "user:edit"},
		{ID: 702, Code: "r_grant", Name: "角色授权", Category: 2, Action: "role:grant"},
		{ID: 703, Code: "u_del", Name: "高权删除", Category: 2, Action: "user:delete"},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 701, RoleID: 20, MenuID: 701},
		{ID: 702, RoleID: 20, MenuID: 702},
		{ID: 703, RoleID: 30, MenuID: 703},
	}).Error)

	// 1. 同部门 (DeptID=100) 内非超管用户 300 持有更高角色 30 (staff 不持有角色 30)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{
		ID: 300, Account: "director_peer", Name: "同部门高权非超管", DeptID: 100, RoleID: "30", Status: 1,
	}).Error)

	// staff 保持 RoleId="30" 不变但试图冻结或修改该用户 -> 必须拒绝
	_, err := s.SaveUser(ctx, &systemv1.SaveUserRequest{
		Id: 300, Account: "director_peer", Name: "被篡改", DeptId: 100, RoleId: "30", Status: 2,
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	var reloaded model.User
	require.NoError(t, db.WithContext(ctx).First(&reloaded, 300).Error)
	require.Equal(t, 1, reloaded.Status)
	require.Equal(t, "同部门高权非超管", reloaded.Name)

	// 2. staff 尝试清空或降级持有高权 (user:delete) 的角色 30 的菜单权限 -> 必须拒绝且保留原授权
	_, err = s.GrantRoleMenus(ctx, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{30}, MenuIds: []int64{}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.GrantRoleMenus(ctx, &systemv1.GrantRoleMenusRequest{RoleIds: []int64{30}, MenuIds: []int64{701}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	var rmCount int64
	require.NoError(t, db.Model(&model.RoleMenu{}).Where("role_id = 30 AND menu_id = 703").Count(&rmCount).Error)
	require.EqualValues(t, 1, rmCount)
}

// TestDeleteMenus_L2_CrossTenantTopMenuCleanup 验证 L2：删除全局菜单同步清理全部租户的 blade_top_menu_setting 关联。
func TestDeleteMenus_L2_CrossTenantTopMenuCleanup(t *testing.T) {
	s, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))

	ctx000 := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
	require.NoError(t, db.WithContext(ctx000).Create(&model.Role{ID: 100, RoleName: "平台超管", RoleAlias: "administrator", DataScopeType: 1}).Error)
	require.NoError(t, db.WithContext(ctx000).Create(&model.User{ID: 101, Account: "padmin", RoleID: "100", Status: 1}).Error)
	platformCtx := jwt.WithClaims(ctx000, &jwt.BladeClaims{TenantID: tenant.DefaultTenantID, UserID: 101, RoleID: "100", RoleName: "administrator"})

	menuResp, err := s.SaveMenu(platformCtx, &systemv1.SaveMenuRequest{Code: "global_x", Name: "全局菜单", Path: "/global-x", Component: "Layout", Category: 1})
	require.NoError(t, err)

	ctx101 := tenant.WithTenant(t.Context(), "100001")
	require.NoError(t, db.WithContext(ctx000).Create(&model.TopMenuSetting{ID: 901, TopMenuID: 10, MenuID: snowflake.ID(menuResp.Id)}).Error)
	require.NoError(t, db.WithContext(ctx101).Create(&model.TopMenuSetting{ID: 902, TopMenuID: 20, MenuID: snowflake.ID(menuResp.Id)}).Error)

	delResp, err := s.DeleteMenus(platformCtx, &systemv1.DeleteMenusRequest{Ids: []int64{menuResp.Id}})
	require.NoError(t, err)
	require.EqualValues(t, 1, delResp.Affected)

	var remaining int64
	require.NoError(t, db.WithContext(tenant.WithCrossTenant(ctx000)).Model(&model.TopMenuSetting{}).Where("menu_id = ?", menuResp.Id).Count(&remaining).Error)
	require.Zero(t, remaining)
}
