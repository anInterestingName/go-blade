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
