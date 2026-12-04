// Package server 验证目标用户管理详情和资料更新的权限、租户及数据范围边界。
package server

import (
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestUserDetail_ManagedFrozenUserAndBoundaries 验证冻结用户可管理，详情与写入遵守数据范围和租户。
func TestUserDetail_ManagedFrozenUserAndBoundaries(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Post{}))
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Dept{{ID: 100, DeptName: "本级"}, {ID: 200, DeptName: "其他部门"}}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.Post{ID: 50, PostName: "岗位", PostCode: "test"}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.User{
		{ID: 3, Account: "frozen", Name: "冻结昵称", RealName: "冻结姓名", Email: "frozen@example.test", Phone: "13800000000", DeptID: 100, PostID: "50", RoleID: "20", Status: 2},
		{ID: 4, Account: "outside", Name: "范围外", DeptID: 200, RoleID: "20", Status: 1},
	}).Error)
	foreign := tenant.WithTenant(t.Context(), "100002")
	require.NoError(t, db.WithContext(foreign).Create(&model.User{ID: 5, Account: "foreign", DeptID: 100, Status: 1}).Error)
	_, err := s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: 3})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.NoError(t, db.Create(&[]model.Menu{{ID: 1000, Category: 2, Action: "user:list"}, {ID: 1001, Category: 2, Action: "user:edit"}}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{{ID: 1000, RoleID: 20, MenuID: 1000}, {ID: 1001, RoleID: 20, MenuID: 1001}}).Error)
	got, err := s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: 3})
	require.NoError(t, err)
	require.EqualValues(t, 2, got.User.Status)
	require.Equal(t, "冻结姓名", got.User.RealName)
	for _, id := range []int64{4, 5} {
		_, err = s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: id})
		require.Equal(t, codes.NotFound, status.Code(err))
	}
	_, err = s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.GetUserDetail(foreign, &systemv1.GetUserDetailRequest{UserId: 3})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = s.SaveUser(ctx, &systemv1.SaveUserRequest{Id: 3, Account: got.User.Account, Name: got.User.Name, RealName: got.User.RealName, Email: got.User.Email, Phone: got.User.Phone, DeptId: 100, PostId: "50", RoleId: "20", Status: 1})
	require.NoError(t, err, "普通维护者可解冻数据范围内的用户，与登录失败锁解锁不同")
	got, err = s.GetUserDetail(ctx, &systemv1.GetUserDetailRequest{UserId: 3})
	require.NoError(t, err)
	require.Equal(t, "50", got.User.PostId)
	require.Equal(t, "冻结姓名", got.User.RealName)
	require.EqualValues(t, 1, got.User.Status)
	adminCtx := jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "100001", UserID: 1})
	_, err = s.SaveUser(adminCtx, &systemv1.SaveUserRequest{Id: 3, Account: "frozen", Name: "冻结昵称", DeptId: 100, PostId: "999", RoleId: "20", Status: 1})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "拒绝不存在或外租户岗位")
}

// TestManagement_MenuTenantAndRegionIntegrity 验证菜单防环、删除保护、租户编码和区划编码约束。
func TestManagement_MenuTenantAndRegionIntegrity(t *testing.T) {
	s, db, _ := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}, &model.Region{}))
	ctx := tenant.WithTenant(t.Context(), "000000")
	require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 100, RoleAlias: "administrator", RoleName: "管理", DataScopeType: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 101, Account: "global", RoleID: "100", Status: 1}).Error)
	ctx = jwt.WithClaims(ctx, &jwt.BladeClaims{TenantID: "000000", UserID: 101})
	root, err := s.SaveMenu(ctx, &systemv1.SaveMenuRequest{Name: "菜单", Code: "test", Path: "/test", Component: "Layout", Category: 1})
	require.NoError(t, err)
	child, err := s.SaveMenu(ctx, &systemv1.SaveMenuRequest{Name: "按钮", Code: "test_add", Category: 2, ParentId: root.Id, Action: "user:add"})
	require.NoError(t, err)
	_, err = s.SaveMenu(ctx, &systemv1.SaveMenuRequest{Id: root.Id, ParentId: child.Id, Name: "菜单", Code: "test", Path: "/test", Component: "Layout"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.DeleteMenus(ctx, &systemv1.DeleteMenusRequest{Ids: []int64{root.Id}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.DeleteMenus(ctx, &systemv1.DeleteMenusRequest{Ids: []int64{child.Id}})
	require.NoError(t, err)
	created, err := s.SaveTenant(ctx, &systemv1.SaveTenantRequest{TenantId: "000000", TenantName: "管理租户"})
	require.NoError(t, err)
	_, err = s.SaveTenant(ctx, &systemv1.SaveTenantRequest{TenantId: "000000", TenantName: "重复"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.SaveTenant(ctx, &systemv1.SaveTenantRequest{Id: created.Id, TenantName: "管理租户", Status: 2})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.DeleteTenants(ctx, &systemv1.DeleteTenantsRequest{Ids: []int64{created.Id}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.SaveRegion(ctx, &systemv1.SaveRegionRequest{Code: "0100", Name: "一级", ParentCode: "00", RegionLevel: 1})
	require.NoError(t, err)
	_, err = s.SaveRegion(ctx, &systemv1.SaveRegionRequest{Code: "010001", Name: "二级", ParentCode: "0100", RegionLevel: 2})
	require.NoError(t, err)
	_, err = s.SaveRegion(ctx, &systemv1.SaveRegionRequest{Code: "0100", Name: "一级", ParentCode: "010001", RegionLevel: 1})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = s.DeleteRegions(ctx, &systemv1.DeleteRegionsRequest{Codes: []string{"0100"}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	got, err := s.ListRegions(ctx, &systemv1.ListRegionsRequest{ParentCode: "0100"})
	require.NoError(t, err)
	require.Len(t, got.Records, 1)
	require.Equal(t, "010001", got.Records[0].Code)
}
