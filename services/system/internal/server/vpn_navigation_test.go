// Package server 验证 VPN 导航目录和既有角色授权的兼容性。
package server

import (
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
)

// TestVPNMenuGroup 验证 VPN 目录随可见子菜单返回，并保持顶部菜单分组的范围。
func TestVPNMenuGroup(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))
	require.NoError(t, db.Create(&[]model.Menu{
		{ID: 100, Code: "vpn", Name: "VPN", Path: "/vpn", Component: "Layout", Sort: 20},
		{ID: 101, ParentID: 100, Code: "vpnPanel", Path: vpnv1.PanelMenuPath, Sort: 20},
		{ID: 102, ParentID: 100, Code: "vpnAccounts", Path: vpnv1.AccountMenuPath, Sort: 21},
		{ID: 103, ParentID: 100, Code: "vpnPlans", Path: vpnv1.PlanMenuPath, Sort: 22},
		{ID: 104, ParentID: 100, Code: "vpnSettings", Path: vpnv1.SettingsMenuPath, Sort: 24},
		{ID: 111, ParentID: 101, Code: "panel_view", Category: 2, Action: vpnv1.PermissionPanelView},
		{ID: 112, ParentID: 102, Code: "account_view", Category: 2, Action: vpnv1.PermissionAccountView},
		{ID: 113, ParentID: 103, Code: "plan_view", Category: 2, Action: vpnv1.PermissionPlanView},
		{ID: 114, ParentID: 104, Code: "settings_view", Category: 2, Action: vpnv1.PermissionSettingsView},
	}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{
		{ID: 201, RoleID: 20, MenuID: 101}, {ID: 211, RoleID: 20, MenuID: 111},
		{ID: 202, RoleID: 20, MenuID: 102}, {ID: 212, RoleID: 20, MenuID: 112},
		{ID: 203, RoleID: 20, MenuID: 103}, {ID: 213, RoleID: 20, MenuID: 113},
		{ID: 214, RoleID: 20, MenuID: 114},
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.TopMenu{ID: 300, Code: "ops", Name: "运营", Status: 1}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&model.TopMenuSetting{ID: 301, TopMenuID: 300, MenuID: 102}).Error)

	routeIDs := func(topMenuID int64) []int64 {
		t.Helper()
		result, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{UserId: 2, TopMenuId: topMenuID})
		require.NoError(t, err)
		var ids []int64
		for _, route := range result.GetRoutes() {
			ids = append(ids, route.GetId())
		}
		return ids
	}

	require.Equal(t, []int64{100, 102, 103}, routeIDs(0))
	require.Equal(t, []int64{100, 102}, routeIDs(300))
	require.NoError(t, db.WithContext(ctx).Model(&model.TopMenuSetting{}).Where("id = ?", 301).Update("menu_id", 100).Error)
	require.Equal(t, []int64{100, 102, 103}, routeIDs(300))

	require.NoError(t, db.Create(&model.RoleMenu{ID: 200, RoleID: 20, MenuID: 100}).Error)
	require.Equal(t, []int64{100, 102, 103}, routeIDs(0))
	require.NoError(t, db.Delete(&model.RoleMenu{}, []int64{212, 213}).Error)
	require.Empty(t, routeIDs(0), "角色仅拥有目录或无权访问其页面时，隐藏目录")
	require.Empty(t, routeIDs(300))
}
