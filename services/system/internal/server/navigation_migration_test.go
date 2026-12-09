// Package server 验证 000031 与 000033 迁移后的菜单重构、路由授权及顶部导航拓扑行为。
package server

import (
	"testing"

	authv1 "github.com/go-blade/api/proto/auth/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	vpnv1 "github.com/go-blade/api/proto/vpn/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
)

// TestNavigationNoticeAndWorkbenchTopology 验证 000031 迁移后通知公告归属 /system、
// 顶部菜单仅绑 101 时自动连通 200，以及纯读者/自定义 /desk 子菜单角色的路由与顶部导航边界。
func TestNavigationNoticeAndWorkbenchTopology(t *testing.T) {
	const (
		menuDesk       snowflake.ID = 1123598815738675100
		menuNotice     snowflake.ID = 1123598815738675101
		menuSystem     snowflake.ID = 1123598815738675200
		menuUser       snowflake.ID = 1123598815738675201
		menuNoticeView snowflake.ID = 1123598815738675313
		menuNoticeAdd  snowflake.ID = 1123598815738675329
		topWorkbench   snowflake.ID = 9001
		topSystem      snowflake.ID = 9002
	)

	t.Run("默认迁移拓扑_notice归属system且纯读者不可见", func(t *testing.T) {
		s, db, ctx := securityServer(t)
		require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))

		// /desk(100) 已在 000031 逻辑下线，notice(101) 迁入 /system(200) 且 sort=12
		require.NoError(t, db.Create(&[]model.Menu{
			{ID: menuDesk, ParentID: 0, Code: "desk", Name: "工作台", Path: "/desk", Component: "Layout", Sort: 1, Category: 1, Status: 1, IsDeleted: 1},
			{ID: menuSystem, ParentID: 0, Code: "system", Name: "系统管理", Path: "/system", Component: "Layout", Sort: 2, Category: 1, Status: 1, IsDeleted: 0},
			{ID: menuUser, ParentID: menuSystem, Code: "user", Name: "用户管理", Path: "/system/user", Component: "views/system/user", Sort: 1, Category: 1, Status: 1, IsDeleted: 0},
			{ID: menuNotice, ParentID: menuSystem, Code: "notice", Name: "通知公告", Path: "/desk/notice", Component: "views/desk/notice", Sort: 12, Category: 1, Status: 1, IsDeleted: 0},
			{ID: menuNoticeView, ParentID: menuNotice, Code: "notice_view", Name: "公告查看", Category: 2, Action: "desk:notice:view", Sort: 1, Status: 1, IsDeleted: 0},
			{ID: menuNoticeAdd, ParentID: menuNotice, Code: "gw_notice_add", Name: "公告提交", Category: 2, Action: "notice:add", Sort: 2, Status: 1, IsDeleted: 0},
		}).Error)

		// 纯读者角色(50) 与用户(3) 在 000031 清理后不再持有 100/101/313 与 200
		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 50, RoleName: "纯读者", RoleAlias: "reader", DataScopeType: 5}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 3, Account: "reader", RoleID: "50", DeptID: 100, Status: 1}).Error)

		// 管理角色(20, user_id=2) 持有 200、201、101、313、329
		require.NoError(t, db.Create(&[]model.RoleMenu{
			{ID: 1001, RoleID: 20, MenuID: menuSystem},
			{ID: 1002, RoleID: 20, MenuID: menuUser},
			{ID: 1003, RoleID: 20, MenuID: menuNotice},
			{ID: 1004, RoleID: 20, MenuID: menuNoticeView},
			{ID: 1005, RoleID: 20, MenuID: menuNoticeAdd},
		}).Error)

		// 顶栏 9001 仅绑定 101（未绑定 200）；顶栏 9002 绑定 200
		require.NoError(t, db.WithContext(ctx).Create(&[]model.TopMenu{
			{ID: topWorkbench, Code: "workbench", Name: "工作台", Source: "el-icon-monitor", Sort: 1, Status: 1},
			{ID: topSystem, Code: "sys", Name: "系统", Source: "el-icon-setting", Sort: 2, Status: 1},
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.TopMenuSetting{
			{ID: 2001, TopMenuID: topWorkbench, MenuID: menuNotice},
			{ID: 2002, TopMenuID: topSystem, MenuID: menuSystem},
		}).Error)

		// 1. 管理角色全量路由：拿到 /system(200) -> /desk/notice(101) 与 /system/user(201)，不包含 /desk(100)
		allRoutesResp, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{UserId: 2})
		require.NoError(t, err)
		require.Equal(t, []int64{menuUser.Int64(), menuSystem.Int64(), menuNotice.Int64()}, collectRouteIDs(allRoutesResp.GetRoutes()))
		require.Equal(t, []string{"desk:notice:view", "notice:add"}, allRoutesResp.GetButtons())

		var noticeRoute *systemv1.MenuInfo
		for _, r := range allRoutesResp.GetRoutes() {
			if r.GetId() == menuNotice.Int64() {
				noticeRoute = r
				break
			}
		}
		require.NotNil(t, noticeRoute)
		require.Equal(t, menuSystem.Int64(), noticeRoute.GetParentId())
		require.Equal(t, "/desk/notice", noticeRoute.GetPath())
		require.EqualValues(t, 12, noticeRoute.GetSort())

		// 2. 顶栏 9001 仅绑 101 时，GetUserRoutes 与 filterRoutesByTopMenu 均自动向上连通 200，且不泄漏 201
		topFilteredResp, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{UserId: 2, TopMenuId: topWorkbench.Int64()})
		require.NoError(t, err)
		require.Equal(t, []int64{menuSystem.Int64(), menuNotice.Int64()}, collectRouteIDs(topFilteredResp.GetRoutes()))

		directFiltered, err := s.filterRoutesByTopMenu(ctx, topWorkbench.Int64(), allRoutesResp.GetRoutes())
		require.NoError(t, err)
		require.Equal(t, []int64{menuSystem.Int64(), menuNotice.Int64()}, collectRouteIDs(directFiltered))

		// 3. GetUserTopMenus：管理角色同时可见 9001 与 9002
		adminTops, err := s.GetUserTopMenus(ctx, &systemv1.GetUserTopMenusRequest{UserId: 2})
		require.NoError(t, err)
		require.Len(t, adminTops.GetList(), 2)

		// 4. 纯读者角色：无 /desk、无 /system、无 /desk/notice，且顶栏不可见 9001/9002
		readerCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
			TenantID: "100001", UserID: 3, DeptID: 100, RoleID: "50", RoleName: "reader",
		})
		readerRoutes, err := s.GetUserRoutes(readerCtx, &systemv1.GetUserRoutesRequest{UserId: 3})
		require.NoError(t, err)
		require.Empty(t, readerRoutes.GetRoutes())
		require.Empty(t, readerRoutes.GetButtons())

		readerFiltered, err := s.GetUserRoutes(readerCtx, &systemv1.GetUserRoutesRequest{UserId: 3, TopMenuId: topWorkbench.Int64()})
		require.NoError(t, err)
		require.Empty(t, readerFiltered.GetRoutes())

		readerTops, err := s.GetUserTopMenus(readerCtx, &systemv1.GetUserTopMenusRequest{UserId: 3})
		require.NoError(t, err)
		require.Empty(t, readerTops.GetList())
	})

	t.Run("自定义desk子菜单保留时_不越权暴露system与notice", func(t *testing.T) {
		s, db, ctx := securityServer(t)
		require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))

		const menuDeskCustom snowflake.ID = 1123598815738675199
		require.NoError(t, db.Create(&[]model.Menu{
			{ID: menuDesk, ParentID: 0, Code: "desk", Name: "工作台", Path: "/desk", Component: "Layout", Sort: 1, Category: 1, Status: 1, IsDeleted: 0},
			{ID: menuDeskCustom, ParentID: menuDesk, Code: "deskCustom", Name: "自定义工作台", Path: "/desk/custom", Component: "views/desk/custom", Sort: 2, Category: 1, Status: 1, IsDeleted: 0},
			{ID: menuSystem, ParentID: 0, Code: "system", Name: "系统管理", Path: "/system", Component: "Layout", Sort: 2, Category: 1, Status: 1, IsDeleted: 0},
			{ID: menuNotice, ParentID: menuSystem, Code: "notice", Name: "通知公告", Path: "/desk/notice", Component: "views/desk/notice", Sort: 12, Category: 1, Status: 1, IsDeleted: 0},
			{ID: menuNoticeAdd, ParentID: menuNotice, Code: "gw_notice_add", Name: "公告提交", Category: 2, Action: "notice:add", Sort: 2, Status: 1, IsDeleted: 0},
		}).Error)

		require.NoError(t, db.WithContext(ctx).Create(&model.Role{ID: 50, RoleName: "自定义工作台角色", RoleAlias: "custom_desk", DataScopeType: 5}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.User{ID: 3, Account: "custom_desk", RoleID: "50", DeptID: 100, Status: 1}).Error)

		// 管理角色(20) 持有 100+199 与 200+101+329；自定义工作台角色(50) 仅持有 100+199
		require.NoError(t, db.Create(&[]model.RoleMenu{
			{ID: 1011, RoleID: 20, MenuID: menuDesk},
			{ID: 1012, RoleID: 20, MenuID: menuDeskCustom},
			{ID: 1013, RoleID: 20, MenuID: menuSystem},
			{ID: 1014, RoleID: 20, MenuID: menuNotice},
			{ID: 1015, RoleID: 20, MenuID: menuNoticeAdd},
			{ID: 1021, RoleID: 50, MenuID: menuDesk},
			{ID: 1022, RoleID: 50, MenuID: menuDeskCustom},
		}).Error)

		// 000031 在 100 保留时同时绑定 100 与 101 到顶栏分组
		require.NoError(t, db.WithContext(ctx).Create(&model.TopMenu{ID: topWorkbench, Code: "workbench", Name: "工作台", Source: "el-icon-monitor", Sort: 1, Status: 1}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.TopMenuSetting{
			{ID: 2011, TopMenuID: topWorkbench, MenuID: menuDesk},
			{ID: 2012, TopMenuID: topWorkbench, MenuID: menuNotice},
		}).Error)

		adminRoutes, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{UserId: 2, TopMenuId: topWorkbench.Int64()})
		require.NoError(t, err)
		require.Equal(t, []int64{menuDesk.Int64(), menuDeskCustom.Int64(), menuSystem.Int64(), menuNotice.Int64()}, collectRouteIDs(adminRoutes.GetRoutes()))

		customCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{
			TenantID: "100001", UserID: 3, DeptID: 100, RoleID: "50", RoleName: "custom_desk",
		})
		customRoutes, err := s.GetUserRoutes(customCtx, &systemv1.GetUserRoutesRequest{UserId: 3, TopMenuId: topWorkbench.Int64()})
		require.NoError(t, err)
		require.Equal(t, []int64{menuDesk.Int64(), menuDeskCustom.Int64()}, collectRouteIDs(customRoutes.GetRoutes()))

		customTops, err := s.GetUserTopMenus(customCtx, &systemv1.GetUserTopMenusRequest{UserId: 3})
		require.NoError(t, err)
		require.Len(t, customTops.GetList(), 1)
		require.Equal(t, topWorkbench.Int64(), customTops.GetList()[0].GetId())
	})
}

func collectRouteIDs(routes []*systemv1.MenuInfo) []int64 {
	ids := make([]int64, 0, len(routes))
	for _, r := range routes {
		if r != nil {
			ids = append(ids, r.GetId())
		}
	}
	return ids
}

// TestNavigationSystemSettingsCenter000033Topology 验证 000033 迁移后的「系统设置」7 子菜单、
// 「系统管理」10 项、「资源管理」留附件、非超管按权限子集自动向上连通顶级目录与顶栏分组，
// 以及 1324 存在自定义子节点时的保留与隔离边界。
func TestNavigationSystemSettingsCenter000033Topology(t *testing.T) {
	const (
		menuSystem          snowflake.ID = 1123598815738675200
		menuUser            snowflake.ID = 1123598815738675201
		menuDept            snowflake.ID = 1123598815738675202
		menuRole            snowflake.ID = 1123598815738675203
		menuMenu            snowflake.ID = 1123598815738675204
		menuDict            snowflake.ID = 1123598815738675205
		menuParam           snowflake.ID = 1123598815738675206
		menuPost            snowflake.ID = 1123598815738675207
		menuTenant          snowflake.ID = 1123598815738675208
		menuTag             snowflake.ID = 1123598815738675216
		menuClient          snowflake.ID = 1123598815738675400
		menuNotice          snowflake.ID = 1123598815738675101
		menuResource        snowflake.ID = 1123598815738675376
		menuOSS             snowflake.ID = 1123598815738675377
		menuAttach          snowflake.ID = 1123598815738675378
		menuOSSList         snowflake.ID = 1123598815738675348
		menuOSSAdd          snowflake.ID = 1123598815738675333
		menuOSSDelete       snowflake.ID = 1123598815738675334
		menuParamList       snowflake.ID = 1123598815738675347
		menuMail            snowflake.ID = 1123598815738681450
		menuMailView        snowflake.ID = 1123598815738681451
		menuVPN             snowflake.ID = 1123598815738681330
		menuVPNAccounts     snowflake.ID = 1123598815738681302
		menuVPNAccountView  snowflake.ID = 1123598815738681303
		menuVPNSettings     snowflake.ID = 1123598815738681324
		menuVPNSettingsView snowflake.ID = 1123598815738681325
		menuVPNSettingsEdit snowflake.ID = 1123598815738681326
		menuSystemSettings  snowflake.ID = 1123598815738681500
		menuSettingsGeneral snowflake.ID = 1123598815738681501
		menuGeneralView     snowflake.ID = 1123598815738681502
		menuGeneralEdit     snowflake.ID = 1123598815738681503
		menuSettingsSec     snowflake.ID = 1123598815738681504
		menuSecView         snowflake.ID = 1123598815738681505
		menuSecEdit         snowflake.ID = 1123598815738681506
		menuSettingsLegal   snowflake.ID = 1123598815738681507
		menuLegalView       snowflake.ID = 1123598815738681508
		menuLegalEdit       snowflake.ID = 1123598815738681509
		menuSettingsFeat    snowflake.ID = 1123598815738681510
		menuAuthView        snowflake.ID = 1123598815738681511
		menuAuthEdit        snowflake.ID = 1123598815738681512

		topSettingsAll snowflake.ID = 9101
		topFeatures    snowflake.ID = 9102
		topMail        snowflake.ID = 9103
		topVPN         snowflake.ID = 9104
	)

	build000033Menus := func(vpnSettingsDeleted int) []model.Menu {
		return []model.Menu{
			// 顶级「系统管理」保留 10 项组织与权限菜单（已迁出 mail 1450 与 param 206）
			{ID: menuSystem, ParentID: 0, Code: "system", Name: "系统管理", Path: "/system", Component: "Layout", Sort: 2, Category: 1, Status: 1},
			{ID: menuUser, ParentID: menuSystem, Code: "user", Name: "用户管理", Path: "/system/user", Component: "views/system/user", Sort: 1, Category: 1, Status: 1},
			{ID: menuDept, ParentID: menuSystem, Code: "dept", Name: "部门管理", Path: "/system/dept", Component: "views/system/dept", Sort: 2, Category: 1, Status: 1},
			{ID: menuRole, ParentID: menuSystem, Code: "role", Name: "角色管理", Path: "/system/role", Component: "views/system/role", Sort: 3, Category: 1, Status: 1},
			{ID: menuMenu, ParentID: menuSystem, Code: "menu", Name: "菜单管理", Path: "/system/menu", Component: "views/system/menu", Sort: 4, Category: 1, Status: 1},
			{ID: menuDict, ParentID: menuSystem, Code: "dict", Name: "字典管理", Path: "/system/dict", Component: "views/system/dict", Sort: 5, Category: 1, Status: 1},
			{ID: menuPost, ParentID: menuSystem, Code: "post", Name: "岗位管理", Path: "/system/post", Component: "views/system/post", Sort: 7, Category: 1, Status: 1},
			{ID: menuTenant, ParentID: menuSystem, Code: "tenant", Name: "租户管理", Path: "/system/tenant", Component: "views/system/tenant", Sort: 8, Category: 1, Status: 1},
			{ID: menuTag, ParentID: menuSystem, Code: "tag_manage", Name: "标签管理", Path: "/system/tag", Component: "views/system/tag", Sort: 10, Category: 1, Status: 1},
			{ID: menuClient, ParentID: menuSystem, Code: "client_management", Name: "客户端管理", Path: "/system/client", Component: "views/system/client", Sort: 11, Category: 1, Status: 1},
			{ID: menuNotice, ParentID: menuSystem, Code: "notice", Name: "通知公告", Path: "/desk/notice", Component: "views/desk/notice", Sort: 12, Category: 1, Status: 1},

			// 顶级「系统设置」含 7 个有序二级菜单（1..7）与精确权限按钮
			{ID: menuSystemSettings, ParentID: 0, Code: "systemSettings", Name: "系统设置", Path: "/settings", Component: "Layout", Sort: 3, Category: 1, Status: 1},
			{ID: menuSettingsGeneral, ParentID: menuSystemSettings, Code: "settingsGeneral", Name: "通用设置", Path: "/settings/general", Component: "views/settings/general", Sort: 1, Category: 1, Status: 1},
			{ID: menuGeneralView, ParentID: menuSettingsGeneral, Code: "settings_general_view", Name: "查看通用设置", Sort: 1, Category: 2, Action: "system:settings:general:view", Status: 1},
			{ID: menuGeneralEdit, ParentID: menuSettingsGeneral, Code: "settings_general_edit", Name: "修改通用设置", Sort: 2, Category: 2, Action: "system:settings:general:edit", Status: 1},
			{ID: menuSettingsSec, ParentID: menuSystemSettings, Code: "settingsSecurity", Name: "安全认证", Path: "/settings/security", Component: "views/settings/security", Sort: 2, Category: 1, Status: 1},
			{ID: menuSecView, ParentID: menuSettingsSec, Code: "settings_security_view", Name: "查看安全认证", Sort: 1, Category: 2, Action: "system:settings:security:view", Status: 1},
			{ID: menuSecEdit, ParentID: menuSettingsSec, Code: "settings_security_edit", Name: "修改安全认证", Sort: 2, Category: 2, Action: "system:settings:security:edit", Status: 1},
			{ID: menuSettingsLegal, ParentID: menuSystemSettings, Code: "settingsLegal", Name: "登录条款", Path: "/settings/legal", Component: "views/settings/legal", Sort: 3, Category: 1, Status: 1},
			{ID: menuLegalView, ParentID: menuSettingsLegal, Code: "settings_legal_view", Name: "查看登录条款", Sort: 1, Category: 2, Action: "system:settings:legal:view", Status: 1},
			{ID: menuLegalEdit, ParentID: menuSettingsLegal, Code: "settings_legal_edit", Name: "修改登录条款", Sort: 2, Category: 2, Action: "system:settings:legal:edit", Status: 1},
			{ID: menuSettingsFeat, ParentID: menuSystemSettings, Code: "settingsFeatures", Name: "功能开关", Path: authv1.SettingsFeaturesMenuPath, Component: "views/settings/features", Sort: 4, Category: 1, Status: 1},
			{ID: menuAuthView, ParentID: menuSettingsFeat, Code: "auth_settings_view", Name: "查看认证开关", Sort: 1, Category: 2, Action: authv1.PermissionSettingsView, Status: 1},
			{ID: menuAuthEdit, ParentID: menuSettingsFeat, Code: "auth_settings_edit", Name: "修改认证开关", Sort: 2, Category: 2, Action: authv1.PermissionSettingsEdit, Status: 1},
			{ID: menuVPNSettingsView, ParentID: menuSettingsFeat, Code: "vpn_settings_view", Name: "查看VPN设置", Sort: 3, Category: 2, Action: vpnv1.PermissionSettingsView, Status: 1},
			{ID: menuVPNSettingsEdit, ParentID: menuSettingsFeat, Code: "vpn_settings_edit", Name: "修改VPN设置", Sort: 4, Category: 2, Action: vpnv1.PermissionSettingsEdit, Status: 1},
			{ID: menuMail, ParentID: menuSystemSettings, Code: "mailSettings", Name: "邮件服务", Path: "/system/mail", Component: "views/system/mail", Sort: 5, Category: 1, Status: 1},
			{ID: menuMailView, ParentID: menuMail, Code: "mail_view", Name: "查看邮件配置", Sort: 1, Category: 2, Action: "system:mail:view", Status: 1},
			{ID: menuOSS, ParentID: menuSystemSettings, Code: "resource_oss", Name: "OSS配置", Path: "/resource/oss", Component: "views/resource/oss", Sort: 6, Category: 1, Status: 1},
			{ID: menuOSSList, ParentID: menuOSS, Code: "oss_list", Name: "查看OSS", Sort: 1, Category: 2, Action: "oss:list", Status: 1},
			{ID: menuOSSAdd, ParentID: menuOSS, Code: "oss_add", Name: "提交OSS", Sort: 2, Category: 2, Action: "oss:add", Status: 1},
			{ID: menuOSSDelete, ParentID: menuOSS, Code: "oss_delete", Name: "删除OSS", Sort: 3, Category: 2, Action: "oss:delete", Status: 1},
			{ID: menuParam, ParentID: menuSystemSettings, Code: "param", Name: "高级参数", Path: "/system/param", Component: "views/system/param", Sort: 7, Category: 1, Status: 1},
			{ID: menuParamList, ParentID: menuParam, Code: "param_list", Name: "查看参数", Sort: 1, Category: 2, Action: "param:list", Status: 1},

			// 顶级「资源管理」仅留「附件管理」
			{ID: menuResource, ParentID: 0, Code: "resource_management", Name: "资源管理", Path: "/resource", Component: "Layout", Sort: 7, Category: 1, Status: 1},
			{ID: menuAttach, ParentID: menuResource, Code: "resource_attach", Name: "附件管理", Path: "/resource/attach", Component: "views/resource/attach", Sort: 2, Category: 1, Status: 1},

			// VPN 目录及条件软删的 1324
			{ID: menuVPN, ParentID: 0, Code: "vpn", Name: "VPN 服务", Path: "/vpn", Component: "Layout", Sort: 20, Category: 1, Status: 1},
			{ID: menuVPNAccounts, ParentID: menuVPN, Code: "vpnAccounts", Name: "VPN 账户", Path: vpnv1.AccountMenuPath, Component: "views/vpn/accounts", Sort: 21, Category: 1, Status: 1},
			{ID: menuVPNAccountView, ParentID: menuVPNAccounts, Code: "vpn_account_view", Name: "查看VPN账户", Sort: 1, Category: 2, Action: vpnv1.PermissionAccountView, Status: 1},
			{ID: menuVPNSettings, ParentID: menuVPN, Code: "vpnSettings", Name: "VPN 设置", Path: vpnv1.SettingsMenuPath, Component: "views/vpn/settings", Sort: 24, Category: 1, Status: 1, IsDeleted: vpnSettingsDeleted},
		}
	}

	childrenOf := func(routes []*systemv1.MenuInfo, parentID snowflake.ID) []*systemv1.MenuInfo {
		var out []*systemv1.MenuInfo
		for _, r := range routes {
			if r != nil && r.GetParentId() == parentID.Int64() {
				out = append(out, r)
			}
		}
		return out
	}

	t.Run("默认000033拓扑_系统设置7子菜单_系统管理10项与资源管理留附件", func(t *testing.T) {
		s, db, ordinaryCtx := securityServer(t)
		require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))

		menus := build000033Menus(1)
		require.NoError(t, db.Create(&menus).Error)

		// 平台管理租户超管(tenant 000000, role 1001, user 1001) 与 普通租户管理员(tenant 100001, role 10, user 1)
		platformCtx := tenant.WithTenant(t.Context(), tenant.DefaultTenantID)
		require.NoError(t, db.WithContext(platformCtx).Create(&model.Role{
			ID: 1001, TenantID: tenant.DefaultTenantID, RoleName: "平台超管", RoleAlias: "administrator", Status: 1, DataScopeType: 1,
		}).Error)
		require.NoError(t, db.WithContext(platformCtx).Create(&model.User{
			ID: 1001, TenantID: tenant.DefaultTenantID, Account: "platform_admin", RoleID: "1001", Status: 1,
		}).Error)
		platformCtx = jwt.WithClaims(platformCtx, &jwt.BladeClaims{
			TenantID: tenant.DefaultTenantID, UserID: 1001, RoleID: "1001", RoleName: "administrator",
		})

		var grants []model.RoleMenu
		grantID := int64(3000)
		for _, m := range menus {
			if m.IsDeleted == 1 {
				continue
			}
			grantID++
			grants = append(grants, model.RoleMenu{ID: snowflake.ID(grantID), RoleID: 1001, MenuID: m.ID})
			grantID++
			grants = append(grants, model.RoleMenu{ID: snowflake.ID(grantID), RoleID: 10, MenuID: m.ID})
		}
		require.NoError(t, db.Create(&grants).Error)

		// 1. 平台超管：系统设置 7 子菜单、系统管理 10 项、资源管理 1 项附件、1324 已下线
		platformRoutes, err := s.GetUserRoutes(platformCtx, &systemv1.GetUserRoutesRequest{UserId: 1001})
		require.NoError(t, err)

		settingsChildren := childrenOf(platformRoutes.GetRoutes(), menuSystemSettings)
		require.Equal(t, []int64{
			menuSettingsGeneral.Int64(),
			menuSettingsSec.Int64(),
			menuSettingsLegal.Int64(),
			menuSettingsFeat.Int64(),
			menuMail.Int64(),
			menuOSS.Int64(),
			menuParam.Int64(),
		}, collectRouteIDs(settingsChildren))
		require.Equal(t, "邮件服务", settingsChildren[4].GetName())
		require.Equal(t, "/system/mail", settingsChildren[4].GetPath())
		require.Equal(t, "/resource/oss", settingsChildren[5].GetPath())
		require.Equal(t, "高级参数", settingsChildren[6].GetName())
		require.Equal(t, "/system/param", settingsChildren[6].GetPath())

		systemChildren := childrenOf(platformRoutes.GetRoutes(), menuSystem)
		require.Len(t, systemChildren, 10)
		require.NotContains(t, collectRouteIDs(systemChildren), menuMail.Int64())
		require.NotContains(t, collectRouteIDs(systemChildren), menuParam.Int64())

		resourceChildren := childrenOf(platformRoutes.GetRoutes(), menuResource)
		require.Equal(t, []int64{menuAttach.Int64()}, collectRouteIDs(resourceChildren))

		require.NotContains(t, collectRouteIDs(platformRoutes.GetRoutes()), menuVPNSettings.Int64())
		for _, perm := range []string{
			"system:settings:general:view", "system:settings:general:edit",
			"system:settings:security:view", "system:settings:security:edit",
			"system:settings:legal:view", "system:settings:legal:edit",
			authv1.PermissionSettingsView, authv1.PermissionSettingsEdit,
			vpnv1.PermissionSettingsView, vpnv1.PermissionSettingsEdit,
			"oss:list", "oss:add", "oss:delete",
		} {
			require.Contains(t, platformRoutes.GetButtons(), perm)
		}

		// 2. 普通租户管理员同样完整可见「系统设置」全部 7 个子菜单及新增设置权限（不被平台独占过滤误伤）
		ordinaryAdminCtx := jwt.WithClaims(ordinaryCtx, &jwt.BladeClaims{
			TenantID: "100001", UserID: 1, RoleID: "10", RoleName: "administrator",
		})
		ordinaryRoutes, err := s.GetUserRoutes(ordinaryAdminCtx, &systemv1.GetUserRoutesRequest{UserId: 1})
		require.NoError(t, err)
		require.Len(t, childrenOf(ordinaryRoutes.GetRoutes(), menuSystemSettings), 7)
		require.Contains(t, ordinaryRoutes.GetButtons(), authv1.PermissionSettingsView)
		require.Contains(t, ordinaryRoutes.GetButtons(), "system:settings:general:edit")
	})

	t.Run("非超管权限子集_自动向上连通顶级目录与顶栏分组边界", func(t *testing.T) {
		s, db, ctx := securityServer(t)
		require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))
		require.NoError(t, db.Create(build000033Menus(1)).Error)

		// 3 个非超管角色：VPN 运营(61)、邮件运维(62)、条款专员(63)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.Role{
			{ID: 61, RoleName: "VPN开关运维", RoleAlias: "vpn_ops", Status: 1, DataScopeType: 5},
			{ID: 62, RoleName: "邮件运维", RoleAlias: "mail_ops", Status: 1, DataScopeType: 5},
			{ID: 63, RoleName: "条款专员", RoleAlias: "legal_ops", Status: 1, DataScopeType: 5},
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.User{
			{ID: 610, Account: "vpn_ops_u", RoleID: "61", DeptID: 100, Status: 1},
			{ID: 620, Account: "mail_ops_u", RoleID: "62", DeptID: 100, Status: 1},
			{ID: 630, Account: "legal_ops_u", RoleID: "63", DeptID: 100, Status: 1},
		}).Error)

		// 000033 已按权限子集为存量角色幂等补齐 1500（及持有开关权限角色的 1510）
		require.NoError(t, db.Create(&[]model.RoleMenu{
			{ID: 4001, RoleID: 61, MenuID: menuSystemSettings},
			{ID: 4002, RoleID: 61, MenuID: menuSettingsFeat},
			{ID: 4003, RoleID: 61, MenuID: menuVPNSettingsView},
			{ID: 4011, RoleID: 62, MenuID: menuSystemSettings},
			{ID: 4012, RoleID: 62, MenuID: menuMail},
			{ID: 4013, RoleID: 62, MenuID: menuMailView},
			{ID: 4021, RoleID: 63, MenuID: menuSystemSettings},
			{ID: 4022, RoleID: 63, MenuID: menuSettingsLegal},
			{ID: 4023, RoleID: 63, MenuID: menuLegalView},
			{ID: 4024, RoleID: 63, MenuID: menuLegalEdit},
		}).Error)

		// 3 个顶栏分组：topSettingsAll 绑父目录 1500；topFeatures 仅绑子菜单 1510；topMail 仅绑子菜单 1450
		require.NoError(t, db.WithContext(ctx).Create(&[]model.TopMenu{
			{ID: topSettingsAll, Code: "settings_all", Name: "系统设置", Source: "el-icon-Setting", Sort: 1, Status: 1},
			{ID: topFeatures, Code: "features_only", Name: "功能开关", Source: "el-icon-SwitchButton", Sort: 2, Status: 1},
			{ID: topMail, Code: "mail_only", Name: "邮件服务", Source: "el-icon-Message", Sort: 3, Status: 1},
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.TopMenuSetting{
			{ID: 5001, TopMenuID: topSettingsAll, MenuID: menuSystemSettings},
			{ID: 5002, TopMenuID: topFeatures, MenuID: menuSettingsFeat},
			{ID: 5003, TopMenuID: topMail, MenuID: menuMail},
		}).Error)

		vpnCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 610, RoleID: "61", RoleName: "vpn_ops"})
		mailCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 620, RoleID: "62", RoleName: "mail_ops"})
		legalCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 630, RoleID: "63", RoleName: "legal_ops"})

		// 1. 仅绑子菜单 1510 的顶栏，为 VPN 运营角色自动向上连通顶级目录 1500 且不泄漏其他子菜单
		vpnByChildTop, err := s.GetUserRoutes(vpnCtx, &systemv1.GetUserRoutesRequest{UserId: 610, TopMenuId: topFeatures.Int64()})
		require.NoError(t, err)
		require.Equal(t, []int64{menuSystemSettings.Int64(), menuSettingsFeat.Int64()}, collectRouteIDs(vpnByChildTop.GetRoutes()))
		require.Equal(t, []string{vpnv1.PermissionSettingsView}, vpnByChildTop.GetButtons())

		// 绑定父目录 1500 的顶栏向下筛选不扩权，仅返回已授权子菜单
		vpnByParentTop, err := s.GetUserRoutes(vpnCtx, &systemv1.GetUserRoutesRequest{UserId: 610, TopMenuId: topSettingsAll.Int64()})
		require.NoError(t, err)
		require.Equal(t, []int64{menuSystemSettings.Int64(), menuSettingsFeat.Int64()}, collectRouteIDs(vpnByParentTop.GetRoutes()))

		vpnTops, err := s.GetUserTopMenus(vpnCtx, &systemv1.GetUserTopMenusRequest{UserId: 610})
		require.NoError(t, err)
		require.Len(t, vpnTops.GetList(), 2)
		require.Equal(t, topSettingsAll.Int64(), vpnTops.GetList()[0].GetId())
		require.Equal(t, topFeatures.Int64(), vpnTops.GetList()[1].GetId())

		// 2. 邮件运维角色：仅绑 1450 的顶栏自动向上连通 1500；无权看到 topFeatures
		mailByChildTop, err := s.GetUserRoutes(mailCtx, &systemv1.GetUserRoutesRequest{UserId: 620, TopMenuId: topMail.Int64()})
		require.NoError(t, err)
		require.Equal(t, []int64{menuSystemSettings.Int64(), menuMail.Int64()}, collectRouteIDs(mailByChildTop.GetRoutes()))

		mailTops, err := s.GetUserTopMenus(mailCtx, &systemv1.GetUserTopMenusRequest{UserId: 620})
		require.NoError(t, err)
		require.Len(t, mailTops.GetList(), 2)
		require.Equal(t, topSettingsAll.Int64(), mailTops.GetList()[0].GetId())
		require.Equal(t, topMail.Int64(), mailTops.GetList()[1].GetId())

		// 3. 条款专员：只可见 topSettingsAll 与 [1500, 1507]，不泄漏 1510 或 1450
		legalByParentTop, err := s.GetUserRoutes(legalCtx, &systemv1.GetUserRoutesRequest{UserId: 630, TopMenuId: topSettingsAll.Int64()})
		require.NoError(t, err)
		require.Equal(t, []int64{menuSystemSettings.Int64(), menuSettingsLegal.Int64()}, collectRouteIDs(legalByParentTop.GetRoutes()))

		legalTops, err := s.GetUserTopMenus(legalCtx, &systemv1.GetUserTopMenusRequest{UserId: 630})
		require.NoError(t, err)
		require.Len(t, legalTops.GetList(), 1)
		require.Equal(t, topSettingsAll.Int64(), legalTops.GetList()[0].GetId())
	})

	t.Run("1324存在自定义子节点时保留旧节点且不越权暴露", func(t *testing.T) {
		s, db, ctx := securityServer(t)
		require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))

		const menuVPNSettingsCustom snowflake.ID = 1123598815738681399
		menus := build000033Menus(0) // 存在自定义子节点时 000033 保护 1324 不逻辑下线
		menus = append(menus, model.Menu{
			ID: menuVPNSettingsCustom, ParentID: menuVPNSettings, Code: "vpnSettingsCustom",
			Name: "VPN自定义子页", Path: "/vpn/settings/custom", Component: "views/vpn/custom",
			Sort: 1, Category: 1, Status: 1, IsDeleted: 0,
		})
		require.NoError(t, db.Create(&menus).Error)

		require.NoError(t, db.WithContext(ctx).Create(&[]model.Role{
			{ID: 71, RoleName: "自定义VPN设置角色", RoleAlias: "vpn_custom_ops", Status: 1, DataScopeType: 5},
			{ID: 72, RoleName: "仅条款角色", RoleAlias: "legal_only", Status: 1, DataScopeType: 5},
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.User{
			{ID: 710, Account: "vpn_custom_u", RoleID: "71", DeptID: 100, Status: 1},
			{ID: 720, Account: "legal_only_u", RoleID: "72", DeptID: 100, Status: 1},
		}).Error)

		require.NoError(t, db.Create(&[]model.RoleMenu{
			// Role 71: 持有保留的 1324 + 自定义子页 1399 + 迁入后的 1500/1510/1325
			{ID: 4101, RoleID: 71, MenuID: menuVPN},
			{ID: 4102, RoleID: 71, MenuID: menuVPNSettings},
			{ID: 4103, RoleID: 71, MenuID: menuVPNSettingsCustom},
			{ID: 4104, RoleID: 71, MenuID: menuSystemSettings},
			{ID: 4105, RoleID: 71, MenuID: menuSettingsFeat},
			{ID: 4106, RoleID: 71, MenuID: menuVPNSettingsView},
			// Role 72: 仅持有 1500 + 1507 + 1508
			{ID: 4111, RoleID: 72, MenuID: menuSystemSettings},
			{ID: 4112, RoleID: 72, MenuID: menuSettingsLegal},
			{ID: 4113, RoleID: 72, MenuID: menuLegalView},
		}).Error)

		require.NoError(t, db.WithContext(ctx).Create(&model.TopMenu{
			ID: topVPN, Code: "vpn_top", Name: "VPN分组", Source: "el-icon-Connection", Sort: 1, Status: 1,
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.TopMenuSetting{
			{ID: 5101, TopMenuID: topVPN, MenuID: menuVPNSettings},
			{ID: 5102, TopMenuID: topVPN, MenuID: menuSettingsFeat},
		}).Error)

		customVPNCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 710, RoleID: "71", RoleName: "vpn_custom_ops"})
		legalOnlyCtx := jwt.WithClaims(tenant.WithTenant(t.Context(), "100001"), &jwt.BladeClaims{TenantID: "100001", UserID: 720, RoleID: "72", RoleName: "legal_only"})

		// Role 71 通过顶栏分组同时连通保留的 /vpn -> /vpn/settings -> /vpn/settings/custom 与新的 /settings -> /settings/features
		customRoutes, err := s.GetUserRoutes(customVPNCtx, &systemv1.GetUserRoutesRequest{UserId: 710, TopMenuId: topVPN.Int64()})
		require.NoError(t, err)
		require.ElementsMatch(t, []int64{
			menuVPN.Int64(),
			menuVPNSettings.Int64(),
			menuVPNSettingsCustom.Int64(),
			menuSystemSettings.Int64(),
			menuSettingsFeat.Int64(),
		}, collectRouteIDs(customRoutes.GetRoutes()))
		require.Equal(t, []string{vpnv1.PermissionSettingsView}, customRoutes.GetButtons())

		// Role 72 严守权限边界：不可见 /vpn、1324、1399、1510 与 VPN 顶栏分组
		legalRoutes, err := s.GetUserRoutes(legalOnlyCtx, &systemv1.GetUserRoutesRequest{UserId: 720})
		require.NoError(t, err)
		require.Equal(t, []int64{menuSystemSettings.Int64(), menuSettingsLegal.Int64()}, collectRouteIDs(legalRoutes.GetRoutes()))

		legalTops, err := s.GetUserTopMenus(legalOnlyCtx, &systemv1.GetUserTopMenusRequest{UserId: 720})
		require.NoError(t, err)
		require.Empty(t, legalTops.GetList())
	})
}
