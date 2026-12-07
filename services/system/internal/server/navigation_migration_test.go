// Package server 验证 000031 迁移后的通知公告与工作台(/desk)路由及顶部导航拓扑行为。
package server

import (
	"testing"

	systemv1 "github.com/go-blade/api/proto/system/v1"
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
