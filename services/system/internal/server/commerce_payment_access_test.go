// Package server 验证租户支付配置、买家充值及支付运营权限的精确动作与数据范围。
package server

import (
	"context"
	"strconv"
	"testing"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	settingsv1 "github.com/go-blade/api/proto/settings/v1"
	systemv1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/settings"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/pkg/xerr"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestCommercePaymentAccess 验证全部 7 个支付权限的精确动作授权、通配/超管拦截、跨租户隔离及数据范围透传。
func TestCommercePaymentAccess(t *testing.T) {
	s, db, ctx := securityServer(t)
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&[]model.Tenant{
		{ID: 900, TenantID: "100001", Status: 1},
		{ID: 905, TenantID: "100002", Status: 1},
	}).Error)
	require.NoError(t, db.WithContext(ctx).Create(&[]model.Dept{
		{ID: 100, DeptName: "root"},
		{ID: 101, ParentID: 100, DeptName: "child"},
	}).Error)
	require.NoError(t, db.WithContext(ctx).Model(&model.User{}).Where("id = ?", 2).Update("role_id", "20,30,40").Error)
	require.NoError(t, db.Create(&model.Menu{ID: 901, Code: "commerce_payment_test", Category: 2, Action: "*", Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 902, RoleID: 20, MenuID: 901}).Error)

	withIdentity := func(base context.Context, tid string, uid int64, roleName string) context.Context {
		c := tenant.WithTenant(base, tid)
		c = jwt.WithClaims(c, &jwt.BladeClaims{TenantID: tid, UserID: uid, RoleName: roleName})
		return metadata.NewIncomingContext(c, metadata.Pairs(rpc.MetadataTenantID, tid, rpc.MetadataUserID, strconv.FormatInt(uid, 10)))
	}
	staffCtx := withIdentity(t.Context(), "100001", 2, "staff")
	superAdminCtx := withIdentity(t.Context(), "100001", 1, "administrator")
	otherActiveTenantCtx := withIdentity(t.Context(), "100002", 2, "staff")
	unknownTenantCtx := withIdentity(t.Context(), "other", 2, "staff")

	allPaymentPermissions := []string{
		commercev1.PermissionPaymentSettingsView,
		commercev1.PermissionPaymentSettingsEdit,
		commercev1.PermissionMyRecharge,
		commercev1.PermissionRechargeView,
		commercev1.PermissionRechargeRefund,
		commercev1.PermissionPaymentReconcileView,
		commercev1.PermissionPaymentReconcileResolve,
	}
	for _, action := range allPaymentPermissions {
		req := &systemv1.ResolveBusinessAccessRequest{Permission: action}

		// 1. 通配符 * 与 *:*:* 不得绕过精确动作授权。
		for _, wildcard := range []string{"*", "*:*:*"} {
			require.NoError(t, db.Model(&model.Menu{}).Where("id = ?", 901).Update("action", wildcard).Error)
			_, err := s.ResolveBusinessAccess(staffCtx, req)
			require.Equal(t, codes.PermissionDenied, status.Code(err), "通配符 %s 不应放行 %s", wildcard, action)
		}

		// 2. 超级管理员角色未获精确动作授权时也必须被拒。
		require.NoError(t, db.Model(&model.Menu{}).Where("id = ?", 901).Update("action", action).Error)
		_, err := s.ResolveBusinessAccess(superAdminCtx, req)
		require.Equal(t, codes.PermissionDenied, status.Code(err), "未获精确授权的超管不应放行 %s", action)

		// 3. 跨租户调用必须被拒绝（包括已启用的其他租户和无效租户）。
		_, err = s.ResolveBusinessAccess(otherActiveTenantCtx, req)
		require.Equal(t, codes.Unauthenticated, status.Code(err), "跨租户访问 %s 应被拒", action)
		_, err = s.ResolveBusinessAccess(unknownTenantCtx, req)
		require.Equal(t, codes.Unauthenticated, status.Code(err), "未知租户访问 %s 应被拒", action)

		// 4. 精确动作授权放行，并核对对应数据范围。
		resolved, err := s.ResolveBusinessAccess(staffCtx, req)
		require.NoError(t, err, "精确授权 %s 应放行", action)
		require.True(t, resolved.GetAllowed())
		require.EqualValues(t, 2, resolved.GetUserId())
		require.EqualValues(t, 100, resolved.GetDeptId())
		switch action {
		case commercev1.PermissionPaymentSettingsView, commercev1.PermissionPaymentSettingsEdit:
			require.True(t, resolved.GetAllData())
			require.False(t, resolved.GetIncludeSelf())
			require.Empty(t, resolved.GetDeptIds())
		case commercev1.PermissionMyRecharge:
			require.False(t, resolved.GetAllData())
			require.True(t, resolved.GetIncludeSelf())
			require.Empty(t, resolved.GetDeptIds())
		default:
			// 支付运营（充值查询/退款/对账查询/差异处理）必须经 resolveUserDataScope 透传行级数据范围。
			require.False(t, resolved.GetAllData())
			require.ElementsMatch(t, []int64{100, 101}, resolved.GetDeptIds())
			require.True(t, resolved.GetIncludeSelf())
		}
	}

	// 5. 拥有全部数据权限的角色在显式获得支付运营精确动作后，返回 AllData=true。
	require.NoError(t, db.Create(&model.RoleMenu{ID: 903, RoleID: 10, MenuID: 901}).Error)
	for _, action := range []string{
		commercev1.PermissionRechargeView,
		commercev1.PermissionRechargeRefund,
		commercev1.PermissionPaymentReconcileView,
		commercev1.PermissionPaymentReconcileResolve,
	} {
		require.NoError(t, db.Model(&model.Menu{}).Where("id = ?", 901).Update("action", action).Error)
		resolved, err := s.ResolveBusinessAccess(superAdminCtx, &systemv1.ResolveBusinessAccessRequest{Permission: action})
		require.NoError(t, err)
		require.True(t, resolved.GetAllowed())
		require.True(t, resolved.GetAllData())
	}

	def, ok := DefaultSettingsRegistry().Lookup(commercev1.PaymentRechargeEnabled.Key)
	require.True(t, ok)
	require.False(t, def.DefaultBool)
	require.Equal(t, commercev1.PermissionPaymentSettingsEdit, def.EditPermission)

	promoDef, ok := DefaultSettingsRegistry().Lookup(commercev1.PromoRechargeEnabled.Key)
	require.True(t, ok)
	require.False(t, promoDef.DefaultBool)
	require.Equal(t, commercev1.PermissionPromoView, promoDef.ViewPermission)
	require.Equal(t, commercev1.PermissionPromoEdit, promoDef.EditPermission)

	// 6. 验证全部 4 个充值优惠码运营权限的精确动作授权、通配/超管拦截、跨租户隔离及整租户数据范围。
	allPromoPermissions := []string{
		commercev1.PermissionPromoView,
		commercev1.PermissionPromoEdit,
		commercev1.PermissionPromoCodeGenerate,
		commercev1.PermissionPromoCodeExport,
	}
	for _, action := range allPromoPermissions {
		req := &systemv1.ResolveBusinessAccessRequest{Permission: action}
		for _, wildcard := range []string{"*", "*:*:*"} {
			require.NoError(t, db.Model(&model.Menu{}).Where("id = ?", 901).Update("action", wildcard).Error)
			_, err := s.ResolveBusinessAccess(staffCtx, req)
			require.Equal(t, codes.PermissionDenied, status.Code(err), "通配符 %s 不应放行 %s", wildcard, action)
		}
		require.NoError(t, db.Model(&model.Menu{}).Where("id = ?", 901).Update("action", action).Error)
		_, err := s.ResolveBusinessAccess(otherActiveTenantCtx, req)
		require.Equal(t, codes.Unauthenticated, status.Code(err), "跨租户访问 %s 应被拒", action)
		_, err = s.ResolveBusinessAccess(unknownTenantCtx, req)
		require.Equal(t, codes.Unauthenticated, status.Code(err), "未知租户访问 %s 应被拒", action)

		resolved, err := s.ResolveBusinessAccess(staffCtx, req)
		require.NoError(t, err, "精确授权 %s 应放行", action)
		require.True(t, resolved.GetAllowed())
		require.True(t, resolved.GetAllData())
		require.False(t, resolved.GetIncludeSelf())
		require.Empty(t, resolved.GetDeptIds())
	}
}

// TestCommercePaymentSwitch 验证两份 System 实例共读权威值并拒绝过期配置版本。
func TestCommercePaymentSwitch(t *testing.T) {
	fixture, _, _, _, _ := setupSettingsFixtureDB(t)
	db := fixture.svcCtx.DB
	view := model.Menu{ID: 911, Code: "payment_test_view", Category: 2, Action: commercev1.PermissionPaymentSettingsView, Status: 1}
	edit := model.Menu{ID: 912, Code: "payment_test_edit", Category: 2, Action: commercev1.PermissionPaymentSettingsEdit, Status: 1}
	require.NoError(t, db.Create(&[]model.Menu{view, edit}).Error)
	require.NoError(t, db.Create(&[]model.RoleMenu{{ID: 921, RoleID: 501, MenuID: 911}, {ID: 922, RoleID: 501, MenuID: 912}}).Error)
	const caller = "service-commerce"
	callers := map[string]rpc.ServiceCallerPolicy{
		caller: {Caller: caller, AllowedNamespaces: map[string]struct{}{"commerce": {}}},
	}
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "system")
	first := NewSystemServer(fixture.svcCtx, WithSettingsCallers(callers))
	second := NewSystemServer(fixture.svcCtx, WithSettingsCallers(callers))
	ctx := incomingMachineUserCtx(t, issuer, "commerce", "100001", 100)
	key := commercev1.PaymentRechargeEnabled.Key
	read := &settingsv1.GetRuntimeSettingRequest{Key: key, ReadMode: settings.ReadAuthoritative}
	defaults, err := first.GetRuntimeSetting(ctx, read)
	require.NoError(t, err)
	require.False(t, defaults.GetRecord().GetBoolValue())
	require.Zero(t, defaults.GetRecord().GetVersion())
	change := &settingsv1.UpdateManagedSettingRequest{Key: key, ExpectedVersion: 0, Value: &settingsv1.UpdateManagedSettingRequest_BoolValue{BoolValue: true}}
	saved, err := first.UpdateManagedSetting(ctx, change)
	require.NoError(t, err)
	require.EqualValues(t, 1, saved.GetRecord().GetVersion())
	got, err := second.GetRuntimeSetting(ctx, read)
	require.NoError(t, err)
	require.True(t, got.GetRecord().GetBoolValue())
	require.EqualValues(t, 1, got.GetRecord().GetVersion())
	_, err = second.UpdateManagedSetting(ctx, change)
	mapped := settings.MapGRPCError("update", key, err)
	require.ErrorIs(t, mapped, settings.ErrVersionConflict)
	_, err = second.GetManagedSetting(incomingMachineUserCtx(t, issuer, "commerce", "100001", 102),
		&settingsv1.GetManagedSettingRequest{Key: key, ReadMode: settings.ReadAuthoritative})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	code, _, valid := xerr.ParseGrpcBizError(status.Convert(err).Message())
	require.False(t, valid, "权限错误不得伪装成业务状态 %d", code)
}

// TestGetUserRoutesCommerceSettingsReachability 验证双栏商城分组装配、设置/支付入口分离及无权限角色的路由可达性边界。
func TestGetUserRoutesCommerceSettingsReachability(t *testing.T) {
	setupRoutes := func(t *testing.T, topMenuID int64, menuIDs ...int64) *systemv1.GetUserRoutesResponse {
		t.Helper()
		s, db, ctx := securityServer(t)
		require.NoError(t, db.AutoMigrate(&model.TopMenu{}, &model.TopMenuSetting{}))
		require.NoError(t, db.Create(&[]model.Menu{
			{ID: 1000, Code: "commerce", Name: "在线商城", Path: "/commerce", Component: "Layout", Sort: 1, Category: 1, Status: 1},
			{ID: 1430, Code: "commerceOps", Name: "商城运营", Path: "/commerce-ops", Component: "Layout", Sort: 2, Category: 1, Status: 1},
			{ID: 1200, ParentID: 1000, Code: "shop", Name: "商城选购", Path: "/commerce/shop", Component: "views/commerce/shop", Sort: 1, Category: 1, Status: 1},
			{ID: 1210, ParentID: 1200, Code: "commerce_shop_view", Name: "浏览商城商品", Sort: 1, Category: 2, Action: commercev1.PermissionShopView, Status: 1},
			{ID: 1202, ParentID: 1000, Code: "my-orders", Name: "我的订单", Path: "/commerce/my-orders", Component: "views/commerce/my-orders", Sort: 2, Category: 1, Status: 1},
			{ID: 1213, ParentID: 1202, Code: "commerce_me_orders", Name: "查阅本人订单", Sort: 1, Category: 2, Action: commercev1.PermissionMyOrders, Status: 1},
			{ID: 1201, ParentID: 1000, Code: "my-assets", Name: "我的余额", Path: "/commerce/my-assets", Component: "views/commerce/my-assets", Sort: 3, Category: 1, Status: 1},
			{ID: 1212, ParentID: 1201, Code: "commerce_me_assets", Name: "查阅本人余额", Sort: 1, Category: 2, Action: commercev1.PermissionMyAssets, Status: 1},
			{ID: 1408, ParentID: 1430, Code: "commercePaymentSettings", Name: "统一支付平台", Path: commercev1.PaymentSettingsMenuPath, Component: "views/commerce/payment-settings", Sort: 5, Category: 1, Status: 1},
			{ID: 1401, ParentID: 1408, Code: "commerce_payment_settings_view", Name: "查看统一支付平台", Sort: 1, Category: 2, Action: commercev1.PermissionPaymentSettingsView, Status: 1},
			{ID: 1402, ParentID: 1408, Code: "commerce_payment_settings_edit", Name: "管理统一支付平台", Sort: 2, Category: 2, Action: commercev1.PermissionPaymentSettingsEdit, Status: 1},
			{ID: 1327, ParentID: 1430, Code: "commerceSettings", Name: "商城设置", Path: commercev1.SettingsMenuPath, Component: "views/commerce/settings", Sort: 8, Category: 1, Status: 1},
			{ID: 1328, ParentID: 1327, Code: "commerce_settings_view", Name: "查看商城设置", Sort: 1, Category: 2, Action: commercev1.PermissionSettingsView, Status: 1},
			{ID: 1329, ParentID: 1327, Code: "commerce_settings_edit", Name: "修改商城设置", Sort: 2, Category: 2, Action: commercev1.PermissionSettingsEdit, Status: 1},
			{ID: 1499, ParentID: 1408, Code: "commerce_wildcard", Name: "通配符权限", Sort: 9, Category: 2, Action: "*", Status: 1},
		}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&model.TopMenu{ID: 300, Code: "commerce_top", Name: "商城", Status: 1}).Error)
		require.NoError(t, db.WithContext(ctx).Create(&[]model.TopMenuSetting{
			{ID: 301, TopMenuID: 300, MenuID: 1000},
			{ID: 302, TopMenuID: 300, MenuID: 1430},
		}).Error)
		var grants []model.RoleMenu
		for idx, menuID := range menuIDs {
			grants = append(grants, model.RoleMenu{ID: snowflake.ID(2000 + idx), RoleID: 20, MenuID: snowflake.ID(menuID)})
		}
		require.NoError(t, db.Create(&grants).Error)
		resp, err := s.GetUserRoutes(ctx, &systemv1.GetUserRoutesRequest{UserId: 2, TopMenuId: topMenuID})
		require.NoError(t, err)
		return resp
	}

	routePaths := func(resp *systemv1.GetUserRoutesResponse) []string {
		paths := make([]string, 0, len(resp.GetRoutes()))
		for _, route := range resp.GetRoutes() {
			paths = append(paths, route.GetPath())
		}
		return paths
	}

	t.Run("buyer-only role receives /commerce and buyer leaves without /commerce-ops", func(t *testing.T) {
		resp := setupRoutes(t, 0, 1000, 1430, 1200, 1210, 1202, 1213, 1201, 1212)
		paths := routePaths(resp)
		require.Equal(t, []string{"/commerce", "/commerce/shop", "/commerce/my-orders", "/commerce/my-assets"}, paths)
		require.NotContains(t, paths, "/commerce-ops")
		require.NotContains(t, paths, commercev1.SettingsMenuPath)
		require.NotContains(t, paths, commercev1.PaymentSettingsMenuPath)

		// 未显式授予父级目录 1000 时，也应按可见买家叶子自动补全 /commerce。
		respWithoutGroupGrant := setupRoutes(t, 300, 1200, 1210)
		require.Equal(t, []string{"/commerce", "/commerce/shop"}, routePaths(respWithoutGroupGrant))
	})

	t.Run("payment-view-only role receives /commerce-ops and /commerce/payment-settings without /commerce/settings", func(t *testing.T) {
		resp := setupRoutes(t, 0, 1000, 1430, 1408, 1401, 1327)
		paths := routePaths(resp)
		require.Equal(t, []string{"/commerce-ops", commercev1.PaymentSettingsMenuPath}, paths)
		require.NotContains(t, paths, "/commerce")
		require.NotContains(t, paths, commercev1.SettingsMenuPath)
		require.Contains(t, resp.GetButtons(), commercev1.PermissionPaymentSettingsView)
		require.NotContains(t, resp.GetButtons(), commercev1.PermissionSettingsView)

		// 未显式授予父级目录 1430 且经 TopMenu 过滤时，仍按需补齐 /commerce-ops。
		respTop := setupRoutes(t, 300, 1408, 1401)
		require.Equal(t, []string{"/commerce-ops", commercev1.PaymentSettingsMenuPath}, routePaths(respTop))
	})

	t.Run("general-settings-view-only role receives /commerce-ops and /commerce/settings without /commerce/payment-settings", func(t *testing.T) {
		resp := setupRoutes(t, 0, 1000, 1430, 1327, 1328, 1408)
		paths := routePaths(resp)
		require.Equal(t, []string{"/commerce-ops", commercev1.SettingsMenuPath}, paths)
		require.NotContains(t, paths, "/commerce")
		require.NotContains(t, paths, commercev1.PaymentSettingsMenuPath)
		require.Contains(t, resp.GetButtons(), commercev1.PermissionSettingsView)
		require.NotContains(t, resp.GetButtons(), commercev1.PermissionPaymentSettingsView)
	})

	t.Run("role without view permissions cannot reach either settings route or empty groups", func(t *testing.T) {
		respNoButtons := setupRoutes(t, 0, 1000, 1430, 1327, 1408)
		require.Empty(t, respNoButtons.GetRoutes())
		require.Empty(t, respNoButtons.GetButtons())

		respEditOnly := setupRoutes(t, 0, 1000, 1430, 1327, 1408, 1329, 1402)
		require.Empty(t, respEditOnly.GetRoutes())
		require.ElementsMatch(t, []string{
			commercev1.PermissionSettingsEdit,
			commercev1.PermissionPaymentSettingsEdit,
		}, respEditOnly.GetButtons())

		respWildcard := setupRoutes(t, 0, 1000, 1430, 1327, 1408, 1499)
		require.Empty(t, respWildcard.GetRoutes())
	})

	t.Run("dual-role sorts /commerce before /commerce-ops and keeps top menu boundary", func(t *testing.T) {
		resp := setupRoutes(t, 300, 1408, 1401, 1327, 1328, 1200, 1210)
		require.Equal(t, []string{
			"/commerce",
			"/commerce/shop",
			"/commerce-ops",
			commercev1.PaymentSettingsMenuPath,
			commercev1.SettingsMenuPath,
		}, routePaths(resp))
	})
}
