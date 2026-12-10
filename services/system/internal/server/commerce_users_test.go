// Package server 验证商城用户目录的检索及访问边界。
package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	commercev1 "github.com/go-blade/api/proto/commerce/v1"
	v1 "github.com/go-blade/api/proto/system/v1"
	"github.com/go-blade/pkg/jwt"
	"github.com/go-blade/pkg/rpc"
	"github.com/go-blade/pkg/rpc/rpctest"
	"github.com/go-blade/pkg/snowflake"
	"github.com/go-blade/pkg/tenant"
	"github.com/go-blade/services/system/internal/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestCommerceUserDirectory 覆盖最小投影、邮箱脱敏、按租户和部门限制的账号搜索。
func TestCommerceUserDirectory(t *testing.T) {
	s, db, actor := securityServer(t)
	const shop = "100001"
	actor = metadata.NewIncomingContext(actor, metadata.Pairs(rpc.MetadataTenantID, shop, rpc.MetadataUserID, "2"))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 900, TenantID: shop, TenantName: "商城", Status: 1}).Error)
	require.NoError(t, db.WithContext(actor).Create(&[]model.User{
		{ID: 31, Account: "shop_alice", Email: "alice@example.test", Name: "Alice", DeptID: 100, Status: 1},
		{ID: 32, Account: "bob@example.test", Email: "bob@example.test", Name: "Bob", DeptID: 200, Status: 1},
		{ID: 33, Account: "shop_deleted", DeptID: 100, Status: 1, IsDeleted: 1},
	}).Error)
	require.NoError(t, db.WithContext(tenant.WithTenant(t.Context(), "other")).Create(&model.User{ID: 34, Account: "shop_other_tenant", DeptID: 100, Status: 1}).Error)
	require.NoError(t, db.Create(&model.Menu{ID: 930, Code: "commerce_asset_view", Action: commercev1.PermissionAssetView, Category: 2, Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 940, RoleID: 20, MenuID: 930}).Error)

	_, err := s.ListCommerceUsers(t.Context(), &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	for _, keyword := range []string{"SHOP_", "ALICE@EXAMPLE.TEST"} {
		result, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{Keyword: keyword})
		require.NoError(t, err)
		require.Len(t, result.Users, 1)
		require.EqualValues(t, 31, result.Users[0].Id)
		require.Equal(t, "shop_alice", result.Users[0].Account)
	}
	result, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{Keyword: "bob@example.test"})
	require.NoError(t, err)
	require.Empty(t, result.Users)

	s.settingsCallers = map[string]rpc.ServiceCallerPolicy{
		"service-commerce": {Caller: "service-commerce", AllowedNamespaces: map[string]struct{}{"commerce-roster": {}}, AllowedTenants: map[string]struct{}{shop: {}}},
	}
	rosterRules := []rpctest.TestMachineRule{{
		Target:   "system",
		Methods:  []string{v1.SystemService_ListCommerceUsers_FullMethodName},
		Scope:    "blade.rpc.system.commerce-roster",
		Callers:  []string{"commerce", "other"},
		Identity: "either",
	}}
	issuer := rpctest.NewTestMachineIssuer(t, "commerce", "other", "system")
	srvInt := issuer.ServerInterceptor(t, "system", rosterRules)
	callAsMachine := func(service, tenantID string, req *v1.ListCommerceUsersRequest) (*v1.ListCommerceUsersResponse, error) {
		tok := ""
		if service != "" {
			tok = issuer.SignToken(t, service, "service-system", jwt.RPCMachineScope, "blade.rpc.system.commerce-roster", jwt.RPCTenantScope(tenantID))
		}
		md := metadata.Pairs(rpc.MetadataTenantID, tenantID)
		if tok != "" {
			md.Set("authorization", "Bearer "+tok)
		}
		inCtx := tenant.WithTenant(metadata.NewIncomingContext(t.Context(), md), tenantID)
		resp, callErr := srvInt(inCtx, req, &grpc.UnaryServerInfo{FullMethod: v1.SystemService_ListCommerceUsers_FullMethodName}, func(authCtx context.Context, r any) (any, error) {
			return s.ListCommerceUsers(authCtx, r.(*v1.ListCommerceUsersRequest))
		})
		if callErr != nil {
			return nil, callErr
		}
		return resp.(*v1.ListCommerceUsersResponse), nil
	}
	_, err = callAsMachine("", shop, &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = callAsMachine("other", shop, &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = callAsMachine("commerce", "other", &v1.ListCommerceUsersRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	result, err = callAsMachine("commerce", shop, &v1.ListCommerceUsersRequest{Keyword: "bob@example.test"})
	require.NoError(t, err)
	require.Len(t, result.Users, 1)
	require.EqualValues(t, 32, result.Users[0].Id)
	require.NotEqual(t, "bob@example.test", result.Users[0].Account)

	// 验证批量 OwnerIds 查询与按昵称前缀搜索
	batch, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{OwnerIds: []int64{31}})
	require.NoError(t, err)
	require.Len(t, batch.Users, 1)
	require.Equal(t, "Alice", batch.Users[0].Name)

	byName, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{Keyword: "ali"})
	require.NoError(t, err)
	require.Len(t, byName.Users, 1)
	require.EqualValues(t, 31, byName.Users[0].Id)

	_, err = s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{OwnerIds: []int64{0}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 订单读取权限使用专用引用查询，不能读取积分目录。
	require.NoError(t, db.Where("menu_id = ?", 930).Delete(&model.RoleMenu{}).Error)
	require.NoError(t, db.Create(&model.Menu{ID: 931, Code: "commerce_order_view", Action: commercev1.PermissionOrderView, Category: 2, Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 941, RoleID: 20, MenuID: 931}).Error)
	_, err = s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{OwnerIds: []int64{31}})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

// TestListCommerceUsers_IncrementalWatermarkAndPagination 验证增量水位过滤、服务端时钟下推、负值校验与分页游标协作。
func TestListCommerceUsers_IncrementalWatermarkAndPagination(t *testing.T) {
	s, db, actor := securityServer(t)
	const shop = "100001"
	actor = metadata.NewIncomingContext(actor, metadata.Pairs(rpc.MetadataTenantID, shop, rpc.MetadataUserID, "2"))
	require.NoError(t, db.AutoMigrate(&model.Tenant{}))
	require.NoError(t, db.Create(&model.Tenant{ID: 900, TenantID: shop, TenantName: "商城", Status: 1}).Error)
	require.NoError(t, db.Create(&model.Menu{ID: 930, Code: "commerce_asset_view", Action: commercev1.PermissionAssetView, Category: 2, Status: 1}).Error)
	require.NoError(t, db.Create(&model.RoleMenu{ID: 940, RoleID: 20, MenuID: 930}).Error)

	// 1. 负 UpdatedAfterUnixMs 必须返回 InvalidArgument。
	_, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{UpdatedAfterUnixMs: -1})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 2. 构造历史旧行（T-2h）与近期变更行（T-5m），验证 UpdatedAfterUnixMs 精准过滤。
	// securityServer 默认只按 DeptID=100 授权（RoleID=20 对应 DataScopeDept），因此测试用户放在 DeptID=100。
	baseTime := time.Now().UTC().Truncate(time.Millisecond)
	oldTime := baseTime.Add(-2 * time.Hour)
	cutoffTime := baseTime.Add(-30 * time.Minute)
	recentTime := baseTime.Add(-5 * time.Minute)

	// 更新默认 staff(id=2) 为历史时间，避免干扰分页统计。
	require.NoError(t, db.Exec("UPDATE blade_user SET update_time = ? WHERE id IN (1, 2)", oldTime).Error)

	// 写入 2 条历史用户和 105 条近期用户，验证增量过滤 + 100 条分页游标协作。
	for _, oldID := range []int64{5001, 5002} {
		require.NoError(t, db.WithContext(actor).Create(&model.User{
			ID:      snowflake.ID(oldID),
			Account: fmt.Sprintf("old_%d", oldID),
			Name:    fmt.Sprintf("Old%d", oldID),
			DeptID:  100,
			Status:  1,
		}).Error)
		require.NoError(t, db.Exec("UPDATE blade_user SET update_time = ? WHERE id = ?", oldTime, oldID).Error)
	}
	for i := 1; i <= 105; i++ {
		uid := int64(6000 + i)
		require.NoError(t, db.WithContext(actor).Create(&model.User{
			ID:      snowflake.ID(uid),
			Account: fmt.Sprintf("inc_%03d", i),
			Name:    fmt.Sprintf("Inc%03d", i),
			DeptID:  100,
			Status:  1,
		}).Error)
		require.NoError(t, db.Exec("UPDATE blade_user SET update_time = ? WHERE id = ?", recentTime, uid).Error)
	}

	// 全量查询应返回 ServerTimeUnixMs > 0 且包含全部 108 条同部门用户（含 id=2 与 2 条历史、105 条近期）。
	fullPage1, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{})
	require.NoError(t, err)
	require.Greater(t, fullPage1.GetServerTimeUnixMs(), int64(0))
	require.Len(t, fullPage1.GetUsers(), 100)
	require.EqualValues(t, 6097, fullPage1.GetNextAfterId())

	// 增量水位分页：第一页应跳过 id=2, 5001, 5002，返回 6001..6100 共 100 条，NextAfterId=6100。
	incPage1, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{
		UpdatedAfterUnixMs: cutoffTime.UnixMilli(),
	})
	require.NoError(t, err)
	require.Greater(t, incPage1.GetServerTimeUnixMs(), int64(0))
	require.Len(t, incPage1.GetUsers(), 100)
	require.EqualValues(t, 6001, incPage1.GetUsers()[0].GetId())
	require.EqualValues(t, 6100, incPage1.GetNextAfterId())

	// 第二页带上 AfterId=6100 与相同 UpdatedAfterUnixMs，返回 6101..6105 共 5 条且 NextAfterId=0。
	incPage2, err := s.ListCommerceUsers(actor, &v1.ListCommerceUsersRequest{
		AfterId:            incPage1.GetNextAfterId(),
		UpdatedAfterUnixMs: cutoffTime.UnixMilli(),
	})
	require.NoError(t, err)
	require.GreaterOrEqual(t, incPage2.GetServerTimeUnixMs(), incPage1.GetServerTimeUnixMs())
	require.Len(t, incPage2.GetUsers(), 5)
	require.EqualValues(t, 6101, incPage2.GetUsers()[0].GetId())
	require.EqualValues(t, 6105, incPage2.GetUsers()[4].GetId())
	require.Zero(t, incPage2.GetNextAfterId())
}
